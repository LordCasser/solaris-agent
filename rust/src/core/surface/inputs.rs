//! Pure InputView over caller-selected original input records and runtime values.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::attempt::select_attempts;

type Records = BTreeMap<String, Value>;

/// Captured at the same boundary as records; identities are canonical inputs.
#[derive(Default)]
pub(crate) struct InputRuntime {
    pub(crate) driving_inputs: BTreeSet<String>,
}

/// Session owns query syntax, original branch/head/version, checkpoint selection,
/// fixed record/order capture and current authorization. No execution or I/O.
#[allow(clippy::too_many_arguments)]
pub(crate) fn input_view(
    records: &Records,
    order: &[String],
    commit_seq: u64,
    request_id: &str,
    content_version: &str,
    runtime: &InputRuntime,
    workflow: Option<&Value>,
    history_head: Option<&str>,
) -> Result<Option<Value>> {
    let session = records.get("session").ok_or_else(corrupt)?;
    let session_id = text(session, "sessionId")?;
    text(session, "channel")?;
    let kind = text(session, "kind")?;
    if !matches!(kind, "generation" | "interactive" | "workflow" | "loop")
        || content_version.is_empty()
    {
        return Err(corrupt());
    }
    let Some(item) = input(records, request_id)? else {
        return Ok(None);
    };
    let raw_status = text(item, "status")?;
    if kind == "interactive" && history_head.is_none_or(str::is_empty)
        || workflow.is_some_and(|value| !value.is_object())
    {
        return Err(corrupt());
    }
    // pending 钉住目标 turn,但还不是用户消息,也不是本地采样。
    if kind == "interactive" && raw_status == "pending" {
        return Ok(Some(pending_view(
            item,
            session_id,
            request_id,
            commit_seq,
            content_version,
            history_head,
        )?));
    }
    if kind == "interactive" && raw_status == "queued" && item.get("turnId").is_some() {
        return Err(corrupt());
    }
    let (turn, canonical) = if kind == "interactive" && raw_status == "discarded" {
        // 认领前丢弃可以留下目标 turnId,但不解析成执行范围。
        if let Some(value) = item.get("turnId")
            && value
                .as_str()
                .filter(|turn_id| !turn_id.is_empty())
                .is_none()
        {
            return Err(corrupt());
        }
        (None, text(item, "requestId")?)
    } else {
        binding(records, item)?
    };
    let source = turn.unwrap_or(item);
    let state = text(source, "status")?;
    if !matches!(
        state,
        "completed"
            | "failed"
            | "cancelled"
            | "discarded"
            | "accepted"
            | "queued"
            | "running"
            | "blocked"
    ) {
        return Err(corrupt());
    }
    let mut view = json!({
        "sessionId": session_id, "requestId": request_id,
        "commitSeq": commit_seq, "contentVersion": content_version,
    });
    for field in ["branchId", "source", "scheduledAt", "deadlineAt"] {
        if let Some(value) = item.get(field) {
            view[field] = value.clone();
        }
    }
    if kind == "interactive" {
        view["historyHead"] = json!(history_head);
        if turn.is_some() {
            view["turnId"] = item["turnId"].clone();
            view["delivery"] = json!("included");
        } else if matches!(raw_status, "queued" | "discarded") {
            view["delivery"] = json!(raw_status);
            if raw_status == "discarded"
                && let Some(turn_id) = item.get("turnId").and_then(Value::as_str)
            {
                view["turnId"] = json!(turn_id);
            }
        }
    }
    let (status, phase) = if terminal(state) {
        if state == "completed" {
            view["output"] = source.get("output").ok_or_else(corrupt)?.clone();
        } else if matches!(state, "failed" | "discarded") {
            view["error"] = if state == "discarded" {
                discard_error(source)?
            } else {
                error(source)?
            };
        }
        (state, state)
    } else if state == "blocked" || item["status"] == "blocked" {
        let blocked = if state == "blocked" { source } else { item };
        if blocked.get("code").is_some() {
            view["error"] = error(blocked)?;
        }
        ("blocked", "blocked")
    } else if turn.is_none() && item["status"] == "queued" {
        ("accepted", "queued")
    } else if !runtime.driving_inputs.contains(canonical) {
        ("blocked", "blocked")
    } else if kind == "interactive" {
        if turn.is_none() {
            return Err(corrupt());
        }
        ("working", "conversation")
    } else if matches!(kind, "workflow" | "loop") {
        ("working", "workflow")
    } else {
        let phase = generation_phase(records, order, canonical)?;
        (
            if phase == "accepted" {
                "accepted"
            } else {
                "working"
            },
            phase,
        )
    };
    let cancelled = records.get("stop").is_some_and(|stop| {
        stop.get("operationId").is_none_or(Value::is_null)
            && stop["status"] == "cancelled"
            && stop["requestId"]
                .as_str()
                .is_some_and(|id| id == request_id || id == canonical)
    });
    view["status"] = json!(status);
    view["cancelRequested"] = json!(state == "cancelled" || cancelled);
    view["progress"] = json!({"phase": phase});
    if let Some(details) = workflow.and_then(|value| value.get("progress")) {
        view["progress"]["details"] = details.clone();
    }
    Ok(Some(view))
}

fn input<'a>(records: &'a Records, request_id: &str) -> Result<Option<&'a Value>> {
    let key = format!("input:{request_id}");
    let Some(value) = records.get(&key) else {
        if records
            .iter()
            .any(|(key, value)| key.starts_with("input:") && value["requestId"] == request_id)
        {
            return Err(corrupt());
        }
        return Ok(None);
    };
    if text(value, "requestId")? != request_id {
        return Err(corrupt());
    }
    Ok(Some(value))
}

/// pending 公开目标 turn、accepted 与 phase=pending,不带输出,也不因停止记录变成已请求取消。
fn pending_view(
    item: &Value,
    session_id: &str,
    request_id: &str,
    commit_seq: u64,
    content_version: &str,
    history_head: Option<&str>,
) -> Result<Value> {
    let turn_id = text(item, "turnId")?;
    let mut view = json!({
        "sessionId": session_id,
        "requestId": request_id,
        "commitSeq": commit_seq,
        "contentVersion": content_version,
        "historyHead": history_head,
        "turnId": turn_id,
        "delivery": "pending",
        "status": "accepted",
        "cancelRequested": false,
        "progress": {"phase": "pending"},
    });
    for field in ["branchId", "source", "scheduledAt", "deadlineAt"] {
        if let Some(value) = item.get(field) {
            view[field] = value.clone();
        }
    }
    Ok(view)
}

fn binding<'a>(records: &'a Records, item: &'a Value) -> Result<(Option<&'a Value>, &'a str)> {
    let request_id = text(item, "requestId")?;
    let Some(turn_id) = optional_text(item, "turnId")? else {
        return Ok((None, request_id));
    };
    let turn = records
        .get(&format!("turn:{turn_id}"))
        .ok_or_else(corrupt)?;
    if text(turn, "turnId")? != turn_id {
        return Err(corrupt());
    }
    let canonical = text(turn, "requestId")?;
    let original = input(records, canonical)?.ok_or_else(corrupt)?;
    if optional_text(original, "turnId")? != Some(turn_id) {
        return Err(corrupt());
    }
    Ok((Some(turn), canonical))
}

fn generation_phase(records: &Records, order: &[String], request_id: &str) -> Result<&'static str> {
    // Only direct generation answers count. Summary and child responses never
    // establish protocol success for this business input.
    let mut selected = BTreeMap::new();
    for (key, request) in records
        .iter()
        .filter(|(key, _)| key.starts_with("request:"))
    {
        if request["origin"] != "generation" || request["purpose"] != "answer" {
            continue;
        }
        let reference = key.strip_prefix("request:").expect("request prefix");
        // Native build_request stores identity in the record key only; if an
        // explicit identity is present it must still agree with that key.
        if reference.is_empty()
            || request
                .get("requestRef")
                .is_some_and(|value| value.as_str() != Some(reference))
        {
            return Err(corrupt());
        }
        let owner = request.get("owner").ok_or_else(corrupt)?;
        if text(owner, "submissionId")? == request_id
            && optional_text(owner, "turnId")?.is_none()
            && optional_text(owner, "conversationKey")?.is_none()
            && optional_text(request, "summaryFor")?.is_none()
        {
            selected.insert(reference, request);
        }
    }
    if selected.is_empty() {
        return Ok("accepted");
    }
    let attempts = select_attempts(records, order)?;
    let mut present = false;
    for (reference, request) in selected {
        let mut latest = None;
        for attempt in attempts
            .iter()
            .filter(|attempt| attempt.request_reference == reference)
        {
            if attempt.number == 0
                || attempt
                    .value
                    .get("requestRef")
                    .is_some_and(|value| value != reference)
            {
                return Err(corrupt());
            }
            if latest.is_none_or(|prior: &crate::records::attempt::SelectedAttempt<'_>| {
                prior.number < attempt.number
            }) {
                latest = Some(attempt);
            }
        }
        present |= latest.is_some();
        if request.get("result").is_some_and(response)
            || latest.is_some_and(|attempt| {
                attempt.value["status"] == "succeeded" && response(attempt.value)
            })
        {
            return Ok("validating");
        }
    }
    Ok(if present { "generating" } else { "accepted" })
}

fn response(value: &Value) -> bool {
    value["text"].is_string() && matches!(value["stop"].as_str(), Some("stop" | "tools" | "length"))
}

/// 丢弃原因优先读 `reason`(认领前打断丢弃);既有结算仍把原因写在 `code`。
fn discard_error(source: &Value) -> Result<Value> {
    let Some(reason) = source
        .get("reason")
        .and_then(Value::as_str)
        .filter(|reason| !reason.is_empty())
    else {
        return error(source);
    };
    let message = source
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or(reason);
    let mut value = json!({"code": reason, "message": message});
    if let Some(details) = source.get("details") {
        value["details"] = details.clone();
    }
    Ok(value)
}

fn error(source: &Value) -> Result<Value> {
    let code = text(source, "code")?;
    let message = match source.get("message") {
        None => code,
        Some(value) => value.as_str().ok_or_else(corrupt)?,
    };
    let mut value = json!({"code": code, "message": message});
    if let Some(details) = source.get("details") {
        value["details"] = details.clone();
    }
    Ok(value)
}

fn text<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .ok_or_else(corrupt)
}

fn optional_text<'a>(value: &'a Value, field: &str) -> Result<Option<&'a str>> {
    match value.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => text(value, field).map(Some),
    }
}

fn terminal(state: &str) -> bool {
    matches!(state, "completed" | "failed" | "cancelled" | "discarded")
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn records(kind: &str) -> Records {
        BTreeMap::from([
            (
                "session".into(),
                json!({"sessionId":"s", "channel":"ch", "kind":kind}),
            ),
            (
                "input:r".into(),
                json!({"requestId":"r", "status":"accepted", "content":"private"}),
            ),
        ])
    }

    fn interactive() -> Records {
        let mut data = records("interactive");
        data.get_mut("input:r").unwrap()["turnId"] = json!("main");
        data.insert(
            "turn:main".into(),
            json!({"turnId":"main", "requestId":"r", "status":"running"}),
        );
        data.insert(
            "input:steer".into(),
            json!({"requestId":"steer", "turnId":"main", "status":"accepted"}),
        );
        data.insert(
            "turn:child".into(),
            json!({"turnId":"child", "requestId":"r", "status":"completed", "output":"child-only"}),
        );
        data
    }

    fn project(
        data: &Records,
        id: &str,
        live: bool,
        workflow: Option<&Value>,
    ) -> Result<Option<Value>> {
        let order: Vec<_> = data.keys().cloned().collect();
        let runtime = InputRuntime {
            driving_inputs: if live {
                BTreeSet::from(["r".into()])
            } else {
                BTreeSet::new()
            },
        };
        input_view(
            data,
            &order,
            17,
            id,
            "original",
            &runtime,
            workflow,
            Some("node-original"),
        )
    }

    fn view(data: &Records, id: &str, live: bool) -> Value {
        project(data, id, live, None).unwrap().unwrap()
    }

    fn answer(data: &mut Records) {
        data.insert("request:q".into(), json!({"requestRef":"q", "origin":"generation", "purpose":"answer", "owner":{"submissionId":"r"}, "messages":"private"}));
    }

    #[test]
    fn unknown_and_corrupt_target_binding_are_distinct() {
        let mut data = records("interactive");
        assert!(
            input_view(
                &data,
                &[],
                1,
                "unknown",
                "v",
                &InputRuntime::default(),
                None,
                None
            )
            .unwrap()
            .is_none()
        );
        for bad in [Value::Null, json!([]), json!({"requestId":"other"})] {
            data.insert("input:r".into(), bad);
            let err = project(&data, "r", false, None).unwrap_err();
            assert_eq!((err.code.as_str(), err.status), ("corrupt-session", 503));
        }
        data = records("generation");
        let item = data.remove("input:r").unwrap();
        data.insert("input:alias".into(), item);
        assert!(project(&data, "r", false, None).is_err());
        for field in ["missing", "identity", "canonical", "binding"] {
            let mut data = interactive();
            match field {
                "missing" => {
                    data.remove("turn:main");
                }
                "identity" => data.get_mut("turn:main").unwrap()["turnId"] = json!("other"),
                "canonical" => data.get_mut("turn:main").unwrap()["requestId"] = json!("unknown"),
                _ => data.get_mut("input:r").unwrap()["turnId"] = json!("child"),
            }
            assert!(project(&data, "steer", true, None).is_err(), "{field}");
        }
    }

    #[test]
    fn original_identity_version_and_string_head_are_required() {
        let mut data = interactive();
        for field in ["sessionId", "channel", "kind"] {
            let prior = data["session"][field].clone();
            data.get_mut("session").unwrap()[field] = Value::Null;
            assert!(project(&data, "r", false, None).is_err());
            data.get_mut("session").unwrap()[field] = prior;
        }
        assert!(
            input_view(
                &data,
                &[],
                1,
                "r",
                "",
                &InputRuntime::default(),
                None,
                Some("node")
            )
            .is_err()
        );
        for head in [None, Some("")] {
            assert!(
                input_view(
                    &data,
                    &[],
                    1,
                    "r",
                    "v",
                    &InputRuntime::default(),
                    None,
                    head
                )
                .is_err()
            );
        }
        let result = view(&data, "r", false);
        assert_eq!(result["historyHead"], "node-original");
        assert_eq!(result["contentVersion"], "original");
    }

    #[test]
    fn pending_exposes_the_target_turn_without_output_or_cancel() {
        let mut data = interactive();
        data.insert(
            "stop".into(),
            json!({"requestId": "intr", "status": "cancelled"}),
        );
        data.insert(
            "input:intr".into(),
            json!({
                "requestId": "intr", "status": "pending", "turnId": "main",
                "branchId": "b1", "content": "SECRET",
            }),
        );
        let pending = view(&data, "intr", true);
        assert_eq!(pending["status"], "accepted");
        assert_eq!(pending["delivery"], "pending");
        assert_eq!(pending["turnId"], "main");
        assert_eq!(pending["progress"], json!({"phase": "pending"}));
        assert_eq!(pending["cancelRequested"], false);
        assert!(pending.get("output").is_none());
        assert!(!pending.to_string().contains("SECRET"));
        data.get_mut("input:intr").unwrap()["status"] = json!("discarded");
        data.get_mut("input:intr").unwrap()["reason"] = json!("superseded");
        let discarded = view(&data, "intr", true);
        assert_eq!(discarded["status"], "discarded");
        assert_eq!(discarded["delivery"], "discarded");
        assert_eq!(discarded["turnId"], "main");
        assert_eq!(discarded["error"]["code"], "superseded");
        assert!(discarded.get("output").is_none());
        data.get_mut("input:intr").unwrap()["turnId"] = json!("");
        assert_eq!(
            project(&data, "intr", false, None).unwrap_err().code,
            "corrupt-session"
        );
    }

    #[test]
    fn shared_turn_keeps_identity_and_uses_canonical_driver_and_stop() {
        let mut data = interactive();
        let result = view(&data, "steer", true);
        assert_eq!(result["requestId"], "steer");
        assert_eq!(result["turnId"], "main");
        assert_eq!(result["delivery"], "included");
        assert_eq!(result["progress"], json!({"phase":"conversation"}));
        let runtime = InputRuntime {
            driving_inputs: BTreeSet::from(["steer".into()]),
        };
        assert_eq!(
            input_view(&data, &[], 1, "steer", "v", &runtime, None, Some("node"))
                .unwrap()
                .unwrap()["status"],
            "blocked"
        );
        for (stop, expected) in [("later", false), ("r", true), ("steer", true)] {
            data.insert(
                "stop".into(),
                json!({"requestId":stop, "status":"cancelled"}),
            );
            assert_eq!(view(&data, "steer", true)["cancelRequested"], expected);
        }
        data.get_mut("turn:main").unwrap()["status"] = json!("completed");
        data.get_mut("turn:main").unwrap()["output"] = json!("main-answer");
        data.insert(
            "stop".into(),
            json!({"requestId":"later", "status":"cancelled"}),
        );
        for id in ["r", "steer"] {
            let result = view(&data, id, true);
            assert_eq!(result["output"], "main-answer");
            assert_eq!(result["status"], "completed");
            assert_eq!(result["cancelRequested"], false);
        }
    }

    #[test]
    fn queued_steer_and_discard_do_not_expose_next_step() {
        let mut data = interactive();
        data.insert(
            "input:pending".into(),
            json!({"requestId":"pending", "status":"queued", "delivery":"next-step"}),
        );
        for live in [false, true] {
            let result = view(&data, "pending", live);
            assert_eq!(result["status"], "accepted");
            assert_eq!(result["progress"], json!({"phase":"queued"}));
            assert_eq!(result["delivery"], "queued");
            assert!(result.get("turnId").is_none());
        }
        data.get_mut("input:pending").unwrap()["status"] = json!("discarded");
        data.get_mut("input:pending").unwrap()["code"] = json!("cancelled");
        let result = view(&data, "pending", true);
        assert_eq!(result["delivery"], "discarded");
        assert_eq!(
            result["error"],
            json!({"code":"cancelled", "message":"cancelled"})
        );
    }

    #[test]
    fn terminal_and_persistent_blocked_override_active_driver() {
        for bound in [false, true] {
            for state in ["completed", "failed", "cancelled", "discarded", "blocked"] {
                let mut data = if bound {
                    interactive()
                } else {
                    records("generation")
                };
                let source = data
                    .get_mut(if bound { "turn:main" } else { "input:r" })
                    .unwrap();
                source["status"] = json!(state);
                source["output"] = Value::Null;
                source["code"] = json!("original");
                source["message"] = json!("reason");
                source["details"] = json!({"allowed":[1]});
                let mut result = view(&data, "r", true);
                assert_eq!(result["status"], state);
                assert_eq!(result["progress"]["phase"], state);
                assert_eq!(result.get("output").is_some(), state == "completed");
                assert_eq!(
                    result.get("error").is_some(),
                    matches!(state, "failed" | "discarded" | "blocked")
                );
                assert_eq!(result["cancelRequested"], state == "cancelled");
                if result.get("error").is_some() {
                    result["error"]["details"]["allowed"][0] = json!(2);
                    assert_eq!(
                        data[if bound { "turn:main" } else { "input:r" }]["details"]["allowed"][0],
                        1
                    );
                }
            }
        }
        let mut data = records("generation");
        data.get_mut("input:r").unwrap()["status"] = json!("blocked");
        assert!(view(&data, "r", true).get("error").is_none());
    }

    #[test]
    fn cold_open_is_blocked_without_clock_or_invented_cancellation() {
        for kind in ["generation", "interactive", "workflow", "loop"] {
            let mut data = if kind == "interactive" {
                interactive()
            } else {
                records(kind)
            };
            data.get_mut("input:r").unwrap()["deadlineAt"] = json!("1900-01-01T00:00:00Z");
            let before = data.clone();
            let result = view(&data, "r", false);
            assert_eq!(result["progress"], json!({"phase":"blocked"}));
            assert_eq!(result["cancelRequested"], false);
            assert_eq!(data, before);
        }
    }

    #[test]
    fn generation_distinguishes_protocol_success_from_business_completion() {
        let mut data = records("generation");
        assert_eq!(view(&data, "r", true)["status"], "accepted");
        answer(&mut data);
        assert_eq!(view(&data, "r", true)["progress"]["phase"], "accepted");
        for status in ["pending", "failed", "succeeded"] {
            data.insert("attempt:q:1".into(), json!({"number":1,"status":status}));
            assert_eq!(view(&data, "r", true)["progress"]["phase"], "generating");
        }
        // This is the exact persisted succeeded_attempt shape saved by
        // execution/generation.rs before validated_output/read_output runs.
        data.insert("attempt:q:1".into(), json!({"number":1,"status":"succeeded","text":"protocol answer","stop":"stop","finishedAt":"2026-01-01T00:00:00Z"}));
        let result = view(&data, "r", true);
        assert_eq!(result["status"], "working");
        assert_eq!(result["progress"]["phase"], "validating");
        assert!(result.get("output").is_none());
        data.get_mut("attempt:q:1").unwrap()["status"] = json!("failed");
        assert_eq!(view(&data, "r", true)["progress"]["phase"], "generating");
        data.get_mut("request:q").unwrap()["result"] = json!({"text":"accepted","stop":"stop"});
        assert_eq!(view(&data, "r", true)["progress"]["phase"], "validating");
    }

    #[test]
    fn native_writer_requests_allow_absent_ref_and_validate_explicit_identity() {
        use crate::core::model::{
            Attribution, Purpose, Sampling, build_request, pending_attempt, succeeded_attempt,
        };

        let entry = json!({"id":"text", "maxOutputTokens":512});
        let provider = json!({"id":"prov"});
        let (reference, request) = build_request(
            Sampling {
                model: "prov/text",
                max_output_tokens: None,
                entry: &entry,
                provider: &provider,
            },
            &[json!({"role":"user", "content":"private"})],
            &[],
            Attribution {
                origin: "generation".into(),
                purpose: Purpose::Answer,
                owner: json!({"submissionId":"r"}),
            },
        );
        assert!(request.get("requestRef").is_none());
        let request_key = format!("request:{reference}");
        let attempt_key = format!("attempt:{reference}:1");
        let mut data = records("generation");
        // prepare_qualified appends this build_request value unchanged.
        data.insert(request_key.clone(), request.clone());
        data.insert(attempt_key.clone(), pending_attempt());
        assert_eq!(view(&data, "r", true)["progress"]["phase"], "generating");
        data.insert(
            attempt_key,
            succeeded_attempt(&json!({"text":"protocol answer", "stop":"stop"}), None),
        );
        let result = view(&data, "r", true);
        assert_eq!(result["progress"]["phase"], "validating");
        assert!(result.get("output").is_none());

        data.get_mut(&request_key).unwrap()["requestRef"] = json!(reference);
        assert_eq!(view(&data, "r", true)["progress"]["phase"], "validating");
        for invalid in [
            json!("other"),
            json!(""),
            Value::Null,
            json!(false),
            json!(3),
            json!([]),
            json!({}),
        ] {
            data.get_mut(&request_key).unwrap()["requestRef"] = invalid;
            let error = project(&data, "r", true, None).unwrap_err();
            assert_eq!(
                (error.code.as_str(), error.status),
                ("corrupt-session", 503)
            );
        }
        data.remove(&request_key);
        data.insert("request:".into(), request);
        let error = project(&data, "r", true, None).unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.status),
            ("corrupt-session", 503)
        );
    }

    #[test]
    fn summary_child_and_other_input_do_not_supply_direct_answer() {
        for (field, value) in [
            ("purpose", json!("summary")),
            ("owner", json!({"submissionId":"other"})),
            ("owner", json!({"submissionId":"r","turnId":"child"})),
            (
                "owner",
                json!({"submissionId":"r","conversationKey":"conversation:child:x"}),
            ),
            ("summaryFor", json!("source")),
        ] {
            let mut data = records("generation");
            answer(&mut data);
            data.get_mut("request:q").unwrap()["result"] =
                json!({"text":"not-direct","stop":"stop"});
            data.get_mut("request:q").unwrap()[field] = value;
            assert_eq!(view(&data, "r", true)["progress"]["phase"], "accepted");
        }
    }

    #[test]
    fn authoritative_mixed_attempts_and_numeric_retry_order() {
        let mut data = records("generation");
        answer(&mut data);
        data.insert("attempt:q".into(), json!({"number":1,"status":"pending"}));
        data.insert(
            "attempt:q:1".into(),
            json!({"number":1,"status":"succeeded","text":"yes","stop":"stop"}),
        );
        let mut order = vec!["attempt:q".into(), "request:q".into(), "attempt:q:1".into()];
        let runtime = InputRuntime {
            driving_inputs: BTreeSet::from(["r".into()]),
        };
        let run = |data: &Records, order: &[String]| {
            input_view(data, order, 1, "r", "v", &runtime, None, None)
        };
        assert_eq!(
            run(&data, &order).unwrap().unwrap()["progress"]["phase"],
            "validating"
        );
        data.insert(
            "attempt:q:10".into(),
            json!({"number":10,"status":"pending"}),
        );
        data.insert(
            "attempt:q:2".into(),
            json!({"number":2,"status":"succeeded","text":"old","stop":"stop"}),
        );
        order.extend(["attempt:q:10".into(), "attempt:q:2".into()]);
        assert_eq!(
            run(&data, &order).unwrap().unwrap()["progress"]["phase"],
            "generating"
        );
        data.get_mut("attempt:q:10").unwrap()["number"] = json!(11);
        assert!(run(&data, &order).is_err());
        data.remove("attempt:q:10");
        data.get_mut("attempt:q").unwrap()["status"] = json!("failed");
        assert!(run(&data, &order).is_err());
    }

    #[test]
    fn workflow_details_keep_falsey_values_clone_and_exclude_private_fields() {
        for kind in ["workflow", "loop"] {
            for details in [Value::Null, json!(false), json!(0), json!({"steps":[1]})] {
                let data = records(kind);
                let workflow = json!({"progress":details,"saved":{"secret":1},"requests":[1],"investigations":[2],"candidate":"private"});
                let before = workflow.clone();
                let mut result = project(&data, "r", true, Some(&workflow)).unwrap().unwrap();
                assert_eq!(
                    result["progress"],
                    json!({"phase":"workflow","details":details})
                );
                assert_eq!(result.as_object().unwrap().len(), 7);
                result["progress"]["details"] = json!({"changed":true});
                assert_eq!(workflow, before);
                for field in [
                    "turnId",
                    "delivery",
                    "content",
                    "saved",
                    "requests",
                    "investigations",
                    "candidate",
                ] {
                    assert!(result.get(field).is_none());
                }
            }
            assert_eq!(
                project(
                    &records(kind),
                    "r",
                    true,
                    Some(&json!({"saved":{"steps":[1]}}))
                )
                .unwrap()
                .unwrap()["progress"],
                json!({"phase":"workflow"})
            );
        }
    }
}
