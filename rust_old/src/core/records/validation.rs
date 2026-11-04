//! Record validation oracles for committed sessions and incremental changes.

use crate::{
    Error, Result,
    core::{
        context::history::{read_history, read_payload},
        execution::{
            delegation::{conversation_role, validate_delegation},
            model_catalog,
        },
        projection::valid_response_blocks,
        records::{
            binding::{config_for_input, input_binding_config, input_for_submission},
            timeline::branched,
        },
        session::{BranchHead, RewindOptions},
        storage::{attempt::Attempt, journal::Records},
    },
    definitions::{identifier, session_id},
    util::{array, number, principal, record, set, text},
};
#[cfg(test)]
use crate::{
    core::journal_candidate_tests,
    core::storage::{attempt::AttemptOutcome, journal::Journal},
    util::uid,
};
use serde_json::{Value, json};
use std::collections::HashSet;

#[cfg(test)]
mod attempt_record_tests {
    use super::*;

    const SAVED: &str = include_str!("../../../tests/fixtures/model-attempt-v1.jsonl");

    #[test]
    fn replays_the_existing_flat_attempt_wire_format() {
        let path = std::env::temp_dir().join(format!("solaris-attempt-{}.jsonl", uid()));
        std::fs::write(&path, SAVED).unwrap();
        let journal = Journal::open_validated(&path, validate_records).unwrap();
        assert_eq!(journal.seq, 3);
        let value = &journal.records["attempt:frozen:1"];
        let attempt = Attempt::read(value).unwrap();
        assert!(matches!(
            attempt.outcome,
            Some(AttemptOutcome::Error {
                retryable: true,
                retry_at: 81,
                ..
            })
        ));
        assert_eq!(attempt.into_value(), *value);
        assert_eq!(value["usage"], json!({"input":7}));
        assert!(value["usage"].get("output").is_none());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn invalid_attempt_updates_are_rejected_on_commit_and_replay() {
        let path = std::env::temp_dir().join(format!("solaris-attempt-{}.jsonl", uid()));
        std::fs::write(&path, SAVED).unwrap();
        let mut journal =
            Journal::open_incremental(&path, validate_records, validate_changes).unwrap();
        journal.repair_tail().unwrap();
        let before = journal.records.clone();
        let original = before["attempt:frozen:1"].clone();
        let mut malformed = original.clone();
        malformed.as_object_mut().unwrap().remove("recordedAt");
        for value in [
            malformed,
            set(&original, "number", json!(2)),
            set(&original, "outcome", json!("unknown")),
        ] {
            assert_eq!(
                journal
                    .commit(vec![("attempt:frozen:1".into(), value.clone())])
                    .unwrap_err()
                    .code,
                "corrupt-session"
            );
            assert_eq!(journal.seq, 3);
            assert_eq!(journal.records["attempt:frozen:1"], original);
            let corrupt_path = path.with_extension("corrupt.jsonl");
            std::fs::write(
                &corrupt_path,
                format!(
                    "{SAVED}{}\n",
                    json!({"version":1,"seq":4,"changes":[{"id":"attempt:frozen:1","value":value}]})
                ),
            )
            .unwrap();
            assert_eq!(
                Journal::open_validated(&corrupt_path, validate_records)
                    .err()
                    .unwrap()
                    .code,
                "corrupt-session"
            );
            std::fs::remove_file(corrupt_path).unwrap();
        }
        journal.close().unwrap();
        std::fs::remove_file(path).unwrap();
    }
}
// Only changes which can invalidate a previously validated reader need the full
// oracle. Append-only fixed prefixes and immutable references keep old readers valid.
pub(crate) fn validate_changes(
    records: &Records,
    previous: &Records,
    changes: &[(String, Value)],
) -> Result<()> {
    let affects_old_reader = changes.iter().any(|(key, value)| {
        let old = previous.get(key);
        if key == "init" {
            return old.is_some_and(|old| old != value);
        }
        if let Some(rest) = key.strip_prefix("message:") {
            return rest.rsplit_once(':').is_some_and(|(id, position)| {
                position.parse::<usize>().ok().is_some_and(|position| {
                    previous
                        .history(id)
                        .is_some_and(|history| position < history.len())
                })
            });
        }
        if let Some(id) = key.strip_prefix("history-base:") {
            return previous.history(id).is_some();
        }
        if key.starts_with("input:") {
            return old.is_some_and(|old| {
                ["submissionId", "parsed", "content"]
                    .iter()
                    .any(|field| old[*field] != value[*field])
            }) || value["turnId"]
                .as_str()
                .and_then(|turn| previous.input_by_turn(turn))
                .is_some_and(|input| input["content"] != value["content"]);
        }
        if key.starts_with("compaction:") {
            return old.is_some_and(|old| old != value);
        }
        if let Some(id) = key.strip_prefix("request:") {
            return old.is_some_and(|old| old["result"]["text"] != value["result"]["text"])
                && previous
                    .prefix("compaction:")
                    .any(|(_, span)| span["summary"] == id);
        }
        key.starts_with("timeline-branch:")
            && old.is_some_and(|old| old["createdSeq"] != value["createdSeq"])
    });
    if affects_old_reader {
        return validate_records(records, Some(previous));
    }
    validate_record_set(
        records,
        Some(previous),
        changes.iter().map(|(key, _)| (key, &records[key.as_str()])),
    )
}
pub(crate) fn validate_records(records: &Records, previous: Option<&Records>) -> Result<()> {
    validate_record_set(records, previous, records.iter())
}
pub(crate) fn validate_response_reference(
    records: &Records,
    request_ref: &str,
    conversation_key: &str,
    turn_id: &str,
    submission_id: &str,
) -> Result<()> {
    let request = records
        .get(&format!("request:{request_ref}"))
        .ok_or_else(|| Error::new("corrupt-session", 503))?;
    let owner = &request["owner"];
    let input = input_for_submission(records, submission_id)
        .ok_or_else(|| Error::new("corrupt-session", 503))?;
    if request["requestRef"] != request_ref
        || request["result"].is_null()
        || text(&owner["conversationKey"]) != conversation_key
        || text(&owner["turnId"]) != turn_id
        || text(&owner["submissionId"]) != submission_id
        || input["submissionId"] != submission_id
        || conversation_key == "main" && input["turnId"] != turn_id
    {
        return Err(Error::new("corrupt-session", 503));
    }
    Ok(())
}
pub(crate) fn validate_call_response(records: &Records, call: &Value) -> Result<()> {
    let corrupt = || Error::new("corrupt-session", 503);
    let response_ref = call["responseRef"].as_str().ok_or_else(corrupt)?;
    validate_response_reference(
        records,
        response_ref,
        text(&call["conversationKey"]),
        text(&call["turnId"]),
        text(&call["submissionId"]),
    )?;
    let request = records
        .get(&format!("request:{response_ref}"))
        .ok_or_else(corrupt)?;
    let candidates = array(&request["result"]["toolCalls"])
        .into_iter()
        .filter(|candidate| candidate["id"] == call["providerCallId"])
        .collect::<Vec<_>>();
    if candidates.len() != 1
        || candidates[0]["name"] != call["name"]
        || candidates[0]["arguments"] != call["rawArguments"]
    {
        return Err(corrupt());
    }
    Ok(())
}
pub(crate) fn validate_conversation_response(
    records: &Records,
    conversation: &Value,
) -> Result<()> {
    let terminal = &conversation["turn"]["terminal"];
    if let Some(request_ref) = terminal["responseRef"].as_str() {
        let request = records
            .get(&format!("request:{request_ref}"))
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        validate_response_reference(
            records,
            request_ref,
            text(&conversation["key"]),
            text(&conversation["turn"]["id"]),
            text(&request["owner"]["submissionId"]),
        )?;
        if terminal["text"] != request["result"]["text"] {
            return Err(Error::new("corrupt-session", 503));
        }
    } else if !terminal["responseRef"].is_null() {
        return Err(Error::new("corrupt-session", 503));
    }
    Ok(())
}
pub(crate) fn validate_record_set<'a>(
    records: &Records,
    previous: Option<&Records>,
    entries: impl Iterator<Item = (&'a String, &'a Value)> + Clone,
) -> Result<()> {
    if records.is_empty() {
        return Ok(());
    }
    let init = records
        .get("init")
        .ok_or_else(|| Error::new("corrupt-session", 503))?;
    principal(&init["owner"])?;
    session_id(text(&init["sessionId"]))?;
    if init
        .get("metadata")
        .is_some_and(|metadata| !metadata.is_object())
    {
        return Err(Error::new("corrupt-session", 503));
    }
    if !["generation", "workflow", "interactive", "loop"].contains(&text(&init["kind"])) {
        return Err(Error::new("corrupt-session", 503));
    }
    if let Some(config) = init.get("config") {
        let mut roles = if init["kind"] == "generation" {
            vec![&config["generate"]]
        } else {
            config["configurations"]
                .as_object()
                .ok_or_else(|| Error::new("corrupt-session", 503))?
                .values()
                .collect()
        };
        roles.extend(
            config["delegation"]["targets"]
                .as_object()
                .into_iter()
                .flat_map(|targets| targets.values()),
        );
        for role in roles {
            model_catalog(role).map_err(|_| Error::new("corrupt-session", 503))?;
        }
    }
    for (k, v) in entries.clone() {
        #[cfg(test)]
        journal_candidate_tests::RECORD_VISITS.with(|count| count.set(count.get() + 1));
        if k.starts_with("attempt:") {
            let attempt = Attempt::read(v)?;
            if attempt.key() != *k {
                return Err(Error::new("corrupt-session", 503));
            }
            if let Some(old) = previous.and_then(|r| r.get(k)) {
                attempt.validate_previous(&Attempt::read(old)?)?;
            }
        }
        if let Some(binding_id) = k.strip_prefix("binding:") {
            let hash = text(&v["implementationHash"]);
            if binding_id.is_empty()
                || !v["config"].is_object()
                || hash.len() != 64
                || !hash
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                || previous.and_then(|r| r.get(k)).is_some_and(|old| old != v)
            {
                return Err(Error::new("corrupt-session", 503));
            }
        }
        if k == "session-binding" {
            let binding_id = text(&v["bindingId"]);
            if binding_id.is_empty()
                || (binding_id != "initial"
                    && !records.contains_key(&format!("binding:{binding_id}")))
            {
                return Err(Error::new("corrupt-session", 503));
            }
        }
        if k.starts_with("conversation:") {
            read_history(records, &json!({"id":v["id"],"count":v["messageCount"]}))?;
            if ["stop", "terminal"].into_iter().any(|field| {
                v["turn"][field]
                    .get("details")
                    .is_some_and(|details| !details.is_object())
            }) {
                return Err(Error::new("corrupt-session", 503));
            }
            validate_conversation_response(records, v)?;
        }
        if k.starts_with("timeline-node:") || k.starts_with("safe-point:") {
            validate_conversation_response(records, &v["conversation"])?;
            let input = &v["input"];
            if let Some(request_ref) = input["terminal"]["responseRef"].as_str() {
                validate_response_reference(
                    records,
                    request_ref,
                    "main",
                    text(&input["turnId"]),
                    text(&input["submissionId"]),
                )?;
                let result = &records[&format!("request:{request_ref}")]["result"];
                if input["terminal"]["output"] != result["text"] {
                    return Err(Error::new("corrupt-session", 503));
                }
            } else if !input["terminal"]["responseRef"].is_null() {
                return Err(Error::new("corrupt-session", 503));
            }
        }
        if let Some(request_ref) = v["responseRef"]
            .as_str()
            .filter(|_| k.starts_with("message:"))
        {
            let history_id = k
                .strip_prefix("message:")
                .and_then(|key| key.rsplit_once(':').map(|(id, _)| id))
                .ok_or_else(|| Error::new("corrupt-session", 503))?;
            let conversation = records
                .conversation_by_history(history_id)
                .ok_or_else(|| Error::new("corrupt-session", 503))?;
            let request = records
                .get(&format!("request:{request_ref}"))
                .ok_or_else(|| Error::new("corrupt-session", 503))?;
            validate_response_reference(
                records,
                request_ref,
                text(&conversation["key"]),
                text(&v["turnId"]),
                text(&request["owner"]["submissionId"]),
            )?;
            let result = &records[&format!("request:{request_ref}")]["result"];
            let calls = array(&result["toolCalls"]);
            let invalid_calls = if calls.is_empty() {
                v.get("toolCalls").is_some() || v.get("callRefs").is_some()
            } else {
                let call_refs = array(&v["callRefs"]);
                v["toolCalls"] != result["toolCalls"]
                    || call_refs.len() != calls.len()
                    || call_refs.iter().enumerate().any(|(index, reference)| {
                        let Some(reference) = reference.as_str() else {
                            return true;
                        };
                        records
                            .get(&format!("call:{reference}"))
                            .is_none_or(|call| {
                                call["responseRef"] != request_ref
                                    || call["providerCallId"] != calls[index]["id"]
                                    || call["name"] != calls[index]["name"]
                                    || call["rawArguments"] != calls[index]["arguments"]
                                    || call["turnId"] != v["turnId"]
                                    || call["conversationKey"] != conversation["key"]
                                    || call["submissionId"] != request["owner"]["submissionId"]
                            })
                    })
            };
            if v["content"] != result["text"] || v["blocks"] != result["blocks"] || invalid_calls {
                return Err(Error::new("corrupt-session", 503));
            }
        } else if k.starts_with("message:") && !v["responseRef"].is_null() {
            return Err(Error::new("corrupt-session", 503));
        }
        if k.starts_with("input:") {
            if let Some(request_ref) = v["terminal"]["responseRef"].as_str() {
                validate_response_reference(
                    records,
                    request_ref,
                    "main",
                    text(&v["turnId"]),
                    text(&v["submissionId"]),
                )?;
                let result = &records[&format!("request:{request_ref}")]["result"];
                if v["terminal"]["output"] != result["text"] {
                    return Err(Error::new("corrupt-session", 503));
                }
            } else if !v["terminal"]["responseRef"].is_null() {
                return Err(Error::new("corrupt-session", 503));
            }
        }
        if k.starts_with("request:") {
            if !v["resultBody"].is_null() {
                let body = &v["resultBody"];
                let hash = body["sha256"].as_str().unwrap_or_default();
                if v["result"].is_null()
                    || session_id(text(&body["ref"])).is_err()
                    || body["bytes"].as_u64().is_none()
                    || hash.len() != 64
                    || !hash.bytes().all(|byte| byte.is_ascii_hexdigit())
                {
                    return Err(Error::new("corrupt-session", 503));
                }
            }
            if !v["result"].is_null() && !valid_response_blocks(&v["result"]) {
                return Err(Error::new("corrupt-session", 503));
            }
            if !v["stop"].is_null()
                && v["stop"]
                    .get("details")
                    .is_some_and(|details| !details.is_object())
            {
                return Err(Error::new("corrupt-session", 503));
            }
            crate::usage::request_identity(v)?;
            if let Some(config) = init.get("config") {
                let input = input_for_submission(records, text(&v["owner"]["submissionId"]));
                let effective = if let Some(input) = input {
                    config_for_input(&input_binding_config(init, records, input)?, input)
                } else {
                    config.clone()
                };
                let role = if init["kind"] == "generation" {
                    &effective["generate"]
                } else {
                    conversation_role(&effective, text(&v["owner"]["configurationKey"]))
                };
                let catalog =
                    model_catalog(role).map_err(|_| Error::new("corrupt-session", 503))?;
                if v["model"] != role["model"]
                    || v["payload"]["model"]
                        != *catalog.get("wireModelId").unwrap_or(&catalog["id"])
                {
                    return Err(Error::new("corrupt-session", 503));
                }
            }
            read_payload(records, &v["payload"])?;
            if let Some(old) = previous.and_then(|r| r.get(k)) {
                if [
                    "requestRef",
                    "model",
                    "purpose",
                    "owner",
                    "summaryFor",
                    "sourceCommit",
                    "sourceCallRefs",
                    "targetConversationId",
                ]
                .iter()
                .any(|field| old[*field] != v[*field])
                    || old["payload"] != v["payload"]
                    || !old["result"].is_null() && old["result"] != v["result"]
                    || !old["result"].is_null() && old["resultBody"] != v["resultBody"]
                    || !old["resultBody"].is_null() && old["resultBody"] != v["resultBody"]
                    || !old["stop"].is_null()
                        && (v["stop"].is_null()
                            || old["stop"].get("details") != v["stop"].get("details"))
                {
                    return Err(Error::new("corrupt-session", 503));
                }
            }
        }
        if k.starts_with("compaction:") {
            if let Some(old) = previous.and_then(|r| r.get(k)) {
                let adoption = old.is_object()
                    && old["replacement"].is_null()
                    && v["replacement"].is_string()
                    && set(old, "replacement", v["replacement"].clone()) == *v;
                if old != v && !adoption {
                    return Err(Error::new("corrupt-session", 503));
                }
            }
        }
        if k.starts_with("call:")
            && previous
                .and_then(|r| r.get(k))
                .is_some_and(|old| !old["outcome"].is_null() && old != v)
        {
            return Err(Error::new("corrupt-session", 503));
        }
        if k.starts_with("call:") {
            if v.get("startedAt")
                .is_some_and(|value| value.as_u64().is_none())
            {
                return Err(Error::new("corrupt-session", 503));
            }
            if let Some(old) = previous.and_then(|r| r.get(k)) {
                let old_started = old.get("startedAt").unwrap_or(&Value::Null);
                let new_started = v.get("startedAt").unwrap_or(&Value::Null);
                let first_dispatch = number(&old["attempts"]) == 0 && number(&v["attempts"]) == 1;
                if !old_started.is_null() && old_started != new_started
                    || old_started.is_null() && !new_started.is_null() && !first_dispatch
                {
                    return Err(Error::new("corrupt-session", 503));
                }
            }
        }
        if k.starts_with("call:") && v.get("details").is_some_and(|details| !details.is_object()) {
            return Err(Error::new("corrupt-session", 503));
        }
        if k.starts_with("call:") {
            if !v["responseRef"].is_string() || k != &format!("call:{}", text(&v["callRef"])) {
                return Err(Error::new("corrupt-session", 503));
            }
            validate_call_response(records, v)?;
            if let Some(old) = previous.and_then(|r| r.get(k)) {
                for field in [
                    "responseRef",
                    "conversationKey",
                    "turnId",
                    "submissionId",
                    "providerCallId",
                    "name",
                    "rawArguments",
                    "deadlineAt",
                ] {
                    if old[field] != v[field] {
                        return Err(Error::new("corrupt-session", 503));
                    }
                }
                if !old["prepared"].is_null()
                    && (old["prepared"] != v["prepared"]
                        || old["preparedArtifact"] != v["preparedArtifact"])
                    || !old["preparedArtifact"].is_null()
                        && old["preparedArtifact"] != v["preparedArtifact"]
                {
                    return Err(Error::new("corrupt-session", 503));
                }
            }
        }
        if k.starts_with("conversation:")
            && v["turn"]["terminal"]["status"] == "completed"
            && (init["kind"] != "interactive" || !v["parent"].is_null())
        {
            let call = record(
                records,
                &format!("call:{}", text(&v["turn"]["terminal"]["callRef"])),
            )?;
            if call["conversationKey"] != v["key"]
                || call["submissionId"] != v["ownerSubmissionId"]
                || call["name"] != "end"
                || call["outcome"] != "completed"
                || call["evidence"].is_null()
                || call["evidence"]["isError"] == true
            {
                return Err(Error::new("corrupt-session", 503));
            }
        }
        if k.starts_with("message:") && previous.and_then(|r| r.get(k)).is_some_and(|old| old != v)
        {
            return Err(Error::new("corrupt-session", 503));
        }
        if k.starts_with("input:") {
            if let Some(binding_id) = v.get("bindingId").and_then(Value::as_str) {
                if binding_id != "initial"
                    && !records.contains_key(&format!("binding:{binding_id}"))
                {
                    return Err(Error::new("corrupt-session", 503));
                }
            }
            if ["stop", "terminal"].into_iter().any(|field| {
                v[field]
                    .get("details")
                    .is_some_and(|details| !details.is_object())
            }) {
                return Err(Error::new("corrupt-session", 503));
            }
            let changed_stop_details = previous.and_then(|r| r.get(k)).is_some_and(|old| {
                ["stop", "terminal"].into_iter().any(|field| {
                    !old[field].is_null()
                        && (v[field].is_null()
                            || old[field].get("details") != v[field].get("details"))
                })
            });
            let changed_identity = previous.and_then(|r| r.get(k)).is_some_and(|old| {
                old["requestId"] != v["requestId"]
                    || old["submissionId"] != v["submissionId"]
                    || old["bindingId"] != v["bindingId"]
                    || (!old["turnId"].is_null() && old["turnId"] != v["turnId"])
            });
            let conflicting_turn = v["turnId"].as_str().is_some_and(|turn| {
                [
                    records.input_by_turn(turn),
                    previous.and_then(|r| r.input_by_turn(turn)),
                ]
                .into_iter()
                .flatten()
                .any(|owner| {
                    owner["requestId"] != v["requestId"]
                        || owner["submissionId"] != v["submissionId"]
                })
            });
            if k != &format!("input:{}", text(&v["requestId"]))
                || number(&v["deadlineAt"]) < number(&v["acceptedAt"])
                || changed_identity
                || changed_stop_details
                || conflicting_turn
            {
                return Err(Error::new("corrupt-session", 503));
            }
        }
    }
    validate_delegation(records, previous, entries.clone())?;
    validate_timeline(records, previous, entries)?;
    Ok(())
}
pub(crate) fn init_kind(records: &Records) -> &str {
    text(&records["init"]["kind"])
}
pub(crate) fn validate_closed_history(records: &Records, c: &Value) -> Result<()> {
    let mut pending = HashSet::new();
    let corrupt = || Error::new("corrupt-session", 503);
    let sequence = records.history(text(&c["id"])).ok_or_else(corrupt)?;
    for (_, entry) in sequence.range(0, number(&c["messageCount"]) as usize, false) {
        let message = entry.value.as_ref();
        if let Some(calls) = message["toolCalls"].as_array() {
            for call in calls {
                if !pending.insert((message["turnId"].clone(), call["id"].clone())) {
                    return Err(corrupt());
                }
            }
        }
        if message["role"] == "tool"
            && !pending.remove(&(message["turnId"].clone(), message["callId"].clone()))
        {
            return Err(corrupt());
        }
    }
    if !pending.is_empty() {
        return Err(corrupt());
    }
    Ok(())
}
pub(crate) fn validate_timeline<'a>(
    records: &Records,
    previous: Option<&Records>,
    entries: impl Iterator<Item = (&'a String, &'a Value)>,
) -> Result<()> {
    if !branched(records) {
        return Ok(());
    }
    let corrupt = || Error::new("corrupt-session", 503);
    let current = records.get("timeline-current").ok_or_else(corrupt)?;
    serde_json::from_value::<BranchHead>(current.clone()).map_err(|_| corrupt())?;
    let branch = records
        .get(&format!("timeline-branch:{}", text(&current["branchId"])))
        .ok_or_else(corrupt)?;
    if branch["head"] != current["head"] || branch["frozen"] != false {
        return Err(corrupt());
    }
    for (key, value) in entries {
        #[cfg(test)]
        journal_candidate_tests::RECORD_VISITS.with(|count| count.set(count.get() + 1));
        if ["timeline-node:", "safe-point:", "history-base:", "rewind:"]
            .iter()
            .any(|p| key.starts_with(p))
            && previous
                .and_then(|p| p.get(key))
                .is_some_and(|old| old != value)
        {
            return Err(corrupt());
        }
        if key.starts_with("timeline-node:") {
            if key != &format!("timeline-node:{}", text(&value["head"]))
                || number(&value["commitSeq"]) == 0
                || records.path(text(&value["head"])).is_none()
            {
                return Err(corrupt());
            }
            if !value["parent"].is_null() {
                let parent = records
                    .get(&format!("timeline-node:{}", text(&value["parent"])))
                    .ok_or_else(corrupt)?;
                if number(&parent["commitSeq"]) >= number(&value["commitSeq"]) {
                    return Err(corrupt());
                }
            }
            if !value["conversation"].is_null() {
                let c = &value["conversation"];
                if number(&c["messageCount"]) > 0
                    && records
                        .history(text(&c["id"]))
                        .is_none_or(|sequence| number(&c["messageCount"]) as usize > sequence.len())
                {
                    return Err(corrupt());
                }
            }
        }
        if key.starts_with("history-base:") {
            let source = records
                .history(text(&value["source"]))
                .ok_or_else(corrupt)?;
            let point = records
                .get(&format!("safe-point:{}", text(&value["pointId"])))
                .ok_or_else(corrupt)?;
            if number(&value["count"]) as usize > source.len()
                || point["conversation"]["id"] != value["source"]
                || point["conversation"]["messageCount"] != value["count"]
            {
                return Err(corrupt());
            }
        }
        if key.starts_with("safe-point:") {
            if key != &format!("safe-point:{}", text(&value["pointId"])) {
                return Err(corrupt());
            }
            let saved = records
                .get(&format!("timeline-node:{}", text(&value["head"])))
                .ok_or_else(corrupt)?;
            if saved["pointId"] != value["pointId"]
                || saved["commitSeq"] != value["commitSeq"]
                || saved["safeKind"] != value["kind"]
                || saved["branchId"] != value["branchId"]
                || saved["conversation"] != value["conversation"]
                || saved["configuration"] != value["configuration"]
                || saved["bindingId"] != value["bindingId"]
                || (text(&value["bindingId"]) != "initial"
                    && !records.contains_key(&format!("binding:{}", text(&value["bindingId"]))))
            {
                return Err(corrupt());
            }
            let input = &value["input"];
            let workflow = &value["workflow"];
            let c = &value["conversation"];
            match text(&value["kind"]) {
                "interactive-start" => {
                    if init_kind(records) != "interactive"
                        || !saved["parent"].is_null()
                        || !c["turn"].is_null()
                        || !input.is_null()
                    {
                        return Err(corrupt());
                    }
                }
                "interactive-turn" => {
                    if init_kind(records) != "interactive"
                        || input["terminal"].is_null()
                        || c["turn"]["terminal"].is_null()
                        || input["turnId"] != c["turn"]["id"]
                        || input["requestId"] != c["turn"]["requestId"]
                        || input["submissionId"] != c["ownerSubmissionId"]
                        || !c["turn"]["batch"].is_null()
                        || !c["turn"]["request"].is_null()
                    {
                        return Err(corrupt());
                    }
                }
                "workflow-start" | "workflow-checkpoint" => {
                    if init_kind(records) != "workflow"
                        || !workflow["active"].is_null()
                        || !workflow["candidate"].is_null()
                        || !c.is_null()
                    {
                        return Err(corrupt());
                    }
                    if value["kind"] == "workflow-start"
                        && (number(&workflow["revision"]) != 0
                            || input["acceptedSeq"] != value["commitSeq"])
                    {
                        return Err(corrupt());
                    }
                    if value["kind"] == "workflow-checkpoint" && number(&workflow["revision"]) == 0
                    {
                        return Err(corrupt());
                    }
                    if let Some(previous) = previous.filter(|r| !r.contains_key(key)) {
                        let workflow_key = format!("workflow:{}", text(&input["submissionId"]));
                        if records.get(&workflow_key) != Some(workflow) {
                            return Err(corrupt());
                        }
                        if let Some(old) = previous.get(&workflow_key) {
                            if number(&workflow["revision"]) != number(&old["revision"]) + 1 {
                                return Err(corrupt());
                            }
                            let active = &old["active"];
                            if !active.is_null() {
                                let child =
                                    records.get(text(&active["ref"])).ok_or_else(corrupt)?;
                                if active["kind"] == "request" {
                                    if child["result"].is_null()
                                        || child["owner"]["submissionId"] != input["submissionId"]
                                    {
                                        return Err(corrupt());
                                    }
                                } else if child["turn"]["terminal"]["status"] != "completed"
                                    || child["ownerSubmissionId"] != input["submissionId"]
                                {
                                    return Err(corrupt());
                                }
                            }
                        } else if value["kind"] != "workflow-start" {
                            return Err(corrupt());
                        }
                    }
                }
                _ => return Err(corrupt()),
            }
            if !input.is_null() {
                let original = records
                    .get(&format!("input:{}", text(&input["requestId"])))
                    .ok_or_else(corrupt)?;
                if value["requestId"] != input["requestId"]
                    || value["branchId"] != input["branchId"]
                    || input["submissionId"] != original["submissionId"]
                    || input["parsed"] != original["parsed"]
                    || input["content"] != original["content"]
                {
                    return Err(corrupt());
                }
            }
            if !c.is_null() && previous.is_none_or(|r| !r.contains_key(key)) {
                validate_closed_history(records, c)?;
            }
        }
        if key.starts_with("timeline-branch:") {
            if key != &format!("timeline-branch:{}", text(&value["branchId"]))
                || !value["frozen"].is_boolean()
            {
                return Err(corrupt());
            }
            if !records.contains_key(&format!("timeline-node:{}", text(&value["head"])))
                || number(&value["createdSeq"]) == 0
            {
                return Err(corrupt());
            }
            if previous.and_then(|r| r.get(key)).is_some_and(|old| {
                old["frozen"] == true && (old["head"] != value["head"] || value["frozen"] != true)
            }) {
                return Err(corrupt());
            }
        }
        if key.starts_with("rewind:") {
            let receipt = &value["receipt"];
            let parameters = &value["parameters"];
            let options: RewindOptions =
                serde_json::from_value(parameters.clone()).map_err(|_| corrupt())?;
            identifier(&options.operation_id, true).map_err(|_| corrupt())?;
            if key != &format!("rewind:{}", options.operation_id) {
                return Err(corrupt());
            }
            serde_json::from_value::<BranchHead>(receipt["branch"].clone())
                .map_err(|_| corrupt())?;
            let created = records
                .get(&format!(
                    "timeline-branch:{}",
                    text(&receipt["branch"]["branchId"])
                ))
                .ok_or_else(corrupt)?;
            let point = records
                .get(&format!("safe-point:{}", text(&receipt["pointId"])))
                .ok_or_else(corrupt)?;
            if receipt["pointId"] != parameters["pointId"]
                || receipt["operationId"] != parameters["operationId"]
                || receipt["from"] != parameters["expectedHead"]
                || receipt["commitSeq"] != created["createdSeq"]
                || receipt["branch"]["head"] != point["head"]
            {
                return Err(corrupt());
            }
        }
    }
    Ok(())
}
