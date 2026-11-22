//! 固定分支事实与同边界本地摘要上的纯活动快照；不持有 Session 或执行任务。

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::attempt::{SelectedAttempt, select_attempts};
use crate::records::checkpoint::INVESTIGATION_PREFIX;
use crate::util::epoch_ms;

type Records = BTreeMap<String, Value>;

/// Ordinary values captured by the caller at the same boundary as records/seq.
/// Active request refs must describe the current pending attempt, not an older retry.
///
/// A single committed notice carries this same ordinary value to every observer,
/// so it is copied per queue without keeping any records, order or projection.
#[derive(Default, Clone)]
pub(crate) struct ActivityRuntime {
    pub(crate) active_requests: BTreeSet<String>,
    pub(crate) active_tool_calls: BTreeSet<String>,
    pub(crate) active_turns: BTreeSet<String>,
    pub(crate) partials: Vec<Value>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Owner<'a> {
    submission: Option<&'a str>,
    turn: Option<&'a str>,
    conversation: Option<&'a str>,
}

struct Request<'a> {
    reference: &'a str,
    value: &'a Value,
    owner: Owner<'a>,
    conversation_id: Option<&'a str>,
    attempts: Vec<SelectedAttempt<'a>>,
    status: &'static str,
}

/// `records`/`order` are already filtered to the caller's fixed branch/head.
/// Snapshot capture, lifecycle and current read authorization belong to Session.
pub(crate) fn activity_view(
    records: &BTreeMap<String, Value>,
    order: &[String],
    commit_seq: u64,
    runtime: &ActivityRuntime,
    conversation_id: Option<&str>,
) -> Result<Value> {
    if conversation_id == Some("") {
        return Err(Error::new("invalid-activity-scope", 400));
    }
    let session = record(records, "session")?;
    let selected_input = loop_input(records, order, text(session, "kind")?)?;
    let requests = requests(records, order, runtime)?;
    let mut conversations = Vec::new();
    let mut identities = BTreeSet::new();
    for (key, conversation) in records.iter().filter(|(key, _)| is_conversation(key)) {
        agrees(conversation, "key", key)?;
        let id = text(conversation, "conversationId")?;
        if !identities.insert(id) {
            return Err(corrupt());
        }
        let turn = if key == "conversation:main" {
            main_turn(records, order)?
        } else {
            let turn = text(conversation, "turnId")?;
            conversation_identity(records, key, turn, turn_owner(records, turn)?)?;
            Some(turn)
        };
        if let Some(input) = selected_input {
            if turn.map(|turn| turn_owner(records, turn)).transpose()? != Some(input) {
                continue;
            }
        }
        let (parent, generation) = parent_identity(records, key, conversation)?;
        let status = match turn {
            None => "idle",
            Some(turn) => {
                let status = text(turn_record(records, turn)?, "status")?;
                if terminal(status) || status == "blocked" {
                    status
                } else if runtime.active_turns.contains(turn) {
                    "working"
                } else {
                    "blocked"
                }
            }
        };
        let owned: Vec<_> = requests
            .iter()
            .filter(|request| request.owner.turn == turn && turn.is_some())
            .collect();
        let calls = turn
            .map(|turn| calls_for(records, turn))
            .transpose()?
            .unwrap_or_default();
        let activity = if turn.is_none() || terminal(status) {
            "idle"
        } else if owned.iter().any(|request| request.status == "running") {
            "model"
        } else if calls.iter().any(|call| {
            call["status"] == "running"
                && call["dispatchStarted"] != false
                && call["callRef"]
                    .as_str()
                    .is_some_and(|reference| runtime.active_tool_calls.contains(reference))
                && !coordination_wait(call)
        }) {
            "tool"
        } else {
            "waiting"
        };
        let mut row = json!({
            "conversationId": id, "parentConversationId": parent,
            "turnId": turn, "generation": generation, "status": status,
            "activity": activity,
            "modelCalls": owned.iter().map(|request| request.attempts.len()).sum::<usize>(),
            "toolCalls": calls.len(),
            "lastEventAt": last_event(records, turn, &owned, &calls)?,
        });
        if key.starts_with(INVESTIGATION_PREFIX) && parent.is_none() {
            row["investigationRef"] = json!(key);
        }
        conversations.push(row);
    }
    if let Some(id) = conversation_id {
        conversations.retain(|row| row["conversationId"] == id);
        if conversations.is_empty() {
            return Err(Error::new("conversation-not-found", 404));
        }
    }
    let selected: Vec<_> = requests
        .iter()
        .filter(|request| {
            selected_input.is_none_or(|input| request.owner.submission == Some(input))
                && conversation_id.is_none_or(|id| request.conversation_id == Some(id))
        })
        .collect();
    let request_rows = selected
        .iter()
        .map(|request| {
            Ok(json!({
                "requestRef": request.reference,
                "origin": text(request.value, "origin")?,
                "purpose": text(request.value, "purpose")?,
                "status": request.status,
                "conversationId": request.conversation_id,
            }))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut view = json!({
        "sessionId": text(session, "sessionId")?, "commitSeq": commit_seq,
        "conversations": conversations, "requests": request_rows,
    });
    let partials = partials(records, &selected, runtime);
    if !partials.is_empty() {
        view["partials"] = json!(partials);
    }
    Ok(view)
}

fn is_conversation(key: &str) -> bool {
    key == "conversation:main"
        || key.starts_with(INVESTIGATION_PREFIX)
        || key.starts_with("conversation:child:")
}

/// One turn's frozen owner binding: the input that opened it and its conversation.
pub(super) struct TurnBinding {
    pub(super) submission: String,
    pub(super) conversation: String,
}

/// The visible conversations and their turn→owner bindings, without a projection.
///
/// Shares [`activity_view`]'s rules so tool metadata never interprets a second
/// copy of conversation identity, loop-round scoping or turn ownership. The
/// bindings come from the frozen request owners, so a superseded loop round or
/// recovery lifecycle still validates its own calls; `visible` follows the
/// activity projection's round filter and scopes selection only.
pub(super) fn visible_bindings(
    records: &Records,
    order: &[String],
) -> Result<(String, BTreeMap<String, TurnBinding>, BTreeSet<String>)> {
    let session = record(records, "session")?;
    let selected_input = loop_input(records, order, text(session, "kind")?)?;
    let mut bindings: BTreeMap<String, TurnBinding> = BTreeMap::new();
    for (key, request) in records
        .iter()
        .filter(|(key, _)| key.starts_with("request:"))
    {
        let reference = key.strip_prefix("request:").ok_or_else(corrupt)?;
        if request["origin"] == "manual-compaction" {
            super::request::manual_owner(records, reference, request)?;
            continue;
        }
        let owner = request.get("owner").ok_or_else(corrupt)?;
        if owner.get("operationId").is_some() {
            return Err(corrupt());
        }
        let submission = text(owner, "submissionId")?;
        let conversation_key = optional_text(owner, "conversationKey")?;
        let Some(turn) = optional_text(owner, "turnId")? else {
            if conversation_key.is_some() {
                return Err(corrupt());
            }
            continue;
        };
        let Some(conversation_key) = conversation_key else {
            return Err(corrupt());
        };
        // The canonical opening input: the main turn's own requestId; elsewhere
        // the frozen owner's submission itself.
        let canonical = if conversation_key == "conversation:main" {
            turn_owner(records, turn)?
        } else {
            submission
        };
        if turn_owner(records, turn)? != canonical {
            return Err(corrupt());
        }
        let conversation = conversation_identity(records, conversation_key, turn, canonical)?;
        let binding = TurnBinding {
            submission: canonical.to_owned(),
            conversation: conversation.to_owned(),
        };
        if let Some(prior) = bindings.insert(turn.to_owned(), binding)
            && (prior.submission != canonical || prior.conversation != conversation)
        {
            return Err(corrupt());
        }
    }
    let mut visible = BTreeSet::new();
    for (key, conversation) in records.iter().filter(|(key, _)| is_conversation(key)) {
        agrees(conversation, "key", key)?;
        let id = text(conversation, "conversationId")?;
        let turn = if key == "conversation:main" {
            main_turn(records, order)?
        } else {
            Some(text(conversation, "turnId")?)
        };
        // A loop round only exposes the conversations its own activity shows.
        if let Some(input) = selected_input
            && turn.map(|turn| turn_owner(records, turn)).transpose()? != Some(input)
        {
            continue;
        }
        visible.insert(id.to_owned());
    }
    Ok((text(session, "sessionId")?.to_owned(), bindings, visible))
}

fn loop_input<'a>(records: &'a Records, order: &[String], kind: &str) -> Result<Option<&'a str>> {
    if kind != "loop" {
        return Ok(None);
    }
    if let Some(active) = records
        .get("loop")
        .map(|value| optional_text(value, "active"))
        .transpose()?
        .flatten()
    {
        input_record(records, active)?;
        return Ok(Some(active));
    }
    // Scheduled time is the round's identity; physical admission order resolves
    // equal/missing instants without assuming BTreeMap key order is chronology.
    let mut latest = None;
    for key in order.iter().filter(|key| key.starts_with("input:")) {
        let Some(input) = records.get(key) else {
            continue;
        };
        let id = text(input, "requestId")?;
        if key != &format!("input:{id}") {
            return Err(corrupt());
        }
        let at = ["scheduledAt", "acceptedAt"]
            .iter()
            .find_map(|field| input[*field].as_str().and_then(epoch_ms));
        if latest.is_none_or(|(prior, _)| at >= prior) {
            latest = Some((at, id));
        }
    }
    Ok(latest.map(|(_, id)| id))
}

fn main_turn<'a>(records: &'a Records, order: &[String]) -> Result<Option<&'a str>> {
    let mut last = None;
    for key in order.iter().rev().filter(|key| key.starts_with("input:")) {
        let Some(input) = records.get(key) else {
            continue;
        };
        let Some(turn) = optional_text(input, "turnId")? else {
            continue;
        };
        let value = turn_record(records, turn)?;
        if last.is_none() {
            last = Some(turn);
        }
        if !terminal(text(value, "status")?) {
            return Ok(Some(turn));
        }
    }
    Ok(last)
}

fn requests<'a>(
    records: &'a Records,
    order: &'a [String],
    runtime: &ActivityRuntime,
) -> Result<Vec<Request<'a>>> {
    let mut attempts: BTreeMap<&str, Vec<SelectedAttempt<'_>>> = BTreeMap::new();
    for attempt in select_attempts(records, order)? {
        if attempt.number == 0 {
            return Err(corrupt());
        }
        request_record(records, attempt.request_reference)?;
        agrees(attempt.value, "requestRef", attempt.request_reference)?;
        attempts
            .entry(attempt.request_reference)
            .or_default()
            .push(attempt);
    }
    let mut result = Vec::new();
    for key in order {
        let Some(reference) = key.strip_prefix("request:") else {
            continue;
        };
        if !records.contains_key(key) {
            continue;
        }
        let value = request_record(records, reference)?;
        if value["origin"] == "manual-compaction" {
            let op_id = super::request::manual_owner(records, reference, value)?;
            let op = record(records, &format!("compaction-op:{op_id}"))?;
            let main_cid = text(record(records, "conversation:main")?, "conversationId")?;
            let attempts = attempts.remove(reference).unwrap_or_default();
            let current = attempts.iter().max_by_key(|attempt| attempt.number);
            let stopped = op["status"] == "cancelled";
            let finished = !matches!(op["status"].as_str(), Some("pending" | "blocked"));
            let status = if value.get("result").is_some_and(|result| !result.is_null())
                || attempts
                    .iter()
                    .any(|attempt| attempt.value["status"] == "succeeded")
            {
                "completed"
            } else if stopped {
                "cancelled"
            } else {
                match current.and_then(|attempt| attempt.value["status"].as_str()) {
                    None if current.is_none() => "pending",
                    Some("failed") => "failed",
                    Some("pending") if !finished && runtime.active_requests.contains(reference) => {
                        "running"
                    }
                    Some("pending") => "unknown",
                    _ => return Err(corrupt()),
                }
            };
            result.push(Request {
                reference,
                value,
                owner: Owner {
                    submission: None,
                    turn: None,
                    conversation: Some("conversation:main"),
                },
                conversation_id: Some(main_cid),
                attempts,
                status,
            });
            continue;
        }
        let owner = owner(records, value)?;
        let submission = owner.submission.ok_or_else(corrupt)?;
        let conversation_id = owner
            .conversation
            .map(|key| {
                conversation_identity(records, key, owner.turn.ok_or_else(corrupt)?, submission)
            })
            .transpose()?;
        let attempts = attempts.remove(reference).unwrap_or_default();
        let current = attempts.iter().max_by_key(|attempt| attempt.number);
        let owner_state = owner_state(records, owner)?;
        let invalidated = current.is_some_and(|attempt| {
            attempt.value["status"] == "cancelled"
                || records.contains_key(&format!("interrupt:{reference}:{}", attempt.number))
        });
        let status = if value.get("result").is_some_and(|result| !result.is_null())
            || attempts
                .iter()
                .any(|attempt| attempt.value["status"] == "succeeded")
        {
            "completed"
        } else if owner_state.stopped || invalidated {
            "cancelled"
        } else {
            match current.and_then(|attempt| attempt.value["status"].as_str()) {
                None if current.is_none() => "pending",
                Some("failed") => "failed",
                Some("cancelled") => "cancelled",
                Some("pending")
                    if !owner_state.finished && runtime.active_requests.contains(reference) =>
                {
                    "running"
                }
                Some("pending") => "unknown",
                _ => return Err(corrupt()),
            }
        };
        result.push(Request {
            reference,
            value,
            owner,
            conversation_id,
            attempts,
            status,
        });
    }
    if !attempts.is_empty() {
        return Err(corrupt());
    }
    Ok(result)
}

// Same frozen-owner/summaryFor reading rule as usage.rs; deliberately local so
// activity does not depend on another surface's private aggregation helpers.
fn own(value: &Value) -> Result<Owner<'_>> {
    let value = value.get("owner").ok_or_else(corrupt)?;
    if value.get("operationId").is_some() {
        return Err(corrupt());
    }
    Ok(Owner {
        submission: Some(text(value, "submissionId")?),
        turn: optional_text(value, "turnId")?,
        conversation: optional_text(value, "conversationKey")?,
    })
}

fn owner<'a>(records: &'a Records, mut value: &'a Value) -> Result<Owner<'a>> {
    let mut seen = BTreeSet::new();
    loop {
        let owner = own(value)?;
        let submission = owner.submission.ok_or_else(corrupt)?;
        if let Some(source) = optional_text(value, "summaryFor")? {
            if !seen.insert(source) {
                return Err(corrupt());
            }
            value = request_record(records, source)?;
            if own(value)? != owner {
                return Err(corrupt());
            }
        } else if value["purpose"] == "recall" || value.get("recallFor").is_some() {
            if value["purpose"] != "recall" {
                return Err(corrupt());
            }
            let link =
                crate::core::model::parse_recall_link(value.get("recallFor").ok_or_else(corrupt)?)?;
            let answer_ref = value["recallFor"]["answerRef"]
                .as_str()
                .ok_or_else(corrupt)?;
            if !seen.insert(answer_ref) {
                return Err(corrupt());
            }
            let served = request_record(records, answer_ref)?;
            if served["purpose"] != "answer" || own(served)? != owner {
                return Err(corrupt());
            }
            let call = record(records, &format!("call:{}", link.call_ref))?;
            if call["callRef"].as_str() != Some(link.call_ref.as_str())
                || call["turnId"].as_str() != owner.turn
                || call["requestId"].as_str() != Some(submission)
            {
                return Err(corrupt());
            }
            value = served;
        } else {
            input_record(records, submission)?;
            if let Some(turn) = owner.turn {
                if turn_owner(records, turn)? != submission {
                    return Err(corrupt());
                }
            }
            if owner.conversation.is_some() != owner.turn.is_some() {
                return Err(corrupt());
            }
            return Ok(owner);
        }
    }
}

fn conversation_identity<'a>(
    records: &'a Records,
    key: &str,
    turn: &str,
    submission: &str,
) -> Result<&'a str> {
    if !is_conversation(key) || turn_owner(records, turn)? != submission {
        return Err(corrupt());
    }
    let conversation = record(records, key)?;
    agrees(conversation, "key", key)?;
    input_record(records, submission)?;
    let current = text(conversation, "conversationId")?;
    let is_main_turn = records
        .iter()
        .any(|(id, value)| id.starts_with("input:") && value["turnId"].as_str() == Some(turn));
    if key == "conversation:main" {
        if !is_main_turn {
            return Err(corrupt());
        }
        return Ok(current);
    }
    if is_main_turn {
        return Err(corrupt());
    }
    let current_turn = text(conversation, "turnId")?;
    if turn_owner(records, current_turn)? != submission {
        return Err(corrupt());
    }
    agrees(conversation, "requestId", submission)?;
    if current_turn == turn {
        return Ok(current);
    }
    if !key.starts_with(INVESTIGATION_PREFIX) {
        return Err(corrupt());
    }
    if records.iter().any(|(other_key, other)| {
        is_conversation(other_key) && other_key != key && other["turnId"].as_str() == Some(turn)
    }) {
        return Err(corrupt());
    }
    let mut identities = BTreeSet::new();
    for (id, value) in records {
        // Opening metadata proves lifecycle identity, not the logical key; that
        // association is still supplied by the original frozen request owner.
        if let Some(message) = id.strip_prefix("message:")
            && let Some((conversation_id, index)) = message.rsplit_once(':')
            && index == "1"
            && value["turnId"].as_str() == Some(turn)
            && value["index"] == 1
        {
            identities.insert(conversation_id);
        }
        if is_conversation(id)
            && value["parent"]["conversationKey"].as_str() == Some(key)
            && value["parent"]["turnId"].as_str() == Some(turn)
        {
            identities.insert(text(&value["parent"], "conversationId")?);
        }
    }
    if identities.len() != 1 {
        return Err(corrupt());
    }
    let identity = *identities.first().expect("one historical identity");
    if records.iter().any(|(other_key, other)| {
        is_conversation(other_key)
            && other_key != key
            && other["conversationId"].as_str() == Some(identity)
    }) {
        return Err(corrupt());
    }
    Ok(identity)
}

fn parent_identity<'a>(
    records: &'a Records,
    key: &str,
    value: &'a Value,
) -> Result<(Option<&'a str>, u64)> {
    let Some(parent) = value.get("parent").filter(|parent| !parent.is_null()) else {
        if key.starts_with("conversation:child:") {
            return Err(corrupt());
        }
        return Ok((None, 0));
    };
    if !key.starts_with("conversation:child:") {
        return Err(corrupt());
    }
    let parent_key = text(parent, "conversationKey")?;
    let parent_turn = text(parent, "turnId")?;
    let submission = turn_owner(records, text(value, "turnId")?)?;
    let identity = conversation_identity(records, parent_key, parent_turn, submission)?;
    if identity != text(parent, "conversationId")? {
        return Err(corrupt());
    }
    let mut seen = BTreeSet::from([key]);
    let mut ancestor = parent_key;
    while seen.insert(ancestor) {
        let ancestor_record = record(records, ancestor)?;
        match ancestor_record
            .get("parent")
            .filter(|parent| !parent.is_null())
        {
            Some(parent) => ancestor = text(parent, "conversationKey")?,
            None => {
                let generation = value["generation"].as_u64().ok_or_else(corrupt)?;
                let parent_generation = if parent_key.starts_with("conversation:child:") {
                    record(records, parent_key)?["generation"]
                        .as_u64()
                        .ok_or_else(corrupt)?
                } else {
                    0
                };
                if generation != parent_generation.checked_add(1).ok_or_else(corrupt)? {
                    return Err(corrupt());
                }
                return Ok((Some(identity), generation));
            }
        }
    }
    Err(corrupt())
}

struct OwnerState {
    stopped: bool,
    finished: bool,
}

fn owner_state(records: &Records, owner: Owner<'_>) -> Result<OwnerState> {
    let submission = owner.submission.ok_or_else(corrupt)?;
    let input_status = text(input_record(records, submission)?, "status")?;
    let turn_status = owner
        .turn
        .map(|turn| text(turn_record(records, turn)?, "status"))
        .transpose()?;
    let stop = records.get("stop").is_some_and(|stop| {
        stop.get("operationId").is_none_or(Value::is_null)
            && stop["requestId"].as_str().is_none_or(|id| id == submission)
    });
    let cancelled = |status| matches!(status, "cancelled" | "discarded");
    Ok(OwnerState {
        stopped: cancelled(input_status) || turn_status.is_some_and(cancelled) || stop,
        finished: terminal(input_status) || turn_status.is_some_and(terminal) || stop,
    })
}

fn terminal(status: &str) -> bool {
    matches!(status, "completed" | "failed" | "cancelled" | "discarded")
}

fn calls_for<'a>(records: &'a Records, turn: &str) -> Result<Vec<&'a Value>> {
    let mut calls = BTreeMap::new();
    for (key, call) in records
        .iter()
        .filter(|(key, value)| key.starts_with("call:") && value["turnId"].as_str() == Some(turn))
    {
        let reference = text(call, "callRef")?;
        if key != &format!("call:{reference}") || calls.insert(reference, call).is_some() {
            return Err(corrupt());
        }
    }
    Ok(calls.into_values().collect())
}

fn coordination_wait(call: &Value) -> bool {
    match call["name"].as_str() {
        Some("conversation_observe") => {
            call["prepared"]["wait"] == true
                || call.get("dispatchStarted").is_none() && call["prepared"].is_null()
        }
        Some("conversation_message") => call["prepared"]["mode"] == "ask",
        _ => false,
    }
}

fn last_event<'a>(
    records: &'a Records,
    turn: Option<&str>,
    requests: &[&Request<'a>],
    calls: &[&'a Value],
) -> Result<Option<&'a str>> {
    let Some(turn) = turn else {
        return Ok(None);
    };
    let mut latest: Option<(i64, &str)> = None;
    let mut inspect = |value: &'a Value| -> Result<()> {
        for field in [
            "startedAt",
            "endedAt",
            "finishedAt",
            "createdAt",
            "acceptedAt",
            "recordedAt",
            "frozenAt",
            "completedAt",
            "failedAt",
            "cancelledAt",
            "blockedAt",
            "terminalAt",
        ] {
            if let Some(at) = optional_text(value, field)? {
                let instant = epoch_ms(at).ok_or_else(corrupt)?;
                if latest.is_none_or(|(previous, _)| instant > previous) {
                    latest = Some((instant, at));
                }
            }
        }
        Ok(())
    };
    inspect(turn_record(records, turn)?)?;
    for request in requests {
        inspect(request.value)?;
        for attempt in &request.attempts {
            inspect(attempt.value)?;
        }
    }
    for call in calls {
        inspect(call)?;
    }
    for (_, value) in records.iter().filter(|(key, value)| {
        key.starts_with("message:") && value["turnId"].as_str() == Some(turn)
    }) {
        inspect(value)?;
    }
    Ok(latest.map(|(_, at)| at))
}

fn partials(records: &Records, selected: &[&Request<'_>], runtime: &ActivityRuntime) -> Vec<Value> {
    runtime.partials.iter().filter_map(|partial| {
        let reference = partial["requestRef"].as_str()?;
        let request = selected.iter().find(|request| request.reference == reference)?;
        let current = request.attempts.iter().max_by_key(|attempt| attempt.number)?;
        // 失效决定或已取消的最新 attempt 不再算在途预览。保留资格仍归持有
        // 进程;除此之外只核原 attempt 身份,不以 owner 生命周期为必要条件。
        if current.value["status"] == "cancelled"
            || records.contains_key(&format!("interrupt:{reference}:{}", current.number))
        {
            return None;
        }
        if current.number != partial["attempt"].as_u64()?
            || partial
                .get("conversationId")
                .is_some_and(|value| *value != json!(request.conversation_id))
            || partial
                .get("turnId")
                .is_some_and(|value| *value != json!(request.owner.turn))
        {
            return None;
        }
        let blocks = partial["blocks"].as_array()?;
        Some(json!({"requestRef": reference, "attempt": current.number,
            "conversationId": request.conversation_id, "turnId": request.owner.turn, "blocks": blocks}))
    }).collect()
}

fn request_record<'a>(records: &'a Records, reference: &str) -> Result<&'a Value> {
    if reference.is_empty() {
        return Err(corrupt());
    }
    let value = record(records, &format!("request:{reference}"))?;
    agrees(value, "requestRef", reference)?;
    text(value, "origin")?;
    text(value, "purpose")?;
    Ok(value)
}

fn input_record<'a>(records: &'a Records, id: &str) -> Result<&'a Value> {
    let value = record(records, &format!("input:{id}"))?;
    if text(value, "requestId")? != id {
        return Err(corrupt());
    }
    Ok(value)
}

fn turn_record<'a>(records: &'a Records, turn: &str) -> Result<&'a Value> {
    let value = record(records, &format!("turn:{turn}"))?;
    if text(value, "turnId")? != turn {
        return Err(corrupt());
    }
    Ok(value)
}

fn turn_owner<'a>(records: &'a Records, turn: &str) -> Result<&'a str> {
    text(turn_record(records, turn)?, "requestId")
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

#[cfg(test)]
mod tests {
    use super::*;

    const MAIN: &str = "conversation:main";
    const ROOT: &str = "conversation:investigation:scan";
    const CHILD: &str = "conversation:child:root-turn:child";
    const AT: &str = "2026-01-01T10:00:00Z";

    struct Snapshot {
        records: Records,
        order: Vec<String>,
        runtime: ActivityRuntime,
    }

    impl Snapshot {
        fn new(kind: &str) -> Self {
            let mut result = Self {
                records: Records::new(),
                order: Vec::new(),
                runtime: ActivityRuntime::default(),
            };
            result.put(
                "session",
                json!({"sessionId":"s1", "kind":kind, "channel":"test", "createdAt":AT}),
            );
            result.input("r1", "accepted", None);
            result
        }
        fn put(&mut self, key: &str, value: Value) {
            if !self.records.contains_key(key) {
                self.order.push(key.into());
            }
            self.records.insert(key.into(), value);
        }
        fn input(&mut self, id: &str, status: &str, turn: Option<&str>) {
            self.put(&format!("input:{id}"), json!({"requestId":id, "status":status, "turnId":turn, "acceptedAt":AT, "content":"SECRET"}));
        }
        fn turn(&mut self, turn: &str, input: &str, status: &str) {
            self.put(
                &format!("turn:{turn}"),
                json!({"turnId":turn, "requestId":input, "status":status, "startedAt":AT}),
            );
        }
        fn root(&mut self, key: &str, id: &str, turn: &str) {
            self.put(key, json!({"key":key, "conversationId":id, "turnId":turn, "messageCount":2, "configuration":"default"}));
            self.put(
                &format!("message:{id}:0"),
                json!({"index":0,"role":"system","content":"SECRET"}),
            );
            self.put(
                &format!("message:{id}:1"),
                json!({"index":1,"role":"user","content":"SECRET","turnId":turn}),
            );
        }
        fn child(&mut self) {
            self.turn("child-turn", "r1", "running");
            self.root(CHILD, "child-id", "child-turn");
            let value = self.records.get_mut(CHILD).unwrap();
            value["status"] = json!("working");
            value["generation"] = json!(1);
            value["requestId"] = json!("r1");
            value["parent"] =
                json!({"conversationKey":ROOT,"conversationId":"root-id","turnId":"root-turn"});
        }
        fn request(
            &mut self,
            reference: &str,
            input: &str,
            turn: Option<&str>,
            key: Option<&str>,
            purpose: &str,
        ) {
            let mut owner = json!({"submissionId":input});
            if let Some(turn) = turn {
                owner["turnId"] = json!(turn);
            }
            if let Some(key) = key {
                owner["conversationKey"] = json!(key);
            }
            let origin = if key.is_some_and(|key| key.starts_with("conversation:child:")) {
                format!(
                    "child-{}",
                    self.records["session"]["kind"].as_str().unwrap()
                )
            } else {
                self.records["session"]["kind"].as_str().unwrap().to_owned()
            };
            self.put(&format!("request:{reference}"), json!({"owner":owner,"origin":origin,"purpose":purpose,"model":"p/m","messages":[{"content":"SECRET"}],"frozenAt":AT}));
        }
        fn attempt(&mut self, reference: &str, number: u64, status: &str) {
            self.put(
                &format!("attempt:{reference}:{number}"),
                json!({"number":number,"status":status,"startedAt":AT,"text":"SECRET"}),
            );
        }
        fn view(&self, scope: Option<&str>) -> Value {
            activity_view(&self.records, &self.order, 19, &self.runtime, scope).unwrap()
        }
        fn error(&self, scope: Option<&str>) -> (String, u16) {
            let error =
                activity_view(&self.records, &self.order, 19, &self.runtime, scope).unwrap_err();
            (error.code, error.status)
        }
        fn call(&mut self, reference: &str, name: &str, prepared: Value) {
            self.put(&format!("call:{reference}"), json!({"callRef":reference,"name":name,"requestId":"r1","turnId":"root-turn","status":"running","prepared":prepared,"rawArguments":"SECRET", "evidence":{"value":"SECRET"}}));
        }
    }

    #[test]
    fn an_invalidated_attempt_is_not_running_and_drops_its_preview() {
        let mut snapshot = Snapshot::new("interactive");
        snapshot.put(
            MAIN,
            json!({"conversationId": "main-id", "messageCount": 1}),
        );
        snapshot.turn("open", "r1", "running");
        snapshot.input("r1", "accepted", Some("open"));
        snapshot.request("current", "r1", Some("open"), Some(MAIN), "answer");
        snapshot.attempt("current", 1, "pending");
        snapshot.runtime.active_requests.insert("current".into());
        snapshot.runtime.partials = vec![json!({
            "requestRef": "current", "attempt": 1, "conversationId": "main-id",
            "turnId": "open", "blocks": [{"kind": "text", "text": "SECRET"}],
        })];
        assert_eq!(snapshot.view(None)["requests"][0]["status"], "running");
        assert!(snapshot.view(None).get("partials").is_some());
        snapshot.put(
            "interrupt:current:1",
            json!({"requestRef": "current", "attempt": 1}),
        );
        let invalidated = snapshot.view(None);
        assert_eq!(invalidated["requests"][0]["status"], "cancelled");
        assert!(invalidated.get("partials").is_none());
        assert_eq!(invalidated["conversations"][0]["modelCalls"], 1);
        snapshot.records.remove("interrupt:current:1");
        snapshot.records.get_mut("attempt:current:1").unwrap()["status"] = json!("cancelled");
        snapshot.records.get_mut("attempt:current:1").unwrap()["usage"] = json!({"input": 2});
        assert_eq!(snapshot.view(None)["requests"][0]["status"], "cancelled");
        assert!(snapshot.view(None).get("partials").is_none());
    }

    #[test]
    fn main_uses_open_included_turn_then_latest_and_never_queued_turn() {
        let mut snapshot = Snapshot::new("interactive");
        snapshot.put(MAIN, json!({"conversationId":"main-id","messageCount":1}));
        let idle = snapshot.view(None);
        assert_eq!(
            idle["conversations"][0],
            json!({"conversationId":"main-id", "parentConversationId":null,"generation":0,"turnId":null,"status":"idle","activity":"idle","modelCalls":0,"toolCalls":0,"lastEventAt":null})
        );
        snapshot.turn("old", "r1", "completed");
        snapshot.input("r1", "accepted", Some("old"));
        snapshot.input("r2", "accepted", Some("open"));
        snapshot.turn("open", "r2", "running");
        snapshot.input("steer", "accepted", Some("open"));
        snapshot.input("queued", "queued", None);
        snapshot.request("old", "r1", Some("old"), Some(MAIN), "answer");
        snapshot.attempt("old", 1, "succeeded");
        snapshot.request("current", "r2", Some("open"), Some(MAIN), "answer");
        snapshot.attempt("current", 1, "pending");
        snapshot.runtime.active_requests.insert("current".into());
        let cold = snapshot.view(None);
        assert_eq!(cold["conversations"][0]["turnId"], "open");
        assert_eq!(cold["conversations"][0]["status"], "blocked");
        assert_eq!(cold["conversations"][0]["modelCalls"], 1);
        snapshot.runtime.active_turns.insert("open".into());
        assert_eq!(snapshot.view(None)["conversations"][0]["status"], "working");
        snapshot.records.get_mut("turn:open").unwrap()["status"] = json!("blocked");
        assert_eq!(snapshot.view(None)["conversations"][0]["status"], "blocked");
        snapshot.records.get_mut("turn:open").unwrap()["status"] = json!("completed");
        assert_eq!(snapshot.view(None)["conversations"][0]["activity"], "idle");
        assert_eq!(snapshot.view(None)["conversations"][0]["turnId"], "open");
        snapshot.records.get_mut("turn:old").unwrap()["status"] = json!("running");
        assert_eq!(
            snapshot.view(None)["conversations"][0]["turnId"],
            "old",
            "an older open included turn precedes a later terminal turn"
        );
        snapshot.turn("unbound", "r2", "running");
        snapshot.records.get_mut("request:current").unwrap()["owner"]["turnId"] = json!("unbound");
        assert_eq!(
            snapshot.error(None).0,
            "corrupt-session",
            "main cannot claim an unbound child/investigation turn"
        );
    }

    #[test]
    fn roots_children_direct_requests_scope_counts_and_no_body_leak() {
        let mut snapshot = Snapshot::new("workflow");
        snapshot.turn("root-turn", "r1", "running");
        snapshot.root(ROOT, "root-id", "root-turn");
        snapshot.child();
        for (reference, turn, key, purpose) in [
            ("answer", "root-turn", ROOT, "answer"),
            ("ask", "root-turn", ROOT, "ask"),
            ("summary", "root-turn", ROOT, "summary"),
            ("child", "child-turn", CHILD, "answer"),
        ] {
            snapshot.request(reference, "r1", Some(turn), Some(key), purpose);
            snapshot.attempt(reference, 1, "succeeded");
        }
        snapshot.records.get_mut("request:summary").unwrap()["summaryFor"] = json!("answer");
        snapshot.request("direct", "r1", None, None, "answer");
        snapshot.attempt("direct", 1, "succeeded");
        snapshot.call("tool", "fetch", json!({"secret":"SECRET"}));
        snapshot.call("end", "end", json!({"secret":"SECRET"}));
        snapshot.records.get_mut("call:end").unwrap()["status"] = json!("completed");
        snapshot.put("message:root-id:2", json!({"index":2,"turnId":"root-turn","role":"assistant","content":"SECRET", "createdAt":"2026-01-01T12:00:00+02:00"}));
        snapshot.records.get_mut("attempt:ask:1").unwrap()["finishedAt"] =
            json!("2026-01-01T10:01:00Z");
        let view = snapshot.view(None);
        let rows = view["conversations"].as_array().unwrap();
        let root = rows
            .iter()
            .find(|row| row["conversationId"] == "root-id")
            .unwrap();
        let child = rows
            .iter()
            .find(|row| row["conversationId"] == "child-id")
            .unwrap();
        assert_eq!(root["investigationRef"], ROOT);
        assert_eq!(root["modelCalls"], 3);
        assert_eq!(root["toolCalls"], 2);
        assert_eq!(root["lastEventAt"], "2026-01-01T10:01:00Z");
        assert_eq!(child["parentConversationId"], "root-id");
        assert_eq!(child["generation"], 1);
        assert!(child.get("investigationRef").is_none());
        assert_eq!(view["requests"][4]["conversationId"], Value::Null);
        assert!(!view.to_string().contains("SECRET"));
        assert!(view.get("inputs").is_none());
        assert!(view.get("partials").is_none());
        for request in view["requests"].as_array().unwrap() {
            assert_eq!(
                request
                    .as_object()
                    .unwrap()
                    .keys()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                [
                    "conversationId",
                    "origin",
                    "purpose",
                    "requestRef",
                    "status"
                ]
            );
        }
        let scoped = snapshot.view(Some("root-id"));
        assert_eq!(scoped["conversations"].as_array().unwrap().len(), 1);
        assert_eq!(scoped["requests"].as_array().unwrap().len(), 3);
        for alias in [ROOT, CHILD, "scan", "absent"] {
            assert_eq!(
                snapshot.error(Some(alias)),
                ("conversation-not-found".into(), 404)
            );
        }
        assert_eq!(
            snapshot.error(Some("")),
            ("invalid-activity-scope".into(), 400)
        );
    }

    #[test]
    fn request_status_priority_current_attempt_and_mixed_keys() {
        let mut snapshot = Snapshot::new("generation");
        snapshot.request("a", "r1", None, None, "answer");
        assert_eq!(snapshot.view(None)["requests"][0]["status"], "pending");
        snapshot.attempt("a", 1, "pending");
        assert_eq!(snapshot.view(None)["requests"][0]["status"], "unknown");
        snapshot.runtime.active_requests.insert("a".into());
        assert_eq!(snapshot.view(None)["requests"][0]["status"], "running");
        snapshot.records.get_mut("attempt:a:1").unwrap()["status"] = json!("failed");
        assert_eq!(snapshot.view(None)["requests"][0]["status"], "failed");
        snapshot.attempt("a", 2, "pending");
        snapshot.runtime.active_requests.clear();
        assert_eq!(snapshot.view(None)["requests"][0]["status"], "unknown");
        snapshot.put(
            "attempt:a",
            json!({"number":2,"status":"pending","text":"legacy"}),
        );
        snapshot.input("r1", "cancelled", None);
        assert_eq!(snapshot.view(None)["requests"][0]["status"], "cancelled");
        snapshot.records.get_mut("attempt:a:1").unwrap()["status"] = json!("succeeded");
        assert_eq!(snapshot.view(None)["requests"][0]["status"], "completed");
        snapshot.records.get_mut("attempt:a:1").unwrap()["status"] = json!("failed");
        snapshot.records.get_mut("request:a").unwrap()["result"] = json!({"valueRef":"unread"});
        assert_eq!(snapshot.view(None)["requests"][0]["status"], "completed");
        snapshot
            .records
            .get_mut("request:a")
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove("result");
        snapshot.input("r1", "blocked", None);
        assert_eq!(snapshot.view(None)["requests"][0]["status"], "unknown");
        snapshot.put(
            "stop",
            json!({"requestId":"r1","status":"cancelled","requestedAt":AT}),
        );
        assert_eq!(snapshot.view(None)["requests"][0]["status"], "cancelled");
        snapshot.records.get_mut("stop").unwrap()["requestId"] = json!("other");
        snapshot.input("r1", "accepted", None);
        snapshot.runtime.active_requests.insert("a".into());
        snapshot.runtime.partials = vec![
            json!({"requestRef":"a","attempt":2,"conversationId":null,"turnId":null,"blocks":[]}),
        ];
        let direct = snapshot.view(None);
        assert_eq!(direct["conversations"], json!([]));
        assert_eq!(direct["partials"][0]["conversationId"], Value::Null);
        assert_eq!(direct["partials"][0]["turnId"], Value::Null);
    }

    #[test]
    fn owner_failure_is_not_cancellation_and_finished_owners_drop_previews() {
        for conversation in [false, true] {
            for owner_status in ["accepted", "completed", "failed", "cancelled", "discarded"] {
                let mut snapshot = Snapshot::new(if conversation {
                    "workflow"
                } else {
                    "generation"
                });
                let turn = conversation.then_some("root-turn");
                let key = conversation.then_some(ROOT);
                if conversation {
                    snapshot.turn(
                        "root-turn",
                        "r1",
                        if owner_status == "accepted" {
                            "running"
                        } else {
                            owner_status
                        },
                    );
                    snapshot.root(ROOT, "root-id", "root-turn");
                } else {
                    snapshot.input("r1", owner_status, None);
                }
                snapshot.request("a", "r1", turn, key, "answer");
                snapshot.attempt("a", 1, "failed");
                snapshot.records.get_mut("attempt:a:1").unwrap()["error"] =
                    json!({"code":"transport"});
                let cancelled = matches!(owner_status, "cancelled" | "discarded");
                assert_eq!(
                    snapshot.view(None)["requests"][0]["status"],
                    if cancelled { "cancelled" } else { "failed" },
                    "conversation={conversation}, owner={owner_status}"
                );
                snapshot.attempt("a", 2, "pending");
                assert_eq!(
                    snapshot.view(None)["requests"][0]["status"],
                    if cancelled { "cancelled" } else { "unknown" }
                );
                snapshot.runtime.active_requests.insert("a".into());
                snapshot.runtime.partials = vec![
                    json!({"requestRef":"a","attempt":2,"conversationId":conversation.then_some("root-id"),"turnId":turn,"blocks":[{"kind":"text","text":"partial"}]}),
                ];
                let view = snapshot.view(None);
                assert_eq!(
                    view["requests"][0]["status"],
                    if cancelled {
                        "cancelled"
                    } else if owner_status == "accepted" {
                        "running"
                    } else {
                        "unknown"
                    }
                );
                // 保留资格归持有进程;纯投影只核原 attempt 身份与未失效 owner
                // 的已提交身份,不以 owner 生命周期为必要条件。
                assert!(
                    view.get("partials").is_some(),
                    "conversation={conversation}, owner={owner_status}"
                );
                snapshot.put(
                    "stop",
                    json!({"requestId":"r1","status":"cancelled","requestedAt":AT}),
                );
                assert_eq!(snapshot.view(None)["requests"][0]["status"], "cancelled");
                assert!(snapshot.view(None).get("partials").is_some());
                snapshot.records.get_mut("attempt:a:2").unwrap()["status"] = json!("succeeded");
                snapshot.put(
                    "stop",
                    json!({"requestId":"r1","status":"cancelled","requestedAt":AT}),
                );
                assert_eq!(snapshot.view(None)["requests"][0]["status"], "completed");
                // 已收尾 attempt 的保留草稿仍沿原身份投影,移除由持有进程决定。
                assert!(snapshot.view(None).get("partials").is_some());
            }
        }
    }

    #[test]
    fn actual_local_model_then_tool_then_waiting_and_terminal_idle() {
        let mut snapshot = Snapshot::new("workflow");
        snapshot.turn("root-turn", "r1", "running");
        snapshot.root(ROOT, "root-id", "root-turn");
        snapshot.runtime.active_turns.insert("root-turn".into());
        snapshot.request("a", "r1", Some("root-turn"), Some(ROOT), "answer");
        snapshot.attempt("a", 1, "pending");
        snapshot.put("attempt:a", json!({"number":1,"status":"pending"}));
        snapshot.call("tool", "fetch", Value::Null);
        assert_eq!(
            snapshot.view(None)["conversations"][0]["activity"],
            "waiting"
        );
        snapshot.runtime.active_tool_calls.insert("tool".into());
        snapshot.records.get_mut("call:tool").unwrap()["dispatchStarted"] = json!(false);
        assert_eq!(
            snapshot.view(None)["conversations"][0]["activity"],
            "waiting"
        );
        snapshot.records.get_mut("call:tool").unwrap()["dispatchStarted"] = json!(true);
        assert_eq!(snapshot.view(None)["conversations"][0]["activity"], "tool");
        snapshot.runtime.active_requests.insert("a".into());
        let model = snapshot.view(None);
        assert_eq!(model["conversations"][0]["activity"], "model");
        assert_eq!(
            model["conversations"][0]["modelCalls"], 1,
            "legacy and suffix share one identity"
        );
        snapshot.runtime.active_requests.clear();
        for (name, prepared) in [
            ("conversation_observe", json!({"wait":true})),
            ("conversation_message", json!({"mode":"ask"})),
        ] {
            snapshot.records.get_mut("call:tool").unwrap()["name"] = json!(name);
            snapshot.records.get_mut("call:tool").unwrap()["prepared"] = prepared;
            assert_eq!(
                snapshot.view(None)["conversations"][0]["activity"],
                "waiting"
            );
        }
        snapshot.runtime.active_requests.insert("a".into());
        snapshot.records.get_mut("request:a").unwrap()["purpose"] = json!("ask");
        assert_eq!(snapshot.view(None)["conversations"][0]["activity"], "model");
        for status in ["cancelled", "failed", "completed"] {
            snapshot.records.get_mut("turn:root-turn").unwrap()["status"] = json!(status);
            let row = snapshot.view(None)["conversations"][0].clone();
            assert_eq!(row["status"], status);
            assert_eq!(row["activity"], "idle");
        }
    }

    fn assert_message_activity(mode: &str, expected_active: &str) {
        let mut snapshot = Snapshot::new("workflow");
        snapshot.turn("root-turn", "r1", "running");
        snapshot.root(ROOT, "root-id", "root-turn");
        snapshot.runtime.active_turns.insert("root-turn".into());
        snapshot.call("message", "conversation_message", json!({"mode":mode}));
        snapshot.records.get_mut("call:message").unwrap()["dispatchStarted"] = json!(true);
        assert_eq!(
            snapshot.view(None)["conversations"][0]["activity"],
            "waiting"
        );
        snapshot.runtime.active_tool_calls.insert("message".into());
        assert_eq!(
            snapshot.view(None)["conversations"][0]["activity"],
            expected_active
        );
        snapshot.request("a", "r1", Some("root-turn"), Some(ROOT), "ask");
        snapshot.attempt("a", 1, "pending");
        snapshot.runtime.active_requests.insert("a".into());
        assert_eq!(snapshot.view(None)["conversations"][0]["activity"], "model");
        snapshot.runtime.active_requests.clear();
        snapshot.runtime.active_tool_calls.clear();
        assert_eq!(
            snapshot.view(None)["conversations"][0]["activity"],
            "waiting"
        );
    }

    #[test]
    fn message_send_is_tool_only_while_actually_active() {
        assert_message_activity("send", "tool");
    }

    #[test]
    fn message_ask_is_waiting_unless_model_is_actually_active() {
        assert_message_activity("ask", "waiting");
    }

    #[test]
    fn loop_selects_active_or_latest_round_by_saved_instants_and_order() {
        let mut snapshot = Snapshot::new("loop");
        let first = "conversation:investigation:r1:scan";
        let second = "conversation:investigation:r2:scan";
        for (input, key, turn, id, at) in [
            ("r1", first, "t1", "c1", "2026-01-01T11:00:00Z"),
            ("r2", second, "t2", "c2", "2026-01-01T10:00:00Z"),
        ] {
            snapshot.input(input, "completed", None);
            snapshot.records.get_mut(&format!("input:{input}")).unwrap()["scheduledAt"] = json!(at);
            snapshot.turn(turn, input, "completed");
            snapshot.root(key, id, turn);
            snapshot.request(input, input, Some(turn), Some(key), "answer");
            snapshot.attempt(input, 1, "succeeded");
            snapshot.request(&format!("direct-{input}"), input, None, None, "answer");
        }
        snapshot.put("loop", json!({"active":null,"rounds":2}));
        assert_eq!(
            snapshot.view(None)["conversations"][0]["conversationId"],
            "c1"
        );
        assert_eq!(snapshot.view(None)["requests"].as_array().unwrap().len(), 2);
        snapshot.records.get_mut("loop").unwrap()["active"] = json!("r2");
        assert_eq!(
            snapshot.view(None)["conversations"][0]["conversationId"],
            "c2"
        );
        assert_eq!(snapshot.error(Some("c1")).0, "conversation-not-found");
        snapshot.records.get_mut("loop").unwrap()["active"] = Value::Null;
        snapshot.records.get_mut("input:r2").unwrap()["scheduledAt"] =
            json!("2026-01-01T11:00:00+00:00");
        assert_eq!(
            snapshot.view(None)["conversations"][0]["conversationId"],
            "c2",
            "equal instants use physical admission order"
        );
        for input in ["r1", "r2"] {
            snapshot
                .records
                .get_mut(&format!("input:{input}"))
                .unwrap()
                .as_object_mut()
                .unwrap()
                .remove("scheduledAt");
        }
        assert_eq!(
            snapshot.view(None)["conversations"][0]["conversationId"],
            "c2"
        );
    }

    #[test]
    fn recovery_identity_corruption_and_previews_bind_to_current_real_request() {
        let mut snapshot = Snapshot::new("workflow");
        snapshot.turn("root-turn", "r1", "failed");
        snapshot.root(ROOT, "root-id", "root-turn");
        snapshot.child();
        snapshot.request("old", "r1", Some("root-turn"), Some(ROOT), "answer");
        snapshot.attempt("old", 1, "failed");
        snapshot.turn("new-turn", "r1", "running");
        snapshot.root(ROOT, "new-id", "new-turn");
        snapshot.request("new", "r1", Some("new-turn"), Some(ROOT), "answer");
        snapshot.attempt("new", 1, "failed");
        snapshot.attempt("new", 2, "pending");
        snapshot.runtime.active_requests.insert("new".into());
        snapshot.runtime.active_turns.insert("new-turn".into());
        snapshot.runtime.partials = vec![
            json!({"requestRef":"new","attempt":1,"conversationId":"new-id","turnId":"new-turn","blocks":[]}),
            json!({"requestRef":"new","attempt":2,"conversationId":"root-id","turnId":"new-turn","blocks":[]}),
            json!({"requestRef":"old","attempt":1,"conversationId":"root-id","turnId":"root-turn","blocks":[]}),
            json!({"requestRef":"new","attempt":2,"conversationId":"new-id","turnId":"new-turn","blocks":[{"kind":"text","text":"preview"}],"owner":"ignored"}),
        ];
        let view = snapshot.view(None);
        assert_eq!(view["requests"][0]["conversationId"], "root-id");
        assert_eq!(view["requests"][1]["conversationId"], "new-id");
        let rows = view["conversations"].as_array().unwrap();
        assert_eq!(rows.len(), 2, "no fabricated old root conversation row");
        assert!(
            rows.iter().any(|row| row["conversationId"] == "child-id"
                && row["parentConversationId"] == "root-id")
        );
        assert_eq!(snapshot.error(Some("root-id")).0, "conversation-not-found");
        assert_eq!(
            snapshot.view(Some("new-id"))["requests"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        // 身份绑定保留旧生命周期恢复出的真实身份;换身份与旧 attempt 序号
        // 的候选被滤除,携带的额外字段(owner)不得泄露。
        let partials = view["partials"].as_array().unwrap();
        assert_eq!(partials.len(), 2);
        assert_eq!(
            partials[0],
            json!({"requestRef":"old","attempt":1,"conversationId":"root-id",
                   "turnId":"root-turn","blocks":[]})
        );
        assert!(partials[1].get("owner").is_none());
        assert_eq!(partials[1]["requestRef"], "new");
        assert_eq!(
            partials[1]["blocks"],
            json!([{"kind":"text","text":"preview"}])
        );
        for (key, field, invalid) in [
            ("request:new", "summaryFor", json!("missing")),
            ("request:new", "summaryFor", json!("new")),
            (
                "request:new",
                "owner",
                json!({"submissionId":"r1","turnId":"new-turn","conversationKey":"conversation:missing"}),
            ),
            ("attempt:new:2", "number", json!(3)),
            (
                CHILD,
                "parent",
                json!({"conversationKey":ROOT,"conversationId":"wrong-id","turnId":"root-turn"}),
            ),
        ] {
            let original = snapshot.records[key].clone();
            snapshot.records.get_mut(key).unwrap()[field] = invalid;
            assert_eq!(snapshot.error(None).0, "corrupt-session");
            snapshot.records.insert(key.into(), original);
        }
        snapshot.runtime.active_requests.clear();
        // dispatch 活性不再是 partials 的必要条件:身份绑定照常投影。
        assert_eq!(snapshot.view(None)["partials"].as_array().unwrap().len(), 2);
        snapshot.records.get_mut("request:new").unwrap()["summaryFor"] = json!("old");
        assert_eq!(
            snapshot.error(None).0,
            "corrupt-session",
            "summary must preserve complete original owner"
        );
        snapshot
            .records
            .get_mut("request:new")
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove("summaryFor");
        snapshot.records.get_mut("request:old").unwrap()["owner"]["turnId"] = json!("absent");
        assert_eq!(snapshot.error(None).0, "corrupt-session");
        snapshot.records.get_mut("request:old").unwrap()["owner"]["turnId"] = json!("root-turn");
        snapshot.records.remove("message:root-id:1");
        assert_eq!(
            snapshot.view(None)["requests"][0]["conversationId"],
            "root-id",
            "frozen child parent is also an identity witness"
        );
        snapshot.records.remove(CHILD);
        assert_eq!(
            snapshot.error(None).0,
            "corrupt-session",
            "missing historical witnesses cannot alias latest root"
        );
    }
}
