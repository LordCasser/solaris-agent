//! 空闲边界手动压缩(`Session::compact`):准入、独立摘要采样、单批采用与五断点恢复。

use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures_util::FutureExt;
use serde_json::{Value, json};

use super::history::{HistorySnapshot, MessageQuery};
use super::read::open_work_of;
use super::state::{COMPACTION_OP_PREFIX, SessionState, change};
use super::submission::Submission;
use super::{Session, SessionKind, Target};
use crate::core::context::compaction::{
    FIXED_END, RangeInput, SUMMARY_MATERIAL_VERSION, Verdict, adopted_manual, check_summary,
    checked_compactions, closed_range, compaction_key, fits, manual_shortens, new_compaction,
    project_messages, summary_input_for_range, summary_references,
};
use crate::core::conversation::RECORD_KEY;
use crate::core::execution::{
    SUMMARY_ATTEMPTS, channel_sampling, frozen_input_budget, next_attempt_number_in,
    save_projected_estimate, saved_candidate_in,
};
use crate::core::model::selection::{self, skill_sources};
use crate::core::model::skill_text::{
    authorize_request_read, authorize_skill_read, estimate_outbound, outbound,
};
use crate::core::model::{
    Attribution, Purpose, Sampling, build_request, failed_attempt, pending_attempt, run_attempt,
    started_at, stopped_unknown_attempt, succeeded_attempt,
};
use crate::core::surface::manual_owner;
use crate::definitions::provider::model_binding_hash;
use crate::definitions::{branch_explicit_id, project_values};
use crate::errors::{Error, Result};
use crate::records::attempt::select_attempts;
use crate::records::closure::closed_step_ends;
use crate::records::timeline;
use crate::util::{deadline_after, expired, now};

const VALID_STATUSES: [&str; 6] = [
    "pending",
    "blocked",
    "noop",
    "adopted",
    "failed",
    "cancelled",
];

struct ManualHistory {
    snapshot: HistorySnapshot,
    conversation_id: String,
    original: Vec<Value>,
    projected_messages: Vec<Value>,
    previous_compaction: Option<Value>,
    span: Option<Value>,
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

pub(crate) fn get_manual(records: &BTreeMap<String, Value>, id: &str) -> Result<Option<Value>> {
    let Some(value) = records.get(&format!("{COMPACTION_OP_PREFIX}{id}")) else {
        return Ok(None);
    };
    let Some(obj) = value.as_object() else {
        return Err(corrupt());
    };
    let expected = obj.get("expectedHead").and_then(Value::as_object);
    let branch = obj.get("branch").and_then(Value::as_object);
    let status = obj.get("status").and_then(Value::as_str);
    let valid = obj.get("operationId").and_then(Value::as_str) == Some(id)
        && expected.is_some()
        && branch.is_some()
        && expected
            .and_then(|h| h.get("head"))
            .and_then(Value::as_str)
            .is_some()
        && expected
            .and_then(|h| h.get("branchId"))
            .and_then(Value::as_str)
            .is_some()
        && expected.and_then(|h| h.get("head")) == branch.and_then(|b| b.get("head"))
        && expected.and_then(|h| h.get("branchId")) == branch.and_then(|b| b.get("branchId"))
        && obj.get("untilCommit").and_then(Value::as_u64).is_some()
        && obj.get("commitSeq").and_then(Value::as_u64).is_some()
        && obj.get("model").is_some_and(Value::is_string)
        && obj.get("sources").is_some_and(Value::is_array)
        && status.is_some_and(|s| VALID_STATUSES.contains(&s));
    if !valid {
        return Err(corrupt());
    }
    Ok(Some(value.clone()))
}

pub(crate) fn open_manual(state: &SessionState) -> Result<Option<Value>> {
    let records = state.journal.records();
    for key in state.journal.order() {
        let Some(id) = key.strip_prefix(COMPACTION_OP_PREFIX) else {
            continue;
        };
        let Some(op) = get_manual(records, id)? else {
            continue;
        };
        if matches!(op["status"].as_str(), Some("pending" | "blocked")) {
            return Ok(Some(op));
        }
    }
    Ok(None)
}

pub(crate) fn require_no_manual(state: &SessionState) -> Result<()> {
    if open_manual(state)?.is_some() {
        return Err(Error::new("compaction-busy", 409));
    }
    Ok(())
}

fn manual_selection(state: &SessionState) -> Result<Value> {
    let (_, defaults) = super::configuration::surface(state)?;
    project_values(&defaults, &state.explicit_layer()?)
}

fn receipt(op: &Value, created: bool) -> Value {
    let mut out = json!({
        "operationId": op["operationId"],
        "branch": {
            "branchId": op["branch"]["branchId"],
            "head": op["branch"]["head"],
        },
        "status": op["status"],
        "created": created,
        "commitSeq": op["commitSeq"],
    });
    for field in ["reason", "compactionRef", "coveredRange"] {
        if let Some(value) = op.get(field).filter(|v| !v.is_null()) {
            out[field] = value.clone();
        }
    }
    out
}

fn op_change_for(seq: u64, mut op: Value) -> Value {
    op["commitSeq"] = json!(seq);
    let id = op["operationId"].as_str().unwrap_or_default().to_owned();
    change(format!("{COMPACTION_OP_PREFIX}{id}"), op)
}

fn commit_manual(state: &mut SessionState, mut op: Value, mut extra: Vec<Value>) -> Result<Value> {
    let next_seq = state.journal.seq() + 1;
    op["commitSeq"] = json!(next_seq);
    let id = op["operationId"].as_str().ok_or_else(corrupt)?.to_owned();
    extra.push(change(format!("{COMPACTION_OP_PREFIX}{id}"), op.clone()));
    state.append_manual_batch(&extra)?;
    Ok(op)
}

fn check_owner_locked(session: &Session, state: &SessionState, owner: &Value) -> Result<()> {
    if session.closing() || state.journal.closed() {
        return Err(Error::new("session-closed", 503));
    }
    let namespace = owner["namespace"].as_str();
    let id = owner["id"].as_str();
    let (Some(namespace), Some(id)) = (namespace, id) else {
        return Err(corrupt());
    };
    if session.principal()["namespace"].as_str() != Some(namespace)
        || session.principal()["id"].as_str() != Some(id)
    {
        return Err(Error::new("forbidden", 403));
    }
    Ok(())
}

fn replay_manual(
    session: &Session,
    owner: &Value,
    operation_id: &str,
    branch_id: &str,
    head: &str,
    op: &Value,
) -> Result<Value> {
    if op["branch"]["branchId"].as_str() != Some(branch_id)
        || op["branch"]["head"].as_str() != Some(head)
    {
        return Err(Error::new("compaction-id-conflict", 409));
    }
    session.authorize_metadata_read(owner)?;
    let latest = {
        let state = session.lock();
        get_manual(state.journal.records(), operation_id)?.ok_or_else(corrupt)?
    };
    Ok(receipt(&latest, false))
}

fn manual_history(state: &SessionState, op: &Value) -> Result<ManualHistory> {
    let branch_id = op["branch"]["branchId"]
        .as_str()
        .ok_or_else(corrupt)?
        .to_owned();
    let head = op["branch"]["head"]
        .as_str()
        .ok_or_else(corrupt)?
        .to_owned();
    let until_commit = op["untilCommit"].as_u64().ok_or_else(corrupt)?;
    let context_tokens = op["contextTokens"].as_u64().ok_or_else(corrupt)?;
    let max_output_tokens = op["maxOutputTokens"].as_u64().ok_or_else(corrupt)?;
    let snapshot = HistorySnapshot::capture(
        state,
        &MessageQuery {
            branch_id: Some(branch_id),
            head: Some(head),
            until_commit: Some(until_commit),
            ..Default::default()
        },
    )?;
    let original = snapshot.messages(Target::Main)?;
    let conversation_id = snapshot
        .records
        .get(RECORD_KEY)
        .and_then(|conv| conv["conversationId"].as_str())
        .ok_or_else(corrupt)?
        .to_owned();
    let (projected_messages, previous_compaction) =
        project_messages(&snapshot.records, &original, &conversation_id)?;
    let closed_ends = closed_step_ends(&snapshot.records, &snapshot.order, RECORD_KEY, &original)?;
    let keep_recent = (context_tokens.saturating_sub(max_output_tokens) / 4).max(1);
    let span = closed_range(
        &conversation_id,
        RangeInput {
            messages: &original,
            closed_ends: &closed_ends,
            keep_recent,
            fixed_end: FIXED_END,
            previous: previous_compaction.as_ref(),
        },
    )?;
    Ok(ManualHistory {
        snapshot,
        conversation_id,
        original,
        projected_messages,
        previous_compaction,
        span,
    })
}

fn attach_driver(state: &mut SessionState, operation_id: &str) -> Arc<Submission> {
    let driver = Arc::new(Submission::new(operation_id.to_owned()));
    driver.attach();
    state.manual_driver = Some(Arc::clone(&driver));
    driver
}

fn pending_attempt_changes(
    records: &BTreeMap<String, Value>,
    order: &[String],
    summary_ref: &str,
) -> Result<Vec<Value>> {
    select_attempts(records, order)?
        .into_iter()
        .filter(|attempt| {
            attempt.request_reference == summary_ref && attempt.value["status"] == "pending"
        })
        .map(|attempt| {
            Ok(change(
                attempt.id.to_owned(),
                stopped_unknown_attempt(attempt.value),
            ))
        })
        .collect()
}

pub(crate) async fn admit_manual(
    session: &Arc<Session>,
    operation_id: &str,
    expected_head: &Value,
) -> Result<Value> {
    loop {
        let (owner, replay_hit, branch_id, head, selection) = {
            let state = session.lock();
            if session.closing() || state.journal.closed() {
                return Err(Error::new("session-closed", 503));
            }
            let initial = state.journal.records().get("session");
            if state.kind != SessionKind::Interactive
                || !session.channel().is_interactive()
                || initial.and_then(|v| v["kind"].as_str()) != Some("interactive")
            {
                return Err(Error::new("unsupported-capability", 400));
            }
            super::branch::validate_operation_id(operation_id)?;
            let (branch_id, head) = super::rebind::expected_head_of(expected_head)?;
            let owner = initial.ok_or_else(corrupt)?["owner"].clone();
            let existing = get_manual(state.journal.records(), operation_id)?;
            let selection = manual_selection(&state)?;
            (owner, existing, branch_id, head, selection)
        };
        if let Some(op) = replay_hit {
            return replay_manual(session, &owner, operation_id, &branch_id, &head, &op);
        }
        session.check_metadata_reader(&owner)?;
        session.check("configure")?;
        let selection_record = if selection.as_object().is_some_and(serde_json::Map::is_empty) {
            json!({})
        } else {
            json!({"selection": selection.clone()})
        };
        let base_sampling = channel_sampling(session)?;
        let selected =
            selection::apply(session, &selection_record, Some("main"), base_sampling, &[])?;
        let sampling = selected.sampling();
        let timeout_ms = selection
            .get("limits")
            .and_then(Value::as_object)
            .and_then(|limits| limits.get("timeoutMs"))
            .and_then(Value::as_u64)
            .or_else(|| session.channel().timeout_ms());
        let deadline_at = timeout_ms.map(deadline_after);
        session.check_model_execute(sampling.model)?;

        let committed = {
            let mut state = session.lock();
            if let Some(raced) = get_manual(state.journal.records(), operation_id)? {
                drop(state);
                return replay_manual(session, &owner, operation_id, &branch_id, &head, &raced);
            }
            check_owner_locked(session, &state, &owner)?;
            let index = timeline::checked_timeline(state.journal.records())?;
            let Some(current) = index.current.as_ref() else {
                return Err(Error::new("stale-branch", 409));
            };
            if current.branch_id != branch_id || current.head != head {
                return Err(Error::new("stale-branch", 409));
            }
            if state.bound_hash.is_some()
                && state.bound_hash.as_deref() != Some(session.available_hash().as_str())
            {
                return Err(Error::new("implementation-incompatible", 409));
            }
            if open_work_of(&state, session.closing()).has_open_work()
                || !state.active_tool_calls.is_empty()
            {
                return Err(Error::new("compaction-busy", 409));
            }
            if manual_selection(&state)? != selection {
                continue;
            }
            let entry_max_output = sampling.entry["maxOutputTokens"]
                .as_u64()
                .ok_or_else(corrupt)?;
            let max_output_tokens = sampling
                .max_output_tokens
                .unwrap_or(entry_max_output)
                .min(entry_max_output);
            let context_tokens = sampling.entry["contextTokens"]
                .as_u64()
                .ok_or_else(corrupt)?;
            let sources = skill_sources(&selection_record)?.unwrap_or_default();
            let branch_val = json!({"branchId": branch_id, "head": head});
            let mut op = json!({
                "operationId": operation_id,
                "branch": branch_val,
                "expectedHead": branch_val,
                "untilCommit": state.journal.seq(),
                "commitSeq": state.journal.seq() + 1,
                "status": "pending",
                "model": sampling.model,
                "modelBindingHash": model_binding_hash(
                    sampling.model,
                    sampling.provider,
                    sampling.entry,
                ),
                "boundHash": state.bound_hash,
                "maxOutputTokens": max_output_tokens,
                "contextTokens": context_tokens,
                "sources": sources,
            });
            if let Some(deadline_at) = &deadline_at {
                op["deadlineAt"] = json!(deadline_at);
            }
            if let Some(timeout_ms) = timeout_ms {
                op["timeoutMs"] = json!(timeout_ms);
            }
            if manual_history(&state, &op)?.span.is_none() {
                op["status"] = json!("noop");
                op["reason"] = json!("nothing-to-compact");
            }
            let op = commit_manual(&mut state, op, Vec::new())?;
            let driver = if op["status"] == "pending" {
                Some(attach_driver(&mut state, operation_id))
            } else {
                None
            };
            (op, driver)
        };
        let (op, driver) = committed;
        session.notify_waiters();
        if let Some(driver) = driver {
            run_manual_driver(session, &driver, &op).await?;
        }
        let latest = {
            let state = session.lock();
            get_manual(state.journal.records(), operation_id)?.ok_or_else(corrupt)?
        };
        return Ok(receipt(&latest, true));
    }
}

pub(crate) async fn cancel_manual(
    session: &Arc<Session>,
    op: &Value,
    branch_id: Option<&str>,
) -> Result<Value> {
    let requested_at = now();
    let operation_id = op["operationId"].as_str().ok_or_else(corrupt)?.to_owned();
    let driver = {
        let mut state = session.lock();
        super::stop::require_cancel_branch(&state, branch_id)?;
        let current = get_manual(state.journal.records(), &operation_id)?.ok_or_else(corrupt)?;
        if matches!(current["status"].as_str(), Some("pending" | "blocked")) {
            let stop = json!({
                "status": "cancelled",
                "operationId": operation_id,
                "requestedAt": requested_at,
            });
            let source = format!("manual:{operation_id}");
            let compactions = checked_compactions(state.journal.records())?;
            let mut extra = vec![change("stop".to_owned(), stop)];
            if let Some(span) = compactions.get(&source)
                && let Some(summary_ref) = span["summary"].as_str()
            {
                extra.extend(pending_attempt_changes(
                    state.journal.records(),
                    state.journal.order(),
                    summary_ref,
                )?);
            }
            let mut cancelled = current;
            cancelled["status"] = json!("cancelled");
            cancelled["reason"] = json!("cancelled");
            commit_manual(&mut state, cancelled, extra)?;
            let driver = state.manual_driver.clone();
            if let Some(driver) = &driver {
                driver.cancel();
            }
            driver
        } else {
            None
        }
    };
    session.notify_waiters();
    if let Some(driver) = driver {
        driver.join().await;
    }
    Ok(json!({
        "sessionId": session.session_id(),
        "status": "stopped",
        "cancelRequested": true,
    }))
}

pub(crate) fn recover_manual(session: &Arc<Session>) -> Result<Option<bool>> {
    let (op, bound_hash, stopped) = {
        let state = session.lock();
        let Some(op) = open_manual(&state)? else {
            return Ok(None);
        };
        if session.closing()
            || state
                .manual_driver
                .as_ref()
                .is_some_and(|driver| driver.is_driving())
        {
            return Ok(Some(false));
        }
        let stop = state.journal.records().get("stop");
        let stopped = stop.is_some_and(|s| s["operationId"] == op["operationId"]);
        (op, state.bound_hash.clone(), stopped)
    };
    if !stopped
        && !expired(op["deadlineAt"].as_str())
        && (session.implementation_drifted() || bound_hash.as_deref() != op["boundHash"].as_str())
    {
        return Err(Error::new("implementation-incompatible", 409));
    }
    let driver = {
        let mut state = session.lock();
        if session.closing()
            || state
                .manual_driver
                .as_ref()
                .is_some_and(|driver| driver.is_driving())
        {
            return Ok(Some(false));
        }
        let Some(current) = open_manual(&state)? else {
            return Ok(Some(false));
        };
        if current["operationId"] != op["operationId"] {
            return Ok(Some(false));
        }
        let op_id = op["operationId"].as_str().ok_or_else(corrupt)?;
        attach_driver(&mut state, op_id)
    };
    let session_clone = Arc::clone(session);
    tokio::spawn(async move {
        let _ = run_manual_driver(&session_clone, &driver, &op).await;
    });
    Ok(Some(true))
}

async fn run_manual_driver(
    session: &Arc<Session>,
    driver: &Arc<Submission>,
    op: &Value,
) -> Result<()> {
    let outcome = AssertUnwindSafe(resume_manual(session, driver, op))
        .catch_unwind()
        .await;
    let settled_result = match outcome {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => settle_manual_error(session, driver, op, Some(error)),
        Err(_) => settle_manual_error(session, driver, op, None),
    };
    {
        let mut state = session.lock();
        if state
            .manual_driver
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, driver))
        {
            state.manual_driver = None;
        }
    }
    driver.settle();
    session.notify_waiters();
    settled_result
}

fn is_settled(session: &Session, driver: &Submission, operation_id: &str) -> Result<bool> {
    if session.closing() || driver.is_cancelled() {
        return Ok(true);
    }
    let state = session.lock();
    let Some(current) = get_manual(state.journal.records(), operation_id)? else {
        return Err(corrupt());
    };
    Ok(!matches!(
        current["status"].as_str(),
        Some("pending" | "blocked")
    ))
}

fn settle_manual_error(
    session: &Session,
    driver: &Submission,
    op: &Value,
    raised: Option<Error>,
) -> Result<()> {
    let operation_id = op["operationId"].as_str().ok_or_else(corrupt)?;
    if is_settled(session, driver, operation_id)? {
        return Ok(());
    }
    let deadline_reached = expired(op["deadlineAt"].as_str());
    if is_settled(session, driver, operation_id)? {
        return Ok(());
    }
    if let Some(error) = &raised
        && !deadline_reached
        && matches!(error.code.as_str(), "storage-failed" | "corrupt-session")
    {
        return Err(error.clone());
    }
    let reason = if deadline_reached {
        "deadline".to_owned()
    } else if let Some(error) = raised {
        error.code
    } else {
        "internal-error".to_owned()
    };
    let status = if matches!(
        reason.as_str(),
        "authorization-unavailable" | "implementation-incompatible"
    ) {
        "blocked"
    } else {
        "failed"
    };
    let mut state = session.lock();
    if session.closing() || driver.is_cancelled() {
        return Ok(());
    }
    let current = get_manual(state.journal.records(), operation_id)?.ok_or_else(corrupt)?;
    if !matches!(current["status"].as_str(), Some("pending" | "blocked")) {
        return Ok(());
    }
    if current["status"].as_str() != Some(status)
        || current["reason"].as_str() != Some(reason.as_str())
    {
        let mut updated = op.clone();
        updated["status"] = json!(status);
        updated["reason"] = json!(reason);
        commit_manual(&mut state, updated, Vec::new())?;
    }
    Ok(())
}

fn qualify_manual(session: &Session, op: &Value) -> Result<()> {
    if expired(op["deadlineAt"].as_str()) {
        return Err(Error::deadline());
    }
    let state = session.lock();
    let owner = state.journal.records().get("session").ok_or_else(corrupt)?["owner"].clone();
    check_owner_locked(session, &state, &owner)?;
    let available = session.available_hash();
    if (state.bound_hash.is_some() && state.bound_hash.as_deref() != Some(available.as_str()))
        || state.bound_hash.as_deref() != op["boundHash"].as_str()
    {
        return Err(Error::new("implementation-incompatible", 409));
    }
    let records = state.journal.records();
    let Some(current) = records.get(timeline::CURRENT_KEY).filter(|v| v.is_object()) else {
        return Err(Error::new("stale-branch", 409));
    };
    let op_branch = op["branch"]["branchId"].as_str().ok_or_else(corrupt)?;
    let op_head = op["branch"]["head"].as_str().ok_or_else(corrupt)?;
    if current["branchId"].as_str() != Some(op_branch) {
        return Err(Error::new("stale-branch", 409));
    }
    if current["head"].as_str() == Some(op_head) {
        return Ok(());
    }
    // Configuration PUT can advance the head while the operation holds its frozen model.
    let index = timeline::checked_timeline(records)?;
    let current_head = index
        .current
        .as_ref()
        .map(|c| c.head.as_str())
        .ok_or_else(|| Error::new("stale-branch", 409))?;
    let path = timeline::chain(&index, current_head)?;
    let Some(at) = path.iter().position(|id| id == op_head) else {
        return Err(Error::new("stale-branch", 409));
    };
    let updates: BTreeSet<u64> = state
        .journal
        .versions(&branch_explicit_id(op_branch), None)
        .into_iter()
        .map(|(seq, _)| seq)
        .collect();
    for node_id in &path[at + 1..] {
        let node = index.nodes.get(node_id).ok_or_else(corrupt)?;
        if !updates.contains(&node.seq) {
            return Err(Error::new("stale-branch", 409));
        }
    }
    Ok(())
}

fn recheck_covered(
    session: &Session,
    op: &Value,
    history: &ManualHistory,
    span_to: u64,
) -> Result<()> {
    qualify_manual(session, op)?;
    let covered: Vec<Value> = history
        .original
        .iter()
        .filter(|message| message["index"].as_u64().is_some_and(|i| i < span_to))
        .cloned()
        .collect();
    history
        .snapshot
        .authorize(session, Target::Main, &covered)?;
    let mut relayed = Vec::new();
    for message in &covered {
        if message["role"] == "user"
            && let Some(sources) = message.get("sources").and_then(Value::as_array)
        {
            for item in sources {
                if let Some(source) = item.as_str().filter(|s| !s.is_empty())
                    && !relayed.iter().any(|existing| existing == source)
                {
                    relayed.push(source.to_owned());
                }
            }
        }
    }
    if !relayed.is_empty() {
        authorize_skill_read(session, &relayed)?;
    }
    for message in &covered {
        if let Some(resp_ref) = message.get("responseRef").and_then(Value::as_str)
            && let Some(producing) = history.snapshot.records.get(&format!("request:{resp_ref}"))
        {
            authorize_request_read(session, producing)?;
        }
    }
    Ok(())
}

async fn resume_manual(session: &Arc<Session>, driver: &Submission, op: &Value) -> Result<()> {
    let operation_id = op["operationId"].as_str().ok_or_else(corrupt)?.to_owned();
    let source = format!("manual:{operation_id}");
    if is_settled(session, driver, &operation_id)? {
        return Ok(());
    }

    let settled_by_stop = {
        let mut state = session.lock();
        let prior = checked_compactions(state.journal.records())?
            .get(&source)
            .cloned();
        let abandoned = match &prior {
            Some(span) => pending_attempt_changes(
                state.journal.records(),
                state.journal.order(),
                span["summary"].as_str().ok_or_else(corrupt)?,
            )?,
            None => Vec::new(),
        };
        let stop_matches = state
            .journal
            .records()
            .get("stop")
            .is_some_and(|s| s["operationId"].as_str() == Some(operation_id.as_str()));
        if stop_matches {
            let mut cancelled = op.clone();
            cancelled["status"] = json!("cancelled");
            cancelled["reason"] = json!("cancelled");
            commit_manual(&mut state, cancelled, abandoned)?;
            true
        } else {
            if !abandoned.is_empty() {
                commit_manual(&mut state, op.clone(), abandoned)?;
            }
            false
        }
    };
    if settled_by_stop {
        return Ok(());
    }

    qualify_manual(session, op)?;

    let (prior, mut candidate, number) = {
        let state = session.lock();
        let records = state.journal.records();
        let order = state.journal.order();
        let prior = checked_compactions(records)?.get(&source).cloned();
        match &prior {
            None => (None, None, 1),
            Some(span) => {
                let summary_ref = span["summary"].as_str().ok_or_else(corrupt)?;
                let summary_req = records
                    .get(&format!("request:{summary_ref}"))
                    .filter(|v| v.is_object())
                    .cloned()
                    .ok_or_else(corrupt)?;
                let saved = saved_candidate_in(records, order, summary_ref, &summary_req)?;
                let next = next_attempt_number_in(records, summary_ref);
                (Some((span.clone(), summary_req)), saved, next)
            }
        }
    };

    if candidate.is_none() && number > SUMMARY_ATTEMPTS {
        return Err(Error::new("compaction-rejected", 400));
    }

    let model = op["model"].as_str().ok_or_else(corrupt)?;
    let bound = session
        .resolve_bound_model(model)
        .map_err(|_| Error::new("implementation-incompatible", 409))?;
    if model_binding_hash(model, &bound.provider, &bound.entry)
        != op["modelBindingHash"].as_str().unwrap_or_default()
    {
        return Err(Error::new("implementation-incompatible", 409));
    }
    session.check_model_execute(model)?;
    if is_settled(session, driver, &operation_id)? {
        return Ok(());
    }

    let history = {
        let state = session.lock();
        manual_history(&state, op)?
    };
    let span = history.span.clone().ok_or_else(corrupt)?;
    let span_from = span["from"].as_u64().ok_or_else(corrupt)?;
    let span_to = span["to"].as_u64().ok_or_else(corrupt)?;

    let mut frozen_op = op.clone();
    if let Some(obj) = frozen_op.as_object_mut() {
        obj.remove("reason");
    }
    let mut running_op = frozen_op.clone();
    running_op["status"] = json!("pending");

    let max_output_tokens = op["maxOutputTokens"].as_u64().ok_or_else(corrupt)?;
    let sampling = Sampling {
        model,
        max_output_tokens: Some(max_output_tokens),
        entry: &bound.entry,
        provider: &bound.provider,
    };

    let (fact, summary_ref, summary_request) = match prior {
        None => {
            let input = summary_input_for_range(
                &history.original,
                &history.conversation_id,
                &span,
                history
                    .previous_compaction
                    .as_ref()
                    .map(|_| history.projected_messages.as_slice()),
                Some(&history.snapshot.records),
            )?;
            let summary_messages = input["messages"].as_array().ok_or_else(corrupt)?;
            let (summary_ref, mut request) = build_request(
                sampling,
                summary_messages,
                &[],
                Attribution {
                    origin: "manual-compaction".to_owned(),
                    purpose: Purpose::Summary,
                    owner: json!({
                        "conversationKey": RECORD_KEY,
                        "operationId": operation_id,
                    }),
                },
            );
            request["summaryFor"] = json!(source);
            request["summaryMaterialVersion"] = json!(SUMMARY_MATERIAL_VERSION);
            request["historySource"] = json!({
                "branchId": op["branch"]["branchId"],
                "head": op["branch"]["head"],
                "untilCommit": op["untilCommit"],
                "conversationKey": RECORD_KEY,
                "conversationId": history.conversation_id,
                "range": {"from": span_from, "to": span_to},
            });
            if let Some(sources) = op.get("sources").and_then(Value::as_array)
                && !sources.is_empty()
            {
                request["sources"] = json!(sources);
            }
            let estimate = save_projected_estimate(session, &mut request)?;
            let budget = frozen_input_budget(&request, &bound.entry)
                .ok_or_else(|| Error::new("context-budget", 400))?;
            if !fits(estimate, budget) {
                return Err(Error::new("context-budget", 400));
            }
            let previous = history
                .previous_compaction
                .as_ref()
                .and_then(|record| record["source"].as_str());
            let fact = new_compaction(&source, &summary_ref, &span, previous, None);
            if is_settled(session, driver, &operation_id)? {
                return Ok(());
            }
            {
                let mut state = session.lock();
                if session.closing() || driver.is_cancelled() {
                    return Ok(());
                }
                let current =
                    get_manual(state.journal.records(), &operation_id)?.ok_or_else(corrupt)?;
                if !matches!(current["status"].as_str(), Some("pending" | "blocked")) {
                    return Ok(());
                }
                commit_manual(
                    &mut state,
                    running_op.clone(),
                    vec![
                        change(compaction_key(&source), fact.clone()),
                        change(format!("request:{summary_ref}"), request.clone()),
                    ],
                )?;
            }
            (fact, summary_ref, request)
        }
        Some((fact, frozen)) => {
            let summary_ref = fact["summary"].as_str().ok_or_else(corrupt)?.to_owned();
            {
                let state = session.lock();
                let owner_op = manual_owner(state.journal.records(), &summary_ref, &frozen)?;
                if owner_op != operation_id
                    || fact["to"].as_u64() != Some(span_to)
                    || fact["from"].as_u64() != Some(span_from)
                    || frozen.get("tools").is_some()
                {
                    return Err(corrupt());
                }
            }
            selection::resolve_frozen(session, &frozen, &bound.provider)?;
            (fact, summary_ref, frozen)
        }
    };

    if candidate.is_none() {
        candidate = sample_manual_summary(
            session,
            driver,
            op,
            &running_op,
            sampling,
            &history,
            span_to,
            &summary_ref,
            &summary_request,
            number,
        )
        .await?;
    }

    if is_settled(session, driver, &operation_id)? {
        return Ok(());
    }
    qualify_manual(session, op)?;
    session.check_model_execute(model)?;
    recheck_covered(session, op, &history, span_to)?;
    authorize_request_read(session, &summary_request)?;
    let references = summary_references(&history.original, &history.conversation_id, &span)?;
    let Verdict::Accepted(text) = check_summary(candidate.as_ref(), &references) else {
        return Err(Error::new("compaction-rejected", 400));
    };
    if !manual_shortens(&history.original, &history.projected_messages, &span, &text)? {
        return Err(Error::new("compaction-rejected", 400));
    }
    qualify_manual(session, op)?;
    if is_settled(session, driver, &operation_id)? {
        return Ok(());
    }
    {
        let mut state = session.lock();
        if session.closing() || driver.is_cancelled() {
            return Ok(());
        }
        let current = get_manual(state.journal.records(), &operation_id)?.ok_or_else(corrupt)?;
        if !matches!(current["status"].as_str(), Some("pending" | "blocked")) {
            return Ok(());
        }
        let mut adopted_op = frozen_op;
        adopted_op["status"] = json!("adopted");
        adopted_op["compactionRef"] = json!(source);
        adopted_op["coveredRange"] = json!({"from": span_from, "to": span_to});
        commit_manual(
            &mut state,
            adopted_op,
            vec![change(
                compaction_key(&source),
                adopted_manual(&fact, &operation_id)?,
            )],
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn sample_manual_summary(
    session: &Session,
    driver: &Submission,
    op: &Value,
    running_op: &Value,
    sampling: Sampling<'_>,
    history: &ManualHistory,
    span_to: u64,
    summary_ref: &str,
    request: &Value,
    first: u64,
) -> Result<Option<Value>> {
    let operation_id = op["operationId"].as_str().ok_or_else(corrupt)?;
    let deadline = op["deadlineAt"].as_str();
    for number in first..=SUMMARY_ATTEMPTS {
        if is_settled(session, driver, operation_id)? {
            return Ok(None);
        }
        qualify_manual(session, op)?;
        session.check_model_execute(sampling.model)?;
        let secret = session.resolve_secret_for(sampling.provider)?;
        if is_settled(session, driver, operation_id)? {
            return Ok(None);
        }
        if expired(deadline) {
            return Err(Error::deadline());
        }
        recheck_covered(session, op, history, span_to)?;
        authorize_request_read(session, request)?;
        if is_settled(session, driver, operation_id)? {
            return Ok(None);
        }
        if expired(deadline) {
            return Err(Error::deadline());
        }
        let estimate = estimate_outbound(session, request)?;
        let Some(budget) = frozen_input_budget(request, sampling.entry) else {
            return Ok(None);
        };
        if !fits(estimate, budget) {
            return Ok(None);
        }
        let mut pending = pending_attempt();
        pending["number"] = json!(number);
        let started = started_at(&pending);
        let outbound_payload = outbound(session, request)?;
        let observations = {
            let mut state = session.lock();
            if session.closing() || driver.is_cancelled() {
                return Ok(None);
            }
            let current = get_manual(state.journal.records(), operation_id)?.ok_or_else(corrupt)?;
            if !matches!(current["status"].as_str(), Some("pending" | "blocked")) {
                return Ok(None);
            }
            let next_seq = state.journal.seq() + 1;
            let op_change = op_change_for(next_seq, running_op.clone());
            if !state.record_manual_attempt(operation_id, summary_ref, &pending, op_change)? {
                return Ok(None);
            }
            state.observe_attempt(summary_ref, number)?
        };

        let attempt_fut = run_attempt(
            session.protocol().map(Arc::as_ref),
            sampling.provider,
            outbound_payload.as_ref(),
            &secret,
            deadline,
            observations,
        );
        tokio::pin!(attempt_fut);
        let outcome = tokio::select! {
            biased;
            () = driver.cancelled() => None,
            res = &mut attempt_fut => Some(res),
        };
        let Some(outcome) = outcome else {
            return Ok(None);
        };
        match outcome {
            Ok(result) => {
                if is_settled(session, driver, operation_id)? {
                    return Ok(None);
                }
                let mut terminal = succeeded_attempt(&result, started.as_deref());
                terminal["number"] = json!(number);
                if result["toolCalls"]
                    .as_array()
                    .is_some_and(|calls| !calls.is_empty())
                {
                    terminal["summaryHadToolCalls"] = json!(true);
                }
                let recorded = {
                    let mut state = session.lock();
                    if session.closing() || driver.is_cancelled() {
                        return Ok(None);
                    }
                    let current =
                        get_manual(state.journal.records(), operation_id)?.ok_or_else(corrupt)?;
                    if !matches!(current["status"].as_str(), Some("pending" | "blocked")) {
                        return Ok(None);
                    }
                    // +1 because succeeded also rewrites request:<summary_ref>, same batch!
                    let next_seq = state.journal.seq() + 1;
                    let op_change = op_change_for(next_seq, running_op.clone());
                    state.record_manual_attempt(operation_id, summary_ref, &terminal, op_change)?
                };
                if !recorded {
                    return Ok(None);
                }
                return Ok(Some(result));
            }
            Err(error) => {
                {
                    let mut state = session.lock();
                    if !session.closing()
                        && !driver.is_cancelled()
                        && get_manual(state.journal.records(), operation_id)?.is_some_and(|c| {
                            matches!(c["status"].as_str(), Some("pending" | "blocked"))
                        })
                    {
                        let mut terminal =
                            failed_attempt(&error.code, started.as_deref(), error.details.as_ref());
                        terminal["number"] = json!(number);
                        let next_seq = state.journal.seq() + 1;
                        let op_change = op_change_for(next_seq, running_op.clone());
                        let _ = state.record_manual_attempt(
                            operation_id,
                            summary_ref,
                            &terminal,
                            op_change,
                        )?;
                    }
                }
                if is_settled(session, driver, operation_id)? {
                    return Ok(None);
                }
                if expired(deadline) || error.code == "deadline" {
                    return Err(Error::deadline());
                }
                if matches!(error.code.as_str(), "storage-failed" | "corrupt-session") {
                    return Err(error);
                }
                if crate::core::surface::model_retryable(&error.code).is_some() {
                    continue;
                }
                return Err(error);
            }
        }
    }
    Ok(None)
}
