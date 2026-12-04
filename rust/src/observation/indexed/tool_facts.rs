//! Indexed, branch-aware tool call fact projections (`project_tool_facts_from_journal`,
//! `project_tool_facts_by_refs`, `project_tool_value_from_journal`) and argument/evidence hydration.

use std::collections::HashSet;
use std::path::Path;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::runtime::tools::evidence::{load_evidence_value, read_cas_artifact_bytes_verified};
use crate::storage::Journal;

use super::resolve_branch_view;
use super::types::{
    MAX_TOOL_FACTS_BY_REFS, ToolFactsByRefsOptions, ToolFactsByRefsResult, ToolFactsOptions,
};

fn offload_marker_ref_bytes(val: Option<&Value>) -> Option<(&str, u64)> {
    val.and_then(crate::records::summary::parse_offload_stub)
}

pub(crate) fn extract_call_id(val: &Value) -> Option<&str> {
    val.get("callId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            val.pointer("/schedule/callId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })
}

pub(crate) fn build_tool_schedule_view(val: &Value) -> Option<Value> {
    let sched = val.get("schedule")?.as_object()?;
    let batch_ref = sched
        .get("batchRef")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())?;
    let mut out = serde_json::Map::new();
    out.insert("batchRef".to_owned(), json!(batch_ref));
    if let Some(ack) = sched
        .get("ack")
        .and_then(Value::as_str)
        .filter(|s| matches!(*s, "running" | "queued"))
    {
        out.insert("ack".to_owned(), json!(ack));
    }
    if sched.get("delivered").and_then(Value::as_bool) == Some(true) {
        out.insert("delivered".to_owned(), json!(true));
    }
    Some(Value::Object(out))
}

pub(crate) struct CallArgumentsMeta<'a> {
    pub arguments_bytes: Option<u64>,
    pub arguments_artifact_ref: Option<&'a str>,
    pub arguments_oversized: bool,
    pub inline_raw: Option<&'a str>,
    pub prepared_artifact_ref: Option<&'a str>,
}

pub(crate) fn inspect_call_arguments_meta(val: &Value) -> CallArgumentsMeta<'_> {
    let arguments_oversized =
        val.get("argumentsOversized").and_then(Value::as_bool) == Some(true);
    let (arguments_bytes, arguments_artifact_ref, inline_raw) = if arguments_oversized {
        (val.get("argumentsBytes").and_then(Value::as_u64), None, None)
    } else if let Some(s) = val.get("rawArguments").and_then(Value::as_str) {
        (Some(s.len() as u64), None, Some(s))
    } else if let Some((aref, bytes)) = offload_marker_ref_bytes(val.get("rawArguments")) {
        (Some(bytes), Some(aref), None)
    } else {
        (None, None, None)
    };
    let prepared_artifact_ref =
        offload_marker_ref_bytes(val.get("prepared")).map(|(aref, _)| aref);
    CallArgumentsMeta {
        arguments_bytes,
        arguments_artifact_ref,
        arguments_oversized,
        inline_raw,
        prepared_artifact_ref,
    }
}

fn hydrate_tool_fact_arguments(fact: &mut Value, val: &Value, artifacts_dir: &Path) -> Result<()> {
    let meta = inspect_call_arguments_meta(val);
    if !meta.arguments_oversized {
        if let Some(raw) = meta.inline_raw {
            fact["rawArguments"] = json!(raw);
        } else if let Some(aref) = meta.arguments_artifact_ref {
            let bytes = read_cas_artifact_bytes_verified(artifacts_dir, aref)?;
            let parsed: Value = serde_json::from_slice(&bytes).map_err(|_| {
                Error::new("artifact-unavailable", 503).with_details(json!({"artifactRef": aref}))
            })?;
            let raw = parsed.get("raw").and_then(Value::as_str).ok_or_else(|| {
                Error::new("artifact-unavailable", 503).with_details(json!({"artifactRef": aref}))
            })?;
            fact["rawArguments"] = json!(raw);
        }
    }
    if let Some(prep) = val.get("prepared").filter(|v| !v.is_null()) {
        if let Some(aref) = meta.prepared_artifact_ref {
            let bytes = read_cas_artifact_bytes_verified(artifacts_dir, aref)?;
            let parsed: Value = serde_json::from_slice(&bytes).map_err(|_| {
                Error::new("artifact-unavailable", 503).with_details(json!({"artifactRef": aref}))
            })?;
            if !parsed.is_null() {
                fact["prepared"] = parsed;
            }
        } else {
            fact["prepared"] = prep.clone();
        }
    }
    Ok(())
}

pub(crate) fn build_tool_fact(val: &Value) -> Value {
    let mut fact = json!({
        "callRef": val["callRef"],
        "conversationId": val["conversationId"],
        "name": val["name"],
        "status": val["status"],
        "turnId": val["turnId"],
        "requestId": val["requestId"],
        "dispatchStarted": val["dispatchStarted"].as_bool().unwrap_or(false),
    });
    if let Some(call_id) = extract_call_id(val) {
        fact["callId"] = json!(call_id);
    }
    if let Some(iid) = val.get("interactionId").filter(|v| !v.is_null()) {
        fact["interactionId"] = iid.clone();
    }
    if let Some(err) = val.get("error").filter(|v| !v.is_null()) {
        fact["error"] = err.clone();
    }
    if let Some(eu) = val.get("effectUncertain").filter(|v| !v.is_null()) {
        fact["effectUncertain"] = eu.clone();
    }
    if let Some(ev) = val.get("evidence").and_then(Value::as_object) {
        if let Some(bytes) = ev.get("bytes") {
            fact["evidenceBytes"] = bytes.clone();
        }
        if let Some(aref) = ev.get("artifactRef") {
            fact["artifactRef"] = aref.clone();
        }
    }
    if let Some(cont) = val.get("continuation").filter(|v| v.is_object()) {
        fact["continuation"] = cont.clone();
        if fact.get("artifactRef").is_none()
            && let Some(p1) = cont.get("p1")
        {
            fact["artifactRef"] = p1.clone();
        }
    }
    let arg_meta = inspect_call_arguments_meta(val);
    if let Some(bytes) = arg_meta.arguments_bytes {
        fact["argumentsBytes"] = json!(bytes);
    }
    if let Some(aref) = arg_meta.arguments_artifact_ref {
        fact["argumentsArtifactRef"] = json!(aref);
    }
    if arg_meta.arguments_oversized {
        fact["argumentsOversized"] = json!(true);
    }
    if let Some(pref) = arg_meta.prepared_artifact_ref {
        fact["preparedArtifactRef"] = json!(pref);
    }
    if let Some(sched) = build_tool_schedule_view(val) {
        fact["schedule"] = sched;
    }
    fact
}

/// Indexed, lazy `tool_facts` filtering through `SecondaryMetaIndex` first and `pread`ing ONLY
/// the sliced `[cursor..cursor+limit]` page on the active or specified `branch_id`.
pub(crate) fn project_tool_facts_from_journal(
    journal: &mut Journal,
    artifacts_dir: &Path,
    opts: &ToolFactsOptions,
) -> Result<Vec<Value>> {
    let resolved = resolve_branch_view(journal, opts.branch_id.as_deref())?;
    let slice: Vec<(String, u64)> = {
        let calls = journal.resolve_branch_calls_meta(resolved.branch_seqs.as_ref());
        let mut matched: Vec<(String, u64)> = Vec::new();
        for (key, seq, meta) in calls {
            if let Some(cid) = opts.conversation_id.as_deref()
                && meta.conversation_id != cid
            {
                continue;
            }
            if let Some(tid) = opts.turn_id.as_deref()
                && meta.turn_id.as_deref() != Some(tid)
            {
                continue;
            }
            matched.push((key, seq));
        }
        let tail = if opts.cursor < matched.len() {
            &matched[opts.cursor..]
        } else {
            &[]
        };
        let sliced = match opts.limit {
            Some(lim) => &tail[..tail.len().min(lim)],
            None => tail,
        };
        sliced.to_vec()
    };
    let mut items = Vec::with_capacity(slice.len());
    for (key, seq) in slice {
        if let Some(val) = journal.read_record_at_seq(&key, seq)?
            && val.is_object()
        {
            let mut fact = build_tool_fact(&val);
            if opts.include_values
                && let Some(ev) = val.get("evidence")
                && let Some(loaded) = load_evidence_value(ev, artifacts_dir)?
            {
                fact["value"] = loaded;
            }
            if opts.include_arguments {
                hydrate_tool_fact_arguments(&mut fact, &val, artifacts_dir)?;
            }
            items.push(fact);
        }
    }
    Ok(items)
}

/// Branch-aware, O(1)-`pread` `tool_value` lookup (`503 artifact-unavailable` on missing/tampered/corrupt artifact).
pub(crate) fn project_tool_value_from_journal(
    journal: &mut Journal,
    artifacts_dir: &Path,
    call_ref: &str,
    branch_id: Option<&str>,
) -> Result<Option<Value>> {
    let resolved = resolve_branch_view(journal, branch_id)?;
    let Some(seq) = journal
        .resolve_call_meta_in_branch(call_ref, resolved.branch_seqs.as_ref())
        .map(|(s, _)| s)
    else {
        return Ok(None);
    };
    let key = format!("call:{call_ref}");
    let Some(raw) = journal.read_record_at_seq(&key, seq)? else {
        return Ok(None);
    };
    if !raw.is_object() {
        return Ok(None);
    }
    load_evidence_value(&raw["evidence"], artifacts_dir)
}

/// Batch, deduplicated, branch- and conversation-scoped O(k) tool fact lookup.
pub(crate) fn project_tool_facts_by_refs(
    journal: &mut Journal,
    artifacts_dir: &Path,
    call_refs: &[&str],
    opts: &ToolFactsByRefsOptions,
    conversation_scope: Option<&str>,
) -> Result<ToolFactsByRefsResult> {
    if call_refs.len() > MAX_TOOL_FACTS_BY_REFS {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "field": "callRefs",
            "max": MAX_TOOL_FACTS_BY_REFS,
            "actual": call_refs.len(),
        })));
    }
    let mut dedup: Vec<&str> = Vec::with_capacity(call_refs.len());
    let mut seen: HashSet<&str> = HashSet::with_capacity(call_refs.len());
    for &raw_ref in call_refs {
        if raw_ref.is_empty() || raw_ref.trim().is_empty() {
            return Err(Error::new("invalid-arguments", 400)
                .with_details(json!({"field": "callRefs", "reason": "empty-call-ref"})));
        }
        if seen.insert(raw_ref) {
            dedup.push(raw_ref);
        }
    }

    let resolved = resolve_branch_view(journal, opts.branch_id.as_deref())?;
    let commit_seq = journal.seq();
    if dedup.is_empty() {
        return Ok(ToolFactsByRefsResult {
            items: Vec::new(),
            missing: Vec::new(),
            commit_seq,
        });
    }

    let mut items = Vec::with_capacity(dedup.len());
    let mut missing = Vec::new();
    for cref in dedup {
        let Some((seq, in_scope)) = journal
            .resolve_call_meta_in_branch(cref, resolved.branch_seqs.as_ref())
            .map(|(s, meta)| {
                (
                    s,
                    conversation_scope.is_none_or(|scope_cid| meta.conversation_id == scope_cid),
                )
            })
        else {
            missing.push(cref.to_owned());
            continue;
        };
        if !in_scope {
            missing.push(cref.to_owned());
            continue;
        }
        let key = format!("call:{cref}");
        let Some(val) = journal.read_record_at_seq(&key, seq)? else {
            missing.push(cref.to_owned());
            continue;
        };
        if !val.is_object() {
            missing.push(cref.to_owned());
            continue;
        }
        let mut fact = build_tool_fact(&val);
        if opts.include_values
            && let Some(ev) = val.get("evidence")
            && let Some(loaded) = load_evidence_value(ev, artifacts_dir)?
        {
            fact["value"] = loaded;
        }
        if opts.include_arguments {
            hydrate_tool_fact_arguments(&mut fact, &val, artifacts_dir)?;
        }
        items.push(fact);
    }

    Ok(ToolFactsByRefsResult {
        items,
        missing,
        commit_seq,
    })
}
