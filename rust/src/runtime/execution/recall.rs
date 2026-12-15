//! Physical-order `recall_context` execution supporting multi-gen u_*/c_* IDs and 0-call verbatim recall.

use std::path::Path;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::definitions::{MIN_BATCH_PER_CALL_OUTPUT_BYTES, SidebandToolsMode};
use crate::errors::{Error, Result};
use crate::records::conversation::load_compaction_view;
use crate::runtime::context::units::resolve_unit_physical_range;
use crate::runtime::host::SessionCore;
use crate::runtime::sideband::{SidebandOptions, run_sideband};
use crate::runtime::tools::arguments::serialized_inner_json_bytes;
use crate::runtime::tools::evidence::{address_display, store_evidence};

pub(crate) const INLINE_RECALL_MAX_CHARS: usize = 12_000;

pub(crate) fn parse_recall_arguments(raw: &Value) -> Result<Value> {
    let obj = raw
        .as_object()
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let start_id = obj
        .get("startUnitId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let end_id = obj
        .get("endUnitId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let mut out = json!({"startUnitId": start_id, "endUnitId": end_id});
    if let Some(q) = obj.get("question").filter(|v| !v.is_null()) {
        let s = q
            .as_str()
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        if !s.trim().is_empty() {
            out["question"] = json!(s.trim());
        }
    }
    Ok(out)
}

fn render_verbatim(slice_msgs: &[Value]) -> Vec<Value> {
    slice_msgs
        .iter()
        .map(|m| {
            let mut item = json!({
                "index": m["index"],
                "role": m["role"],
                "content": m.get("content").and_then(Value::as_str).unwrap_or(""),
            });
            if m["role"].as_str() == Some("event")
                && let Some(ev) = m.get("event").and_then(Value::as_str)
                && !ev.is_empty()
            {
                item["event"] = json!(ev);
            }
            if let Some(name) = m.get("name").and_then(Value::as_str)
                && !name.is_empty()
            {
                item["name"] = json!(name);
            }
            if let Some(tcs) = m.get("toolCalls").and_then(Value::as_array)
                && !tcs.is_empty()
            {
                let mapped: Vec<Value> = tcs
                    .iter()
                    .map(|tc| {
                        json!({
                            "id": tc["id"],
                            "name": tc["name"],
                            "arguments": tc["arguments"],
                        })
                    })
                    .collect();
                item["toolCalls"] = Value::Array(mapped);
            }
            item
        })
        .collect()
}

pub(crate) async fn run_recall_context(
    session: &Arc<SessionCore>,
    conversation_id: &str,
    args: &Value,
    cancel: Option<tokio::sync::watch::Receiver<bool>>,
) -> Result<Value> {
    let start_uid = args["startUnitId"].as_str().unwrap_or_default().to_owned();
    let end_uid = args["endUnitId"].as_str().unwrap_or_default().to_owned();
    let question = args.get("question").and_then(Value::as_str).map(str::to_owned);

    let (start_idx, end_idx, verbatim, serialized, synthesis_enabled) =
        session.with_state(|st| -> Result<_> {
            let raw_msgs = st.journal.load_conversation_messages(conversation_id)?;
            let comp_view = load_compaction_view(st.journal.working_set(), conversation_id);

            let start_range = resolve_unit_physical_range(&start_uid, &raw_msgs, comp_view.as_ref());
            let end_range = resolve_unit_physical_range(&end_uid, &raw_msgs, comp_view.as_ref());
            let (Some(sr), Some(er)) = (start_range, end_range) else {
                return Err(Error::new("recall-not-found", 404).with_details(json!({
                    "startUnitId": start_uid,
                    "endUnitId": end_uid,
                })));
            };

            // P0-B: Validate ordering strictly by physical message indices, NEVER numeric suffix!
            if er.1 < sr.0 {
                return Err(Error::new("invalid-arguments", 400).with_details(json!({
                    "reason": "inverted-unit-range",
                    "startUnitId": start_uid,
                    "endUnitId": end_uid,
                })));
            }

            let s_idx = sr.0;
            let e_idx = er.1;
            let slice_msgs: Vec<Value> = raw_msgs
                .into_iter()
                .filter(|m| {
                    let idx = m["index"].as_u64().unwrap_or(u64::MAX);
                    idx >= s_idx && idx <= e_idx
                })
                .collect();
            if slice_msgs.is_empty() {
                return Err(Error::new("recall-not-found", 404));
            }
            let verbatim = render_verbatim(&slice_msgs);
            let serialized = Value::Array(verbatim.clone()).to_string();

            let synthesis = st
                .get_conversation(conversation_id)
                .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                .and_then(|pk| session.get_profile(&pk).ok())
                .and_then(|p| p.context)
                .and_then(|ctx| ctx.recall_synthesis)
                .unwrap_or(false);

            Ok((s_idx, e_idx, verbatim, serialized, synthesis))
        })?;

    // 0-LLM-call verbatim return whenever synthesis is disabled, no question, or payload fits!
    if !synthesis_enabled || question.is_none() || serialized.chars().count() <= INLINE_RECALL_MAX_CHARS
    {
        return Ok(json!({
            "mode": "verbatim",
            "startUnitId": start_uid,
            "endUnitId": end_uid,
            "startMsgIndex": start_idx,
            "endMsgIndex": end_idx,
            "messages": verbatim,
            "synthesized": false,
        }));
    }

    let q = question.unwrap_or_default();
    let snippet: String = serialized.chars().take(64_000).collect();
    let directive = format!(
        "Recall synthesis request over archived messages [{start_idx}..{end_idx}] \
         ({start_uid}..{end_uid}).\nQuestion: {q}\n\nArchived verbatim records:\n{snippet}"
    );
    let mut opts = SidebandOptions::new(directive);
    opts.purpose = "recall".to_owned();
    opts.tools_mode = SidebandToolsMode::Disabled;
    opts.cancel = cancel;
    opts.abort_if_over_budget = true;
    match run_sideband(session, conversation_id, opts).await {
        Ok(Some(res)) => Ok(json!({
            "mode": "synthesized",
            "startUnitId": start_uid,
            "endUnitId": end_uid,
            "startMsgIndex": start_idx,
            "endMsgIndex": end_idx,
            "answer": res["text"],
            "synthesized": true,
            "requestRef": res["requestRef"],
        })),
        // Preflight exceeded availableInputBudget: graceful 0-call fallback to verbatim (which
        // `format_recall_receipt` seamlessly externalizes via `p1.` if oversized).
        Ok(None) => Ok(json!({
            "mode": "verbatim",
            "startUnitId": start_uid,
            "endUnitId": end_uid,
            "startMsgIndex": start_idx,
            "endMsgIndex": end_idx,
            "messages": verbatim,
            "synthesized": false,
        })),
        // Model or policy failure during recall synthesis degrades gracefully to verbatim
        // with `synthesisStatus: "unavailable"` instead of crashing the parent turn.
        Err(err) if err.code == "invalid-model-error-policy" || err.is_model_error => Ok(json!({
            "mode": "verbatim",
            "startUnitId": start_uid,
            "endUnitId": end_uid,
            "startMsgIndex": start_idx,
            "endMsgIndex": end_idx,
            "messages": verbatim,
            "synthesized": false,
            "synthesisStatus": "unavailable",
        })),
        Err(err) => Err(err),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_recall_overflow_envelope(
    mode: &str,
    start_uid: &str,
    end_uid: &str,
    start_idx: u64,
    end_idx: u64,
    p1: &str,
    total_bytes: usize,
    preview: &str,
    effective_limit: usize,
) -> Value {
    let next_offset = preview.len();
    let hint = format!(
        "Call read_artifact({{\"artifactRef\":\"{p1}\",\"offset\":{next_offset},\"limit\":{effective_limit}}}) to read the rest."
    );
    json!({
        "mode": mode,
        "startUnitId": start_uid,
        "endUnitId": end_uid,
        "startMsgIndex": start_idx,
        "endMsgIndex": end_idx,
        "truncated": true,
        "artifactRef": p1,
        "totalBytes": total_bytes,
        "nextOffset": next_offset,
        "preview": preview,
        "hint": hint,
    })
}

/// Persist `recall_context` evidence via `store_evidence` (offloading `> 16 KiB`) and bound
/// the tool receipt to `serialized_inner_json_bytes <= effective_limit`. When overflowing,
/// persists the full UTF-8 recall JSON via `address_display` + `p1.` `call.continuation` and
/// returns a binary-searched preview envelope pointing to `read_artifact`.
pub(crate) fn format_recall_receipt(
    res: &Value,
    session_id: &str,
    call_ref: &str,
    artifacts_dir: &Path,
    effective_limit: usize,
) -> Result<(String, Value, Option<Value>)> {
    let effective_limit = effective_limit.max(MIN_BATCH_PER_CALL_OUTPUT_BYTES);
    let ev = store_evidence(res, artifacts_dir)?;
    let encoded = res.to_string();
    if serialized_inner_json_bytes(&encoded) <= effective_limit {
        return Ok((encoded, ev, None));
    }

    let cont = address_display(
        encoded.as_bytes(),
        session_id,
        call_ref,
        "projection",
        artifacts_dir,
    )?;
    let p1 = cont["p1"].as_str().unwrap_or_default();
    let total_bytes = encoded.len();
    let mode = res["mode"].as_str().unwrap_or("verbatim");
    let start_uid = res["startUnitId"].as_str().unwrap_or_default();
    let end_uid = res["endUnitId"].as_str().unwrap_or_default();
    let start_idx = res["startMsgIndex"].as_u64().unwrap_or(0);
    let end_idx = res["endMsgIndex"].as_u64().unwrap_or(0);

    let mut boundaries = vec![0usize];
    for (idx, ch) in encoded.char_indices() {
        let end = idx + ch.len_utf8();
        if end > effective_limit {
            break;
        }
        boundaries.push(end);
    }
    let mut lo = 0usize;
    let mut hi = boundaries.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let end = boundaries[mid];
        let env = build_recall_overflow_envelope(
            mode,
            start_uid,
            end_uid,
            start_idx,
            end_idx,
            p1,
            total_bytes,
            &encoded[..end],
            effective_limit,
        );
        if serialized_inner_json_bytes(&env.to_string()) <= effective_limit {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    let best_end = if lo > 0 { boundaries[lo - 1] } else { 0 };
    let preview_str = build_recall_overflow_envelope(
        mode,
        start_uid,
        end_uid,
        start_idx,
        end_idx,
        p1,
        total_bytes,
        &encoded[..best_end],
        effective_limit,
    )
    .to_string();
    Ok((preview_str, ev, Some(cont)))
}
