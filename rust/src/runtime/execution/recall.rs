//! Physical-order `recall_context` execution supporting multi-gen u_*/c_* IDs and 0-call verbatim recall.

use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::conversation::load_compaction_view;
use crate::runtime::context::units::resolve_unit_physical_range;
use crate::runtime::host::SessionCore;
use crate::runtime::sideband::{SidebandOptions, run_sideband};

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
    opts.cancel = cancel;
    let res = run_sideband(session, conversation_id, opts)
        .await?
        .unwrap_or_else(|| json!({}));
    Ok(json!({
        "mode": "synthesized",
        "startUnitId": start_uid,
        "endUnitId": end_uid,
        "startMsgIndex": start_idx,
        "endMsgIndex": end_idx,
        "answer": res["text"],
        "synthesized": true,
        "requestRef": res["requestRef"],
    }))
}
