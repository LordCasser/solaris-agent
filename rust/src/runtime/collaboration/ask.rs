//! Built-in `conversation_ask` tool built atop `run_sideband` with synthetic dual-end trail (Layer 3).

use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::synthetic::{SYNTHETIC_CONSULTED_TOOL, build_synthetic_exchange};
use crate::runtime::host::SessionCore;
use crate::runtime::sideband::{SidebandCommit, SidebandOptions, run_sideband};

pub(crate) fn parse_ask_arguments(raw: &Value) -> Result<Value> {
    let obj = raw
        .as_object()
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let target_id = obj
        .get("targetId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let question = obj
        .get("question")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let mut out = json!({"targetId": target_id, "question": question});
    if let Some(m) = obj.get("model").filter(|v| !v.is_null()) {
        let s = m
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        out["model"] = json!(s);
    }
    if let Some(e) = obj.get("effort").filter(|v| !v.is_null()) {
        let s = e
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        out["effort"] = json!(s);
    }
    Ok(out)
}

pub(crate) async fn run_conversation_ask(
    core: &Arc<SessionCore>,
    caller_id: &str,
    args: &Value,
    cancel: Option<tokio::sync::watch::Receiver<bool>>,
) -> Result<Value> {
    let target_id = args["targetId"].as_str().unwrap_or_default().to_owned();
    if target_id == caller_id {
        return Err(
            Error::new("self-target-forbidden", 400).with_details(json!({"conversationId": caller_id}))
        );
    }
    let target_is_closed = core.with_state(|st| -> Result<bool> {
        let target = st.get_conversation(&target_id).ok_or_else(|| {
            Error::new("conversation-not-found", 404).with_details(json!({"conversationId": target_id}))
        })?;
        Ok(target["lifecycle"].as_str() == Some("closed"))
    })?;

    let question = args["question"].as_str().unwrap_or_default().to_owned();
    let directive_prompt = format!(
        "[Cross-conversation consultation from '{caller_id}']\n\
         Answer the following question concisely based strictly on your closed context:\n{question}"
    );

    let caller_owned = caller_id.to_owned();
    let target_owned = target_id.clone();
    let q_owned = question.clone();
    let on_complete = Arc::new(move |result: Value, commit: Arc<SidebandCommit>| {
        let caller_c = caller_owned.clone();
        let target_c = target_owned.clone();
        let q_c = q_owned.clone();
        Box::pin(async move {
            if target_is_closed {
                // P0-9: Closed target allows read-only ask with ZERO writeback!
                return Ok(());
            }
            let exchange = build_synthetic_exchange(
                SYNTHETIC_CONSULTED_TOOL,
                json!({"fromConversationId": caller_c, "question": q_c}),
                json!({"answer": result["text"], "answeredBy": target_c}),
                false,
            );
            commit.record_synthetic_exchange(exchange)?;
            Ok(())
        }) as crate::definitions::BoxFuture<Result<()>>
    });

    let mut opts = SidebandOptions::new(directive_prompt);
    opts.purpose = "sideband".to_owned();
    opts.model = args.get("model").and_then(Value::as_str).map(str::to_owned);
    opts.effort = args.get("effort").and_then(Value::as_str).map(str::to_owned);
    opts.on_complete = Some(on_complete);
    opts.cancel = cancel;

    let res = run_sideband(core, &target_id, opts)
        .await?
        .unwrap_or_else(|| json!({}));
    Ok(json!({
        "targetId": target_id,
        "answer": res["text"],
        "snapshotSeq": res["snapshotSeq"],
        "targetClosed": target_is_closed,
    }))
}
