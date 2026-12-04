//! Built-in `conversation_observe` tool with 4-source zero-slot SuspendWait wakeup (Layer 3).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::{Notify, watch};

use crate::errors::{Error, Result};

use super::wait_graph::WaitLease;

pub(crate) fn parse_observe_arguments(raw: &Value) -> Result<Value> {
    let obj = raw
        .as_object()
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let mut out = json!({"wait": false});
    if let Some(ids) = obj.get("conversationIds").filter(|v| !v.is_null()) {
        let arr = ids
            .as_array()
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        let mut seen = HashSet::new();
        let mut dedup = Vec::new();
        for item in arr {
            let s = item
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::new("invalid-arguments", 400))?;
            if seen.insert(s.to_owned()) {
                dedup.push(json!(s));
            }
        }
        out["conversationIds"] = Value::Array(dedup);
    }
    if let Some(w) = obj.get("wait").filter(|v| !v.is_null()) {
        let b = w
            .as_bool()
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        out["wait"] = json!(b);
    }
    if let Some(t) = obj.get("timeoutMs").filter(|v| !v.is_null()) {
        let ms = t
            .as_u64()
            .filter(|v| *v >= 1)
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        out["timeoutMs"] = json!(ms);
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_conversation_observe(
    args: &Value,
    caller_id: &str,
    cancel_rx: &watch::Receiver<bool>,
    resolve_target_ids: impl Fn(Option<&[String]>) -> Vec<String>,
    snapshot_item: impl Fn(&str) -> Option<Value>,
    has_queued_inbox: impl Fn(&str) -> bool,
    has_interruptive_boundary: impl Fn() -> bool,
    has_unseen_settled_delegation: impl Fn(&[String]) -> bool,
    wake_notify: Arc<Notify>,
    _pre_acquired_lease: Option<WaitLease>,
) -> Result<Value> {
    let explicit_ids: Option<Vec<String>> = args
        .get("conversationIds")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        });
    let target_ids = resolve_target_ids(explicit_ids.as_deref());

    let collect = || -> Result<Vec<Value>> {
        let mut items = Vec::with_capacity(target_ids.len());
        for tid in &target_ids {
            let snap = snapshot_item(tid).ok_or_else(|| {
                Error::new("conversation-not-found", 404).with_details(json!({"conversationId": tid}))
            })?;
            items.push(snap);
        }
        Ok(items)
    };

    let initial = collect()?;
    if args["wait"].as_bool() != Some(true) {
        return Ok(json!({"status": "snapshot", "conversations": initial}));
    }
    if target_ids.is_empty() {
        return Ok(json!({"status": "settled", "conversations": []}));
    }

    let initial_parents: HashMap<String, Option<String>> = initial
        .iter()
        .map(|item| {
            (
                item["conversationId"].as_str().unwrap_or_default().to_owned(),
                item["parentId"].as_str().map(str::to_owned),
            )
        })
        .collect();

    let wake_reason = || -> Option<&'static str> {
        if *cancel_rx.borrow() {
            return Some("cancelled");
        }
        if has_interruptive_boundary() {
            return Some("external_boundary");
        }
        if has_queued_inbox(caller_id) {
            return Some("inbox_message");
        }
        if has_unseen_settled_delegation(&target_ids) {
            return Some("target_settled");
        }
        for tid in &target_ids {
            let Some(snap) = snapshot_item(tid) else {
                return Some("target_settled");
            };
            let cur_parent = snap["parentId"].as_str().map(str::to_owned);
            if initial_parents.get(tid).cloned().flatten() != cur_parent {
                return Some("target_reparented");
            }
            if matches!(
                snap["lifecycle"].as_str(),
                Some("idle" | "paused" | "closed")
            ) {
                return Some("target_settled");
            }
        }
        None
    };

    if let Some(reason) = wake_reason() {
        return Ok(json!({"status": reason, "conversations": collect()?}));
    }

    let timeout_ms = args["timeoutMs"].as_u64().unwrap_or(30_000);
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    let mut c_rx = cancel_rx.clone();

    loop {
        let notified = wake_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        if *c_rx.borrow() {
            return Ok(json!({"status": "cancelled", "conversations": collect()?}));
        }
        if let Some(reason) = wake_reason() {
            return Ok(json!({"status": reason, "conversations": collect()?}));
        }
        let now_i = tokio::time::Instant::now();
        if now_i >= deadline {
            return Ok(json!({"status": "timed_out", "conversations": collect()?}));
        }
        let rem = deadline - now_i;
        tokio::select! {
            _ = &mut notified => {}
            _ = tokio::time::sleep(rem) => {
                return Ok(json!({"status": "timed_out", "conversations": collect()?}));
            }
            _ = async {
                loop {
                    if *c_rx.borrow() {
                        return;
                    }
                    if c_rx.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                }
            } => {}
        }
    }
}
