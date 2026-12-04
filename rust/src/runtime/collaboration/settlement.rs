//! Multi-record formal delegation settlement orchestration (Layer 4):
//! - target-turn completion/failure/cancellation settlement;
//! - POSIX `WUNTRACED` pause settlement (selectively reclaiming ONLY queued `pending-directive`s
//!   carrying `delegationRef`, preserving ordinary host `followUp`s);
//! - OTP `DOWN` subtree-close settlement (respecting real terminal outcomes first);
//! - single-ref cancellation on `cancel` / `interrupt(reclaimQueuedInputs: true)`.

use std::collections::{BTreeMap, HashSet};

use serde_json::{Value, json};

use crate::records::conversation::{
    compact_cancelled_pending_directive, load_pending_directives, pending_directive_change,
};
use crate::records::delegation::{
    build_terminal_delegation_outcome, delegation_change, delegation_key, is_delegation_unsettled,
    load_all_delegations, settle_delegation_record,
};

/// Settle all `running` delegations targeting `(target_cid, target_turn_id)` into `status`
/// (`completed | failed | cancelled | paused`) and append changes. Returns settled `delegationRef`s.
#[allow(clippy::too_many_arguments)]
pub(crate) fn settle_delegations_for_target_turn_locked(
    records: &BTreeMap<String, Value>,
    target_cid: &str,
    target_turn_id: &str,
    status: &str,
    outcome: Value,
    pause_reason: Option<&str>,
    settled_at: &str,
    changes: &mut Vec<Value>,
) -> Vec<String> {
    let mut settled_refs = Vec::new();
    for d in load_all_delegations(records) {
        if d["targetConversationId"].as_str() == Some(target_cid)
            && d["targetTurnId"].as_str() == Some(target_turn_id)
            && d["status"].as_str() == Some("running")
        {
            if let Some(dref) = d["delegationRef"].as_str() {
                settled_refs.push(dref.to_owned());
            }
            let upd = settle_delegation_record(&d, status, outcome.clone(), pause_reason, settled_at);
            changes.push(delegation_change(upd));
        }
    }
    settled_refs
}

/// POSIX `WUNTRACED`: when `target_cid` enters `lifecycle == "paused"`, atomically:
/// 1. Settle its `running` delegation(s) to `status: "paused"` with `pause_reason`;
/// 2. Selectively cancel ONLY queued `pending-directive`s carrying `delegationRef` (leaving
///    normal host `followUp` directives untouched!) and settle their `queued` delegations to `paused`.
/// Returns all settled `delegationRef`s for `DependencyWaitGraph` cleanup.
pub(crate) fn settle_delegations_on_pause_locked(
    records: &BTreeMap<String, Value>,
    target_cid: &str,
    pause_reason: &str,
    settled_at: &str,
    changes: &mut Vec<Value>,
) -> Vec<String> {
    let mut settled_refs = Vec::new();
    let mut settled_set = HashSet::new();
    let outcome = build_terminal_delegation_outcome("paused", None, Some(pause_reason));

    // 1. Settle all `running` delegations targeting `target_cid`.
    for d in load_all_delegations(records) {
        if d["targetConversationId"].as_str() == Some(target_cid)
            && d["status"].as_str() == Some("running")
            && let Some(dref) = d["delegationRef"].as_str()
            && settled_set.insert(dref.to_owned())
        {
            settled_refs.push(dref.to_owned());
            let upd = settle_delegation_record(
                &d,
                "paused",
                outcome.clone(),
                Some(pause_reason),
                settled_at,
            );
            changes.push(delegation_change(upd));
        }
    }

    // 2. Selectively reclaim queued `pending-directive`s carrying `delegationRef` ONLY.
    for pd in load_pending_directives(records, Some(target_cid), true) {
        let Some(dref) = pd
            .get("delegationRef")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let upd_pd = compact_cancelled_pending_directive(&pd, settled_at, Some(pause_reason));
        changes.push(pending_directive_change(upd_pd));

        if let Some(d) = records
            .get(&delegation_key(dref))
            .filter(|v| v.is_object())
            && is_delegation_unsettled(d["status"].as_str().unwrap_or_default())
            && settled_set.insert(dref.to_owned())
        {
            settled_refs.push(dref.to_owned());
            let upd = settle_delegation_record(
                d,
                "paused",
                outcome.clone(),
                Some(pause_reason),
                settled_at,
            );
            changes.push(delegation_change(upd));
        }
    }

    // Defensive: settle any remaining `queued` delegation targeting `target_cid`.
    for d in load_all_delegations(records) {
        if d["targetConversationId"].as_str() == Some(target_cid)
            && d["status"].as_str() == Some("queued")
            && let Some(dref) = d["delegationRef"].as_str()
            && settled_set.insert(dref.to_owned())
        {
            settled_refs.push(dref.to_owned());
            let upd = settle_delegation_record(
                &d,
                "paused",
                outcome.clone(),
                Some(pause_reason),
                settled_at,
            );
            changes.push(delegation_change(upd));
        }
    }

    settled_refs
}

/// OTP `DOWN`: settle all remaining unsettled (`queued | running`) delegations targeting any
/// conversation in `closing_ids` (skipping `already_settled` so an `ephemeral` turn's real
/// terminal status is preserved!) into `status: "closed"`.
pub(crate) fn settle_delegations_on_close_locked(
    records: &BTreeMap<String, Value>,
    closing_ids: &HashSet<String>,
    already_settled: &HashSet<String>,
    settled_at: &str,
    changes: &mut Vec<Value>,
) -> Vec<String> {
    let mut settled_refs = Vec::new();
    let outcome = build_terminal_delegation_outcome("closed", None, None);
    for d in load_all_delegations(records) {
        let Some(tcid) = d["targetConversationId"].as_str() else {
            continue;
        };
        if !closing_ids.contains(tcid) {
            continue;
        }
        if !is_delegation_unsettled(d["status"].as_str().unwrap_or_default()) {
            continue;
        }
        let Some(dref) = d["delegationRef"].as_str() else {
            continue;
        };
        if already_settled.contains(dref) {
            continue;
        }
        settled_refs.push(dref.to_owned());
        let upd = settle_delegation_record(&d, "closed", outcome.clone(), None, settled_at);
        changes.push(delegation_change(upd));
    }
    settled_refs
}

/// Settle a single unsettled delegation by `delegationRef` into `"cancelled"` (when its queued
/// `pending-directive` is reclaimed by `cancel` or `interrupt(reclaimQueuedInputs: true)`).
pub(crate) fn cancel_delegation_by_ref_locked(
    records: &BTreeMap<String, Value>,
    dref: &str,
    settled_at: &str,
    changes: &mut Vec<Value>,
) -> bool {
    let Some(d) = records
        .get(&delegation_key(dref))
        .filter(|v| v.is_object())
    else {
        return false;
    };
    if !is_delegation_unsettled(d["status"].as_str().unwrap_or_default()) {
        return false;
    }
    let outcome = build_terminal_delegation_outcome(
        "cancelled",
        Some(&json!({"code": "cancelled"})),
        None,
    );
    let upd = settle_delegation_record(d, "cancelled", outcome, None, settled_at);
    changes.push(delegation_change(upd));
    true
}
