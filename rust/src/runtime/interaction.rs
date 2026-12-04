//! Layer 5 HITL interaction plane: durable [`InteractionChannel`], `ask_user` argument parsing
//! and timeout receipts, and tool approval gate evaluation (`Tool > Profile > Never`).

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use serde_json::{Value, json};
use tokio::sync::{broadcast, watch};

use crate::definitions::{
    ApprovalDecision, ApprovalEvaluationContext, ApprovalPolicy, ToolDefinition,
};
use crate::errors::{Error, Result};
use crate::records::interaction::{interaction_change, interaction_key, load_interactions};
use crate::runtime::host::{SessionCore, SessionState};
pub(crate) use crate::runtime::tools::builtin_catalog::ASK_USER_TOOL_NAME;
use crate::util::ids::new_ref;
use crate::util::time::{Timer, call_later, deadline_after, expired, now, remaining};

// ==================== Approval Gate ====================

pub(crate) enum ApprovalOutcome {
    Allow,
    Deny {
        reason: String,
    },
    RequireApproval {
        summary: String,
        metadata: Option<Value>,
    },
}

pub(crate) async fn evaluate_tool_approval(
    tool_def: &ToolDefinition,
    prepared_args: &Value,
    ctx: ApprovalEvaluationContext,
    profile_policy: Option<&ApprovalPolicy>,
) -> ApprovalOutcome {
    let policy = tool_def.approval_policy.as_ref().or(profile_policy);
    match policy {
        None | Some(ApprovalPolicy::Never) => ApprovalOutcome::Allow,
        Some(ApprovalPolicy::Always) => ApprovalOutcome::RequireApproval {
            summary: format!("Approve call to tool '{}'", tool_def.name),
            metadata: None,
        },
        Some(ApprovalPolicy::Dynamic(func)) => match func(prepared_args.clone(), ctx).await {
            ApprovalDecision::Allow => ApprovalOutcome::Allow,
            ApprovalDecision::Deny { reason } => ApprovalOutcome::Deny {
                reason: reason
                    .unwrap_or_else(|| "Tool execution denied by approval policy.".to_owned()),
            },
            ApprovalDecision::RequireApproval { summary, metadata } => {
                ApprovalOutcome::RequireApproval {
                    summary: summary
                        .unwrap_or_else(|| format!("Approve call to tool '{}'", tool_def.name)),
                    metadata,
                }
            }
        },
    }
}

pub(crate) fn approval_denied_receipt(reason: Option<&str>) -> String {
    json!({
        "error": {
            "code": "approval-denied",
            "message": reason.unwrap_or("Tool execution was denied.")
        }
    })
    .to_string()
}

pub(crate) fn approval_timeout_receipt() -> String {
    json!({
        "error": {
            "code": "approval-timed-out",
            "message": "Tool approval request timed out and was denied (fail-closed)."
        }
    })
    .to_string()
}

// ==================== ask_user Parsing & Receipts ====================

pub(crate) fn parse_ask_user_arguments(raw: &Value) -> Result<Value> {
    let obj = raw
        .as_object()
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let q = obj
        .get("question")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let mut out = json!({"question": q});
    if let Some(opts) = obj.get("options").filter(|v| !v.is_null()) {
        let arr = opts
            .as_array()
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        if arr
            .iter()
            .any(|v| v.as_str().is_none_or(|s| s.is_empty()))
        {
            return Err(Error::new("invalid-arguments", 400));
        }
        out["options"] = Value::Array(arr.clone());
    }
    if let Some(ms) = obj.get("multiSelect").filter(|v| !v.is_null()) {
        if !ms.is_boolean() {
            return Err(Error::new("invalid-arguments", 400));
        }
        out["multiSelect"] = ms.clone();
    }
    if let Some(t) = obj.get("timeoutMs").filter(|v| !v.is_null()) {
        if t.as_u64().is_none_or(|v| v < 1) {
            return Err(Error::new("invalid-arguments", 400));
        }
        out["timeoutMs"] = t.clone();
    }
    if let Some(rs) = obj.get("responseSchema").filter(|v| !v.is_null()) {
        if !rs.is_object() {
            return Err(Error::new("invalid-arguments", 400));
        }
        out["responseSchema"] = rs.clone();
    }
    Ok(out)
}

pub(crate) fn ask_user_timeout_receipt() -> (String, bool, Value) {
    let payload = json!({
        "status": "timed_out",
        "notice": "The user did not respond before the ask_user timeout expired. Proceed using conservative reasonable defaults or summarize any remaining open items clearly."
    });
    (payload.to_string(), false, payload)
}

pub(crate) fn ask_user_fail_timeout_receipt() -> (String, bool, Value) {
    let payload = json!({
        "error": {
            "code": "ask-user-timed-out",
            "message": "The user did not respond before ask_user timed out."
        }
    });
    (payload.to_string(), true, payload)
}

// ==================== Durable InteractionChannel ====================

pub type InteractionCallbackFn = Arc<dyn Fn(Value) + Send + Sync>;

/// Replayable async subscription over all interaction lifecycle transitions.
pub struct InteractionSubscription {
    replay: VecDeque<Value>,
    replayed_pending_ids: HashSet<String>,
    rx: broadcast::Receiver<Value>,
}

impl InteractionSubscription {
    /// Receive the next interaction event (replayed pending events first, then live updates).
    pub async fn next(&mut self) -> Option<Value> {
        if let Some(item) = self.replay.pop_front() {
            return Some(item);
        }
        loop {
            match self.rx.recv().await {
                Ok(ev) => {
                    // P1-6: Deduplicate a pending event that was already emitted via replay_pending.
                    if ev["status"].as_str() == Some("pending")
                        && let Some(iid) = ev["interactionId"].as_str()
                        && self.replayed_pending_ids.remove(iid)
                    {
                        continue;
                    }
                    return Some(ev);
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }
}

struct PendingWaiter {
    tx: watch::Sender<Option<Value>>,
    rx: watch::Receiver<Option<Value>>,
}

struct ChannelInner {
    waiters: HashMap<String, PendingWaiter>,
    timers: HashMap<String, Timer>,
    tx: Option<broadcast::Sender<Value>>,
}

/// Persistent pending-reply HITL queue with atomic commits, bounded timers, and replayable subscribe.
pub struct InteractionChannel {
    core: OnceLock<Weak<SessionCore>>,
    self_weak: OnceLock<Weak<Self>>,
    on_interaction: Option<InteractionCallbackFn>,
    inner: Mutex<ChannelInner>,
}

impl InteractionChannel {
    pub(crate) fn new(on_interaction: Option<InteractionCallbackFn>) -> Arc<Self> {
        let (tx, _) = broadcast::channel(256);
        let ch = Arc::new(Self {
            core: OnceLock::new(),
            self_weak: OnceLock::new(),
            on_interaction,
            inner: Mutex::new(ChannelInner {
                waiters: HashMap::new(),
                timers: HashMap::new(),
                tx: Some(tx),
            }),
        });
        let _ = ch.self_weak.set(Arc::downgrade(&ch));
        ch
    }

    pub(crate) fn bind_core(&self, core: Weak<SessionCore>) {
        let _ = self.core.set(core);
    }

    fn core(&self) -> Result<Arc<SessionCore>> {
        self.core
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| Error::new("session-closed", 503))
    }

    /// Pure idempotent read of all currently pending interactions.
    pub fn list_pending(&self, conversation_id: Option<&str>) -> Result<Vec<Value>> {
        let core = self.core()?;
        core.with_state(|st| {
            Ok(load_interactions(
                st.journal.working_set(),
                conversation_id,
                Some("pending"),
            ))
        })
    }

    /// Read all interactions (pending + settled), optionally filtered by conversation.
    pub fn list_all(&self, conversation_id: Option<&str>) -> Result<Vec<Value>> {
        let core = self.core()?;
        core.with_state(|st| st.journal.load_all_interactions(conversation_id))
    }

    /// Fetch a single interaction record by ID.
    pub fn get(&self, interaction_id: &str) -> Result<Option<Value>> {
        let core = self.core()?;
        core.with_state(|st| {
            Ok(st
                .journal
                .get_record(&interaction_key(interaction_id))?
                .filter(|v| v.is_object()))
        })
    }

    /// Subscribe to ALL interaction transitions (`pending`, `resolved`, `expired`, `cancelled`).
    pub fn subscribe(&self, replay_pending: bool) -> Result<InteractionSubscription> {
        let core = self.core()?;
        core.with_state(|_| Ok(()))?;
        // P1-6: Subscribe BEFORE listing pending so concurrent create_pending calls are NEVER missed!
        let rx = {
            let g = self.inner.lock().unwrap();
            if let Some(ref tx) = g.tx {
                tx.subscribe()
            } else {
                let (tx, rx) = broadcast::channel(1);
                drop(tx);
                rx
            }
        };
        let (replay, replayed_pending_ids) = if replay_pending {
            let items = self.list_pending(None)?;
            let ids: HashSet<String> = items
                .iter()
                .filter_map(|v| v["interactionId"].as_str().map(str::to_owned))
                .collect();
            (VecDeque::from(items), ids)
        } else {
            (VecDeque::new(), HashSet::new())
        };
        Ok(InteractionSubscription {
            replay,
            replayed_pending_ids,
            rx,
        })
    }

    fn broadcast(&self, rec: &Value, is_new_pending: bool) {
        if is_new_pending && let Some(ref cb) = self.on_interaction {
            cb(rec.clone());
        }
        let tx_opt = self.inner.lock().unwrap().tx.clone();
        if let Some(tx) = tx_opt {
            let _ = tx.send(rec.clone());
        }
    }

    fn arm_timer(&self, interaction_id: String, expires_at: &str) {
        let delay = remaining(expires_at);
        let iid_wake = interaction_id.clone();
        let ch_weak = self.self_weak.get().cloned().unwrap_or_default();
        // P2-6: Capture runtime Handle at arm time so custom non-Tokio clocks never panic!
        let rt_handle = tokio::runtime::Handle::try_current().ok();
        let timer = call_later(delay, move || {
            if let Some(ch) = ch_weak.upgrade()
                && let Some(ref h) = rt_handle
            {
                let iid = iid_wake.clone();
                h.spawn(async move {
                    ch.expire_interaction(&iid).await;
                });
            }
        });
        let old = self.inner.lock().unwrap().timers.insert(interaction_id, timer);
        if let Some(t) = old {
            t.cancel();
        }
    }

    /// P2-5 / R2-P1-6: Atomically cancel a pending interaction OR return its already-settled
    /// record (`resolved`/`expired`/`cancelled`) so a concurrent `200 OK` resolve is NEVER dropped!
    pub(crate) fn cancel_one(&self, interaction_id: &str, reason: &str) -> Result<Option<Value>> {
        let core = self.core()?;
        let mut newly_cancelled = false;
        let rec_opt = core.with_state(|st| -> Result<Option<Value>> {
            let Some(existing) = st
                .journal
                .get_record(&interaction_key(interaction_id))?
                .filter(|v| v.is_object())
            else {
                return Ok(None);
            };
            if existing["status"].as_str() != Some("pending") {
                return Ok(Some(existing));
            }
            let mut rec = existing;
            rec["status"] = json!("cancelled");
            rec["cancelReason"] = json!(reason);
            rec["settledAt"] = json!(now());
            st.commit_changes(&[interaction_change(rec.clone())])?;
            self.settle_in_memory(&rec);
            newly_cancelled = true;
            Ok(Some(rec))
        })?;
        if newly_cancelled && let Some(ref rec) = rec_opt {
            self.broadcast(rec, false);
            core.notify_state_change();
        }
        Ok(rec_opt)
    }

    /// Wake in-memory waiters and cancel timers for interactions already committed as settled.
    pub(crate) fn notify_settled_batch(&self, records: &[Value]) {
        self.finalize_settled_records(records);
    }

    /// Atomically commit `interaction:<id>` + extra changes BEFORE broadcasting (P0-11!).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_pending(
        &self,
        core: &Arc<SessionCore>,
        conversation_id: &str,
        turn_id: &str,
        call_ref: &str,
        kind: &str,
        payload: Value,
        timeout_ms: u64,
        timeout_behavior: &str,
        build_extra_changes: impl FnOnce(&str, &SessionState) -> Vec<Value>,
    ) -> Result<(Value, watch::Receiver<Option<Value>>)> {
        let iid = new_ref();
        let created_at = now();
        let expires_at = deadline_after(timeout_ms);
        let record = json!({
            "interactionId": iid,
            "sessionId": core.session_id(),
            "conversationId": conversation_id,
            "turnId": turn_id,
            "callRef": call_ref,
            "kind": kind,
            "status": "pending",
            "payload": payload,
            "timeoutBehavior": timeout_behavior,
            "createdAt": created_at,
            "expiresAt": expires_at,
        });
        let (tx, rx) = watch::channel(None);

        core.with_state(|st| -> Result<()> {
            if st.is_conversation_closed_or_closing(conversation_id) {
                return Err(Error::new("conversation-closed", 409)
                    .with_details(json!({"conversationId": conversation_id})));
            }
            let mut changes = vec![interaction_change(record.clone())];
            changes.extend(build_extra_changes(&iid, st));
            st.commit_changes(&changes)?;
            self.inner.lock().unwrap().waiters.insert(
                iid.clone(),
                PendingWaiter {
                    tx,
                    rx: rx.clone(),
                },
            );
            self.arm_timer(iid.clone(), &expires_at);
            Ok(())
        })?;

        // Notify AFTER commit is durable AND waiter/timer are registered (allows synchronous resolve inside callback!)
        self.broadcast(&record, true);
        core.notify_state_change();
        Ok((record, rx))
    }

    /// Resolve a pending interaction durably; idempotent on exact replay, 409 on conflict/settled.
    pub async fn resolve(&self, interaction_id: &str, resolution: Value) -> Result<Value> {
        if !resolution.is_object() {
            return Err(Error::new("invalid-resolution", 400));
        }
        let core = self.core()?;
        let mut expired_to_broadcast: Option<Value> = None;

        let commit_res = core.with_state(|st| -> Result<(Value, bool)> {
            let existing = st
                .journal
                .get_record(&interaction_key(interaction_id))?
                .filter(|v| v.is_object())
                .ok_or_else(|| {
                    Error::new("interaction-not-found", 404)
                        .with_details(json!({"interactionId": interaction_id}))
                })?;

            let status = existing["status"].as_str().unwrap_or_default();
            if status == "resolved" {
                if existing.get("resolution") == Some(&resolution) {
                    return Ok((existing, false));
                }
                return Err(Error::new("interaction-already-settled", 409).with_details(
                    json!({"interactionId": interaction_id, "status": "resolved"}),
                ));
            }
            if status != "pending" {
                return Err(Error::new("interaction-already-settled", 409).with_details(
                    json!({"interactionId": interaction_id, "status": status}),
                ));
            }
            if let Some(cid) = existing["conversationId"].as_str()
                && st.is_conversation_closed_or_closing(cid)
            {
                return Err(Error::new("conversation-closed", 409)
                    .with_details(json!({"conversationId": cid, "interactionId": interaction_id})));
            }

            // Check offline/clock expiry before accepting a late resolve!
            if expired(existing["expiresAt"].as_str()) {
                let mut exp_rec = existing.clone();
                exp_rec["status"] = json!("expired");
                exp_rec["settledAt"] = json!(now());
                st.commit_changes(&[interaction_change(exp_rec.clone())])?;
                self.settle_in_memory(&exp_rec);
                expired_to_broadcast = Some(exp_rec);
                return Err(Error::new("interaction-already-settled", 409).with_details(
                    json!({"interactionId": interaction_id, "status": "expired"}),
                ));
            }

            if existing["kind"].as_str() == Some("tool_approval")
                && !resolution["approved"].is_boolean()
            {
                return Err(
                    Error::new("invalid-resolution", 400).with_details(json!({"field": "approved"}))
                );
            }

            let mut resolved_rec = existing;
            resolved_rec["status"] = json!("resolved");
            resolved_rec["resolution"] = resolution;
            resolved_rec["settledAt"] = json!(now());
            st.commit_changes(&[interaction_change(resolved_rec.clone())])?;
            self.settle_in_memory(&resolved_rec);
            Ok((resolved_rec, true))
        });

        // P2-6: Broadcast inline expiry outside the commit lock so subscribers never miss it!
        if let Some(exp_rec) = expired_to_broadcast {
            self.broadcast(&exp_rec, false);
            core.notify_state_change();
        }

        let (rec, changed) = commit_res?;
        if changed {
            self.broadcast(&rec, false);
            core.notify_state_change();
        }
        Ok(rec)
    }

    pub(crate) async fn expire_interaction(&self, interaction_id: &str) {
        let Ok(core) = self.core() else {
            return;
        };
        let rec_opt = core
            .with_state(|st| -> Result<Option<Value>> {
                let Some(existing) = st
                    .journal
                    .get_record(&interaction_key(interaction_id))?
                    .filter(|v| v.is_object())
                else {
                    return Ok(None);
                };
                if existing["status"].as_str() != Some("pending") {
                    return Ok(None);
                }
                if existing["conversationId"]
                    .as_str()
                    .is_some_and(|cid| st.is_conversation_closed_or_closing(cid))
                {
                    return Ok(None);
                }
                if !expired(existing["expiresAt"].as_str()) {
                    if let Some(exp) = existing["expiresAt"].as_str() {
                        self.arm_timer(interaction_id.to_owned(), exp);
                    }
                    return Ok(None);
                }
                let mut exp_rec = existing;
                exp_rec["status"] = json!("expired");
                exp_rec["settledAt"] = json!(now());
                st.commit_changes(&[interaction_change(exp_rec.clone())])?;
                self.settle_in_memory(&exp_rec);
                Ok(Some(exp_rec))
            })
            .ok()
            .flatten();

        if let Some(rec) = rec_opt {
            self.broadcast(&rec, false);
            core.notify_state_change();
        }
    }

    fn settle_in_memory(&self, rec: &Value) {
        let iid = rec["interactionId"].as_str().unwrap_or_default();
        let (timer, waiter) = {
            let mut g = self.inner.lock().unwrap();
            (g.timers.remove(iid), g.waiters.remove(iid))
        };
        if let Some(t) = timer {
            t.cancel();
        }
        if let Some(w) = waiter {
            let _ = w.tx.send(Some(rec.clone()));
        }
    }

    /// Build journal changes to cancel all pending interactions of `conversation_id` in ONE atomic batch (P1-12!).
    pub(crate) fn build_cancel_changes_for_conversation_locked(
        records: &BTreeMap<String, Value>,
        conversation_id: &str,
    ) -> (Vec<Value>, Vec<Value>) {
        let pending = load_interactions(records, Some(conversation_id), Some("pending"));
        let mut changes = Vec::with_capacity(pending.len());
        let mut cancelled = Vec::with_capacity(pending.len());
        let stamp = now();
        for mut rec in pending {
            rec["status"] = json!("cancelled");
            rec["settledAt"] = json!(stamp);
            changes.push(interaction_change(rec.clone()));
            cancelled.push(rec);
        }
        (changes, cancelled)
    }

    /// Resolve in-memory waiters and broadcast after an atomic cancel/expiry batch commits.
    pub(crate) fn finalize_settled_records(&self, records: &[Value]) {
        for rec in records {
            self.settle_in_memory(rec);
            self.broadcast(rec, false);
        }
    }

    /// Re-arm timer and return live waiter for an unexpired pending interaction during `recover()`.
    pub(crate) fn attach_recovered_pending(&self, rec: &Value) -> watch::Receiver<Option<Value>> {
        let iid = rec["interactionId"].as_str().unwrap_or_default().to_owned();
        let rx = {
            let mut g = self.inner.lock().unwrap();
            if let Some(existing) = g.waiters.get(&iid) {
                return existing.rx.clone();
            }
            let (tx, rx) = watch::channel(None);
            g.waiters.insert(
                iid.clone(),
                PendingWaiter {
                    tx,
                    rx: rx.clone(),
                },
            );
            rx
        };
        if let Some(exp) = rec["expiresAt"].as_str() {
            self.arm_timer(iid, exp);
        }
        rx
    }

    pub(crate) fn close(&self) {
        let (timers, waiters) = {
            let mut g = self.inner.lock().unwrap();
            g.tx.take();
            (
                g.timers.drain().map(|(_, t)| t).collect::<Vec<_>>(),
                g.waiters.drain().map(|(_, w)| w).collect::<Vec<_>>(),
            )
        };
        for t in timers {
            t.cancel();
        }
        drop(waiters);
    }
}
