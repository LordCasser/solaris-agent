//! Lean ConversationTurnDriver orchestrator uniting BoundaryCommit, Sampling, Tool Dispatch,
//! CompletionGate, and Recovery across the 11-phase execution loop.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::sync::{Notify, watch};

use crate::definitions::{BoxFuture, ConversationConfigurePatch, SettleCandidate, ToolDefinition};
use crate::errors::{Error, Result};
use crate::llm::transport_diagnostics::public_diagnostics;
use crate::records::attempt::{attempt_change, attempt_key};
use crate::records::conversation::{
    conversation_change, message_change, turn_change, turn_key,
};
use crate::records::delegation::{
    build_completed_delegation_outcome, build_terminal_delegation_outcome,
};
use crate::records::partial_output::{PartialOutputBuffer, TurnPartialOutputDraft};
use crate::records::runtime_event::materialize_staged_events_into_changes;
use crate::runtime::collaboration::inbox::has_wakeable_inbox;
use crate::runtime::collaboration::settlement::{
    settle_delegations_for_target_turn_locked, settle_delegations_on_close_locked,
};
use crate::runtime::collaboration::wait_graph::DependencyWaitGraph;
use crate::runtime::execution::boundary::BoundaryAction;
use crate::runtime::execution::compaction::ConversationCompactor;
use crate::runtime::execution::quotas::TurnQuotaTracker;
use crate::runtime::execution::sampling::StepSamplingOutcome;
use crate::runtime::host::{SessionCore, SessionState};
use crate::runtime::interaction::InteractionChannel;
use crate::runtime::scheduler::scheduling_turn::SchedulingTurn;
use crate::runtime::tools::evidence::load_evidence_value;
use crate::runtime::tools::records::{call_change, error_content};
use crate::runtime::tools::submit_turn_output::SUBMIT_TURN_OUTPUT_NAME;
use crate::surface::HostSurfaceSnapshot;
use crate::util::time::now;

pub(crate) use crate::runtime::execution::boundary::apply_binding_behaviors;

/// Layer 4 -> Layer 5 coordinator callback boundary implemented by `crate::session::Session`.
///
/// Keeps Layer 4 `runtime/execution` strictly free of `crate::session::*` imports while
/// allowing the turn driver and recovery path to coordinate sibling conversations, HITL
/// channels, single-flight compaction, and follow-up draining.
pub(crate) trait ExecutionHost: Send + Sync {
    fn core(&self) -> &Arc<SessionCore>;
    fn interactions(&self) -> &InteractionChannel;
    fn compactor(&self) -> &ConversationCompactor;
    fn wait_graph(&self) -> &DependencyWaitGraph;
    fn driver_for(&self, cid: &str) -> Arc<ConversationTurnDriver>;
    fn driver_if_exists(&self, cid: &str) -> Option<Arc<ConversationTurnDriver>>;
    fn live_running_cids(&self) -> HashSet<String>;
    fn schedule_post_turn_drain(&self, cid: &str);
    fn drain_one_follow_up(&self, cid: String) -> BoxFuture<()>;
    #[allow(clippy::too_many_arguments)]
    fn spawn_child(
        &self,
        parent_cid: String,
        parent_turn_id: String,
        call_ref: String,
        args: Value,
        call_cancel: watch::Receiver<bool>,
        batch_abort: watch::Receiver<bool>,
    ) -> BoxFuture<Result<Value>>;
    fn delegate_conversation(
        &self,
        caller_cid: String,
        caller_turn_id: String,
        call_ref: String,
        args: Value,
    ) -> BoxFuture<Result<Value>>;
    fn cancel_conversation(
        &self,
        caller_id: Option<String>,
        cid: String,
        cascade_children: bool,
        request_id: Option<String>,
    ) -> BoxFuture<Result<Value>>;
    fn terminate_conversation(&self, caller_id: String, cid: String) -> BoxFuture<Result<Value>>;
    fn configure_conversation(
        &self,
        caller_id: String,
        cid: String,
        patch: ConversationConfigurePatch,
    ) -> BoxFuture<Result<Value>>;
    fn resolve_observe_targets(&self, caller_id: &str, requested: Option<&[String]>)
        -> Vec<String>;
    fn snapshot_observe_item(&self, caller_id: &str, cid: &str) -> Option<Value>;
    fn wake_peer_locked(&self, st: &mut SessionState, target_id: &str, mode: &str) -> bool;
}

pub(crate) struct SteerEntry {
    pub request_id: String,
    pub behaviors: Vec<Value>,
    pub has_message: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct InterruptEntry {
    pub request_id: String,
    pub behaviors: Vec<Value>,
    pub cancel_running_tools: bool,
}

/// Deferred side-effect payload staged inside `Session::with_state` and fired AFTER the commit lock
/// is released so `TurnScheduler::cancel_all_live()` callbacks cannot re-enter `Session::with_state` (R3-P0-1).
pub(crate) struct StagedInterrupt {
    cancel_tools: bool,
    abort_model: Option<tokio::task::AbortHandle>,
    batch_tx: Option<watch::Sender<bool>>,
    sched: Option<Arc<SchedulingTurn>>,
}

pub(crate) struct RecoveredPendingCall {
    pub call: Value,
    pub interaction: Value,
    pub settled_rx: watch::Receiver<Option<Value>>,
}

pub(in crate::runtime::execution) enum GateOutcome {
    SettledOrPaused,
    BoundaryPreempted(SettleCandidate),
    ContinueSampling,
}

pub(in crate::runtime::execution) struct DriverMutable {
    pub(in crate::runtime::execution) phase: String,
    pub(in crate::runtime::execution) turn_task: Option<tokio::task::JoinHandle<()>>,
    pub(in crate::runtime::execution) active_pinned_core: Option<Arc<HostSurfaceSnapshot>>,
    pub(in crate::runtime::execution) active_model_abort: Option<tokio::task::AbortHandle>,
    pub(in crate::runtime::execution) active_partial_buf:
        Option<(String, Arc<Mutex<PartialOutputBuffer>>)>,
    pub(in crate::runtime::execution) cancelled_partial_output:
        Option<(String, TurnPartialOutputDraft)>,
    pub(in crate::runtime::execution) scheduling_turn: Option<Arc<SchedulingTurn>>,
    pub(in crate::runtime::execution) batch_abort_tx: Option<watch::Sender<bool>>,
    pub(in crate::runtime::execution) steer_queue: Vec<SteerEntry>,
    pub(in crate::runtime::execution) interrupt_queue: Vec<InterruptEntry>,
    pub(in crate::runtime::execution) accepted_contract_output: Option<Value>,
    pub(in crate::runtime::execution) pending_settle_candidate: Option<SettleCandidate>,
    pub(in crate::runtime::execution) seen_failed_call_refs: HashSet<String>,
    pub(in crate::runtime::execution) settle_bounce_count: usize,
    pub(in crate::runtime::execution) clean_board_reminded_rev: Option<u64>,
}

/// RAII guard guaranteeing `non_ack_refs` cleanup and `done_tx` resolution even on abort/panic (P0-2!).
pub(in crate::runtime::execution) struct CallDoneGuard {
    call_ref: String,
    non_ack_refs: Arc<Mutex<HashSet<String>>>,
    done_tx: watch::Sender<bool>,
    handed_off: bool,
}

impl CallDoneGuard {
    pub(in crate::runtime::execution) fn new(
        call_ref: String,
        non_ack_refs: Arc<Mutex<HashSet<String>>>,
        done_tx: watch::Sender<bool>,
    ) -> Self {
        Self {
            call_ref,
            non_ack_refs,
            done_tx,
            handed_off: false,
        }
    }

    pub(in crate::runtime::execution) fn hand_off(&mut self) {
        self.handed_off = true;
    }
}

impl Drop for CallDoneGuard {
    fn drop(&mut self) {
        if !self.handed_off {
            self.non_ack_refs.lock().unwrap().remove(&self.call_ref);
            let _ = self.done_tx.send(true);
        }
    }
}

pub(in crate::runtime::execution) struct SuspendPhaseGuard {
    driver: Arc<ConversationTurnDriver>,
}

impl Drop for SuspendPhaseGuard {
    fn drop(&mut self) {
        self.driver
            .active_suspend_count
            .fetch_sub(1, Ordering::SeqCst);
    }
}

pub(in crate::runtime::execution) enum DispatchCheckResult {
    Allowed(ToolDefinition),
    Disabled,
    Changed,
}

#[derive(Clone)]
pub(in crate::runtime::execution) struct BatchEntry {
    pub(in crate::runtime::execution) call_ref: String,
    pub(in crate::runtime::execution) call_id: String,
    pub(in crate::runtime::execution) name: String,
    pub(in crate::runtime::execution) raw_arguments: String,
    pub(in crate::runtime::execution) persisted_raw_arguments: Option<Value>,
    pub(in crate::runtime::execution) is_oversized: bool,
    pub(in crate::runtime::execution) def: Option<ToolDefinition>,
    /// Copied strictly from `FrozenRequest.toolFingerprints[call.name]` at `BatchAdmit`.
    pub(in crate::runtime::execution) tool_fingerprint: Option<String>,
    /// Persisted `"replay"` classification (`"safe"` | `"unsafe"`) locked at admission/dispatch.
    pub(in crate::runtime::execution) replay: &'static str,
}

#[derive(Clone)]
pub(in crate::runtime::execution) struct TerminalReceipt {
    pub(in crate::runtime::execution) content: String,
    pub(in crate::runtime::execution) parts: Option<Vec<Value>>,
    pub(in crate::runtime::execution) is_error: bool,
}

/// Drives one conversation's active Turn through all 11 ReActLoop phases.
pub(crate) struct ConversationTurnDriver {
    pub(in crate::runtime::execution) core: Arc<SessionCore>,
    pub(in crate::runtime::execution) host: Arc<dyn ExecutionHost>,
    pub(in crate::runtime::execution) cid: String,
    pub(in crate::runtime::execution) quota_tracker: TurnQuotaTracker,
    pub(in crate::runtime::execution) running: AtomicBool,
    pub(in crate::runtime::execution) in_delegation_gate_wait: AtomicBool,
    pub(in crate::runtime::execution) active_suspend_count: AtomicUsize,
    pub(in crate::runtime::execution) cancel_tx: watch::Sender<bool>,
    pub(in crate::runtime::execution) cancel_rx: watch::Receiver<bool>,
    pub(in crate::runtime::execution) interrupt_tx: watch::Sender<bool>,
    pub(in crate::runtime::execution) interrupt_rx: watch::Receiver<bool>,
    pub(in crate::runtime::execution) done_notify: Arc<Notify>,
    pub(in crate::runtime::execution) abort_lock: tokio::sync::Mutex<()>,
    pub(in crate::runtime::execution) state: Mutex<DriverMutable>,
}

impl ConversationTurnDriver {
    pub(crate) fn new(
        core: Arc<SessionCore>,
        host: Arc<dyn ExecutionHost>,
        cid: String,
    ) -> Arc<Self> {
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (interrupt_tx, interrupt_rx) = watch::channel(false);
        Arc::new(Self {
            core,
            host,
            cid,
            quota_tracker: TurnQuotaTracker::new(),
            running: AtomicBool::new(false),
            in_delegation_gate_wait: AtomicBool::new(false),
            active_suspend_count: AtomicUsize::new(0),
            cancel_tx,
            cancel_rx,
            interrupt_tx,
            interrupt_rx,
            done_notify: Arc::new(Notify::new()),
            abort_lock: tokio::sync::Mutex::new(()),
            state: Mutex::new(DriverMutable {
                phase: "Idle".to_owned(),
                turn_task: None,
                active_pinned_core: None,
                active_model_abort: None,
                active_partial_buf: None,
                cancelled_partial_output: None,
                scheduling_turn: None,
                batch_abort_tx: None,
                steer_queue: Vec::new(),
                interrupt_queue: Vec::new(),
                accepted_contract_output: None,
                pending_settle_candidate: None,
                seen_failed_call_refs: HashSet::new(),
                settle_bounce_count: 0,
                clean_board_reminded_rev: None,
            }),
        })
    }

    /// Single atomic pre-dispatch re-check guarding all 3 dispatch points (design.md §6.3):
    /// 1) before approval evaluation, 2) inside commit lock before `dispatchStarted = true`,
    /// 3) inside commit lock on recovered pending approval resumption.
    pub(crate) fn active_pinned_core(&self) -> Option<Arc<HostSurfaceSnapshot>> {
        self.state.lock().unwrap().active_pinned_core.clone()
    }

    pub(in crate::runtime::execution) fn finish_active_partial_buf_for_cancel(
        &self,
        turn_id: &str,
        partial_buf: &Arc<Mutex<PartialOutputBuffer>>,
    ) {
        let draft = partial_buf
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .finalize();
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        g.active_partial_buf = None;
        g.cancelled_partial_output = draft.map(|d| (turn_id.to_owned(), d));
    }

    pub(in crate::runtime::execution) fn clear_active_and_cancelled_partial_output(&self) {
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        g.active_partial_buf = None;
        g.cancelled_partial_output = None;
    }

    pub(crate) fn take_cancelled_partial_output(
        &self,
        turn_id: &str,
    ) -> Option<TurnPartialOutputDraft> {
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match g.cancelled_partial_output.as_ref() {
            Some((tid, _)) if tid == turn_id => g.cancelled_partial_output.take().map(|(_, d)| d),
            _ => None,
        }
    }

    pub(crate) fn clear_cancelled_partial_output(&self) {
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        g.cancelled_partial_output = None;
    }

    pub(crate) fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    pub(crate) fn is_in_delegation_gate_wait(&self) -> bool {
        self.in_delegation_gate_wait.load(Ordering::SeqCst)
    }

    pub(crate) fn phase(&self) -> String {
        self.state.lock().unwrap().phase.clone()
    }

    pub(in crate::runtime::execution) fn set_phase(&self, p: &str) {
        let changed = {
            let mut g = self.state.lock().unwrap();
            if g.phase == p {
                false
            } else {
                g.phase = p.to_owned();
                true
            }
        };
        if changed && !matches!(p, "Idle" | "Paused" | "Closed") {
            self.core.emit_watch(json!({
                "type": "conversation_state",
                "conversationId": self.cid,
                "lifecycle": "active",
                "phase": p,
            }));
        }
    }

    pub(crate) fn done_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.done_notify)
    }

    /// P0-6: Await any in-flight turn task's post-loop cleanup before launching a resumed turn.
    pub(crate) async fn wait_until_stopped(&self) {
        loop {
            let notified = self.done_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.is_running() {
                return;
            }
            notified.await;
        }
    }

    pub(in crate::runtime::execution) fn enter_suspend_phase(self: &Arc<Self>) -> SuspendPhaseGuard {
        self.active_suspend_count.fetch_add(1, Ordering::SeqCst);
        self.set_phase("SuspendedWait");
        SuspendPhaseGuard {
            driver: Arc::clone(self),
        }
    }

    pub(crate) fn notify_boundary(&self) {
        let sched = self.state.lock().unwrap().scheduling_turn.clone();
        if let Some(st) = sched {
            st.notify();
        }
        self.core.notify_state_change();
    }

    /// Remove already-absorbed durable directives from the driver's in-memory `steer_queue`
    /// and `interrupt_queue` (clearing `interrupt_tx` when `interrupt_queue` becomes empty).
    /// Must only be called after the durable commit succeeds while holding `Session.state` ->
    /// `Session.drivers` (preserving `Session.state -> Session.drivers -> Driver.state` lock order).
    pub(crate) fn prune_absorbed_locked(&self, absorbed_ids: &HashSet<String>) {
        if absorbed_ids.is_empty() {
            return;
        }
        let mut g = self.state.lock().unwrap();
        g.steer_queue.retain(|e| !absorbed_ids.contains(&e.request_id));
        g.interrupt_queue
            .retain(|e| !absorbed_ids.contains(&e.request_id));
        if g.interrupt_queue.is_empty() {
            let _ = self.interrupt_tx.send(false);
        }
    }

    #[cfg(test)]
    pub(crate) fn debug_pending_queues(&self) -> (usize, usize, bool) {
        let g = self.state.lock().unwrap();
        (
            g.steer_queue.len(),
            g.interrupt_queue.len(),
            *self.interrupt_rx.borrow(),
        )
    }

    pub(crate) fn has_external_boundary(&self) -> bool {
        if *self.cancel_rx.borrow() {
            return true;
        }
        {
            let g = self.state.lock().unwrap();
            if !g.steer_queue.is_empty() || !g.interrupt_queue.is_empty() {
                return true;
            }
        }
        self.core
            .with_state(|st| Ok(has_wakeable_inbox(st.journal.working_set(), &self.cid)))
            .unwrap_or(false)
    }

    /// P1-6: Config-only steer MUST NOT wake `conversation_observe(wait=True)`.
    pub(crate) fn has_interruptive_boundary(&self) -> bool {
        if *self.cancel_rx.borrow() {
            return true;
        }
        let g = self.state.lock().unwrap();
        if !g.interrupt_queue.is_empty() {
            return true;
        }
        g.steer_queue.iter().any(|s| s.has_message)
    }

    /// `wait_for_round` preemption predicate: interruptive boundaries (`cancel` / `interrupt` /
    /// message-bearing `steer`) OR a wakeable inbox message (NEVER config-only `steer`).
    pub(crate) fn has_interruptive_boundary_or_inbox(&self) -> bool {
        if self.has_interruptive_boundary() {
            return true;
        }
        self.core
            .with_state(|st| Ok(has_wakeable_inbox(st.journal.working_set(), &self.cid)))
            .unwrap_or(false)
    }

    /// Phase 1 (pure in-memory, safe under `Session::with_state`): stage steer into `steer_queue`.
    pub(crate) fn stage_steer_locked(&self, entry: SteerEntry) {
        self.state.lock().unwrap().steer_queue.push(entry);
    }

    /// Phase 1 (pure in-memory, safe under `Session::with_state`): stage interrupt into `interrupt_queue`
    /// and raise `interrupt_tx` WITHOUT invoking any callbacks that might acquire `Session.state` (R3-P0-1).
    pub(crate) fn stage_interrupt_locked(&self, entry: InterruptEntry) -> StagedInterrupt {
        let cancel_tools = entry.cancel_running_tools;
        let mut g = self.state.lock().unwrap();
        g.interrupt_queue.push(entry);
        // P1-2: Signal interrupt_tx UNDER self.state lock so boundary_commit cannot race-clear it!
        let _ = self.interrupt_tx.send(true);
        StagedInterrupt {
            cancel_tools,
            abort_model: g.active_model_abort.clone(),
            batch_tx: g.batch_abort_tx.clone(),
            sched: g.scheduling_turn.clone(),
        }
    }

    /// Phase 2 (MUST be called OUTSIDE `Session::with_state`): fire aborts, cancel live/queued tools
    /// (whose cancel callbacks call `Session::with_state`), and notify boundary waiters (R3-P0-1).
    pub(crate) fn fire_interrupt_signal(&self, sig: StagedInterrupt) {
        if let Some(ah) = sig.abort_model {
            ah.abort();
        }
        if sig.cancel_tools {
            if let Some(btx) = sig.batch_tx {
                let _ = btx.send(true);
            }
            // P1-A: Cancel live running & queued calls WITHOUT closing SchedulingTurn!
            if let Some(st) = sig.sched {
                st.scheduler.cancel_all_live();
            }
        }
        self.notify_boundary();
    }

    /// Stop in-flight model attempt and scheduler for conversation `cancel()` within a bounded window.
    /// Serialized per driver by `abort_lock` so concurrent `cancel`/`close` callers wait until
    /// `sched` and `turn_task` have completely stopped before `running` becomes `false`.
    pub(crate) async fn abort_for_cancel(&self) {
        let _abort_guard = self.abort_lock.lock().await;
        let _ = self.cancel_tx.send(true);
        let _ = self.interrupt_tx.send(true);
        let (abort_model, batch_tx, sched, task) = {
            let mut g = self.state.lock().unwrap();
            (
                g.active_model_abort.take(),
                g.batch_abort_tx.take(),
                g.scheduling_turn.clone(),
                g.turn_task.take(),
            )
        };
        if let Some(btx) = batch_tx {
            let _ = btx.send(true);
        }
        if let Some(ah) = abort_model {
            ah.abort();
        }
        if let Some(st) = sched {
            st.close().await;
        }
        self.notify_boundary();
        if let Some(mut h) = task {
            // P0-4: Bounded wait (300ms), then abort the turn task so close/cancel NEVER hangs!
            if tokio::time::timeout(std::time::Duration::from_millis(300), &mut h)
                .await
                .is_err()
            {
                h.abort();
                let _ = h.await;
            }
        }
        let (late_partial_buf, late_sched) = {
            let mut g = self.state.lock().unwrap();
            g.steer_queue.clear();
            g.interrupt_queue.clear();
            g.active_pinned_core = None;
            g.phase = "Idle".to_owned();
            let late_buf = if g.cancelled_partial_output.is_none() {
                g.active_partial_buf.take()
            } else {
                g.active_partial_buf = None;
                None
            };
            (late_buf, g.scheduling_turn.take())
        };
        if let Some((tid, buf)) = late_partial_buf {
            let draft = buf.lock().unwrap_or_else(|e| e.into_inner()).finalize();
            let mut g = self.state.lock().unwrap();
            if g.cancelled_partial_output.is_none() {
                g.cancelled_partial_output = draft.map(|d| (tid, d));
            }
        }
        if let Some(ls) = late_sched {
            ls.close().await;
        }
        self.running.store(false, Ordering::SeqCst);
        self.done_notify.notify_waiters();
    }

    /// Clear in-memory pending directive queues and reset `interrupt_tx` (used when permanently
    /// closing a conversation so stale queued entries cannot leak across reuse or teardown).
    pub(crate) fn clear_pending_queues_locked(&self) {
        let mut g = self.state.lock().unwrap();
        g.steer_queue.clear();
        g.interrupt_queue.clear();
        let _ = self.interrupt_tx.send(false);
    }

    /// Clear only the in-memory `steer_queue` (used by `interrupt(reclaimQueuedInputs: true)`).
    pub(crate) fn clear_steer_queue_locked(&self) {
        let mut g = self.state.lock().unwrap();
        g.steer_queue.clear();
    }

    pub(crate) fn start_turn(
        self: &Arc<Self>,
        turn_id: String,
        request_id: String,
        fresh_turn: bool,
        recovered_pending_calls: Option<Vec<RecoveredPendingCall>>,
    ) {
        let _ = self.core.with_state(|st| {
            self.start_turn_locked(st, turn_id, request_id, fresh_turn, recovered_pending_calls);
            Ok(())
        });
    }

    /// Linearizable turn launch while `Session.state` is already held (`Session.state -> Driver.state`).
    /// Atomically verifies the conversation is neither `closed` nor in `closing_conversations`,
    /// remains `active`, and `turn_id` is still `running` before setting `running = true` and
    /// spawning the turn task (fixes P0-1 close-vs-start_turn resurrection TOCTOU).
    pub(crate) fn start_turn_locked(
        self: &Arc<Self>,
        st: &mut SessionState,
        turn_id: String,
        request_id: String,
        fresh_turn: bool,
        recovered_pending_calls: Option<Vec<RecoveredPendingCall>>,
    ) -> bool {
        if self.core.is_closing() || st.closed || self.is_running() {
            return false;
        }
        let Some(conv) = st.get_conversation(&self.cid) else {
            return false;
        };
        if st.is_conv_record_closed_or_closing(&self.cid, &conv)
            || conv["lifecycle"].as_str() != Some("active")
        {
            return false;
        }
        let turn_running = st
            .journal
            .working_set()
            .get(&turn_key(&self.cid, &turn_id))
            .is_some_and(|t| t["status"].as_str() == Some("running"));
        if !turn_running {
            return false;
        }

        let _ = self.cancel_tx.send(false);
        let _ = self.interrupt_tx.send(false);
        let rehydrated_candidate = if fresh_turn {
            None
        } else {
            // [P2-1]: When resuming a Paused turn without appending a new user/inbox message, if the tail
            // stored message of this turn is either a succeeded `submit_turn_output` receipt (`contract`)
            // OR an already-committed plain `assistant` reply (`reply`), rehydrate the candidate so the
            // turn re-enters `CompletionGate` directly without duplicate sampling!
            (|| -> Result<Option<SettleCandidate>> {
                let Some(tail) = st.journal.load_last_conversation_message(&self.cid)? else {
                    return Ok(None);
                };
                if tail["turnId"].as_str() != Some(turn_id.as_str()) {
                    return Ok(None);
                }
                if tail["role"].as_str() == Some("tool")
                    && tail["name"].as_str() == Some(SUBMIT_TURN_OUTPUT_NAME)
                    && tail["isError"].as_bool() != Some(true)
                    && let Some(cref) = tail["callRef"].as_str()
                    && let Some(call_rec) = st
                        .journal
                        .get_record(&format!("call:{cref}"))?
                        .filter(|v| v["status"].as_str() == Some("succeeded"))
                    && let Some(ev) = call_rec.get("evidence")
                {
                    return Ok(load_evidence_value(ev, self.core.artifacts_dir())?
                        .map(|output| SettleCandidate::Contract { output }));
                }
                if tail["role"].as_str() == Some("assistant") && tail.get("toolCalls").is_none() {
                    return Ok(Some(SettleCandidate::Reply {
                        text: tail["content"].as_str().unwrap_or_default().to_owned(),
                        model: tail["model"].as_str().unwrap_or_default().to_owned(),
                        response_ref: tail["responseRef"]
                            .as_str()
                            .unwrap_or_default()
                            .to_owned(),
                    }));
                }
                Ok(None)
            })()
            .ok()
            .flatten()
        };
        // Pin immutable `HostSurfaceSnapshot` (including live in-memory `skills`) at Turn Start
        // BEFORE spawning the turn task so concurrent `update_surface` / `SkillLoader::reload`
        // NEVER mutates Layer 3 or `load_skill` mid-turn (KV-cache stability!).
        let pinned_core = self.core.surface_snapshot();
        if fresh_turn {
            self.quota_tracker.reset_for_fresh_turn();
        } else {
            // P1-4: Resuming from Paused MUST preserve Tier 1 counters & settle bounce count!
            self.quota_tracker.resume_clock();
        }

        let drv = Arc::clone(self);
        let tid_run = turn_id.clone();
        let req_run = request_id.clone();
        {
            let mut g = self.state.lock().unwrap();
            g.active_pinned_core = Some(Arc::clone(&pinned_core));
            g.active_partial_buf = None;
            g.cancelled_partial_output = None;
            g.accepted_contract_output = None;
            g.pending_settle_candidate = rehydrated_candidate;
            g.seen_failed_call_refs.clear();
            if fresh_turn {
                g.settle_bounce_count = 0;
                g.clean_board_reminded_rev = None;
            }
            self.running.store(true, Ordering::SeqCst);
            let handle = tokio::spawn(async move {
                drv.run_turn_loop(
                    tid_run.clone(),
                    req_run,
                    recovered_pending_calls,
                    pinned_core,
                )
                .await;
                drv.quota_tracker.pause_clock();
                let sched = {
                    let mut g = drv.state.lock().unwrap();
                    g.active_pinned_core = None;
                    g.active_partial_buf = None;
                    g.scheduling_turn.take()
                };
                if let Some(st) = sched {
                    st.close().await;
                }
                let conv_closed_or_closing = drv
                    .core
                    .with_state(|st| Ok(st.is_conversation_closed_or_closing(&drv.cid)))
                    .unwrap_or(true);
                if conv_closed_or_closing {
                    // Ephemeral auto-close or explicit close: stop ALL background tasks including detached!
                    drv.core.background_tasks().stop_conversation(&drv.cid).await;
                } else {
                    drv.core
                        .background_tasks()
                        .stop_turn(&drv.cid, &tid_run)
                        .await;
                }
                drv.running.store(false, Ordering::SeqCst);
                drv.done_notify.notify_waiters();
                drv.core.notify_state_change();
                // Drain queued followUp directives ONLY after Turn has cleanly reached Idle and was NOT cancelled/closed!
                if !*drv.cancel_rx.borrow()
                    && !drv.core.is_closed_or_closing()
                    && !conv_closed_or_closing
                {
                    drv.host.schedule_post_turn_drain(&drv.cid);
                }
            });
            g.turn_task = Some(handle);
        }
        true
    }

    async fn run_turn_loop(
        self: &Arc<Self>,
        turn_id: String,
        request_id: String,
        recovered_pending_calls: Option<Vec<RecoveredPendingCall>>,
        pinned_core: Arc<HostSurfaceSnapshot>,
    ) {
        let init = self.core.with_state(|st| -> Result<_> {
            let Some(conv) = st.get_conversation(&self.cid) else {
                return Ok(None);
            };
            if st.is_conv_record_closed_or_closing(&self.cid, &conv)
                || conv["lifecycle"].as_str() != Some("active")
            {
                return Ok(None);
            }
            let pk = conv["profileKey"].as_str().unwrap_or_default();
            let profile = pinned_core
                .profiles
                .get(pk)
                .cloned()
                .ok_or_else(|| Error::new("profile-not-found", 404).with_details(json!({"profileId": pk})))?;
            Ok(Some(profile))
        });
        let Ok(Some(init_profile)) = init else {
            return;
        };

        let scheduling_enabled = init_profile.tool_scheduling.is_some();
        let max_conc = init_profile
            .tool_scheduling
            .as_ref()
            .and_then(|s| s.max_concurrent_tools)
            .unwrap_or(8) as usize;
        let sched_turn = Arc::new(SchedulingTurn::new(if scheduling_enabled {
            max_conc
        } else {
            1
        }));
        self.state.lock().unwrap().scheduling_turn = Some(Arc::clone(&sched_turn));

        let loop_res = self
            .run_turn_body(
                &turn_id,
                &request_id,
                recovered_pending_calls,
                scheduling_enabled,
                &sched_turn,
                &pinned_core,
            )
            .await;

        if let Err(err) = loop_res
            && !*self.cancel_rx.borrow()
        {
            // P0-3: Drain/cancel all live scheduled tool tasks BEFORE fail_turn settles & pairs disk state!
            sched_turn.close().await;
            let turn_details = if err.is_model_error {
                public_diagnostics(&err.code, err.details.as_ref())
            } else {
                err.details.clone()
            };
            self.fail_turn(
                &turn_id,
                &request_id,
                &err.code,
                &err.to_string(),
                turn_details.as_ref(),
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_turn_body(
        self: &Arc<Self>,
        turn_id: &str,
        request_id: &str,
        recovered_pending_calls: Option<Vec<RecoveredPendingCall>>,
        scheduling_enabled: bool,
        sched_turn: &Arc<SchedulingTurn>,
        pinned_core: &Arc<HostSurfaceSnapshot>,
    ) -> Result<()> {
        if let Some(pending_calls) = recovered_pending_calls
            && !pending_calls.is_empty()
        {
            self.resume_recovered_interactions(
                turn_id,
                request_id,
                pending_calls,
                sched_turn,
                pinned_core,
            )
            .await?;
        }

        while !*self.cancel_rx.borrow() {
            // ==================== PHASE 1: BoundaryCommit ====================
            self.set_phase("BoundaryCommit");
            let boundary = self.boundary_commit(turn_id, request_id, pinned_core)?;
            match boundary.action {
                BoundaryAction::Pause => {
                    self.set_phase("Paused");
                    return Ok(());
                }
                BoundaryAction::Cancelled => {
                    self.set_phase("Idle");
                    return Ok(());
                }
                BoundaryAction::Continue => {}
            }
            let conv = boundary.conv;
            let pk = conv["profileKey"].as_str().unwrap_or_default();
            let profile = pinned_core
                .profiles
                .get(pk)
                .cloned()
                .ok_or_else(|| Error::new("profile-not-found", 404).with_details(json!({"profileId": pk})))?;

            // [P2-1]: If a candidate (`contract` or `reply`) was rehydrated on resume or preserved across
            // a config-only boundary preemption (and not invalidated by new messages in `boundary_commit`),
            // re-enter CompletionGate directly without duplicate sampling!
            let pending_cand = self.state.lock().unwrap().pending_settle_candidate.take();
            if let Some(cand) = pending_cand {
                match self
                    .execute_completion_gate(
                        turn_id,
                        request_id,
                        scheduling_enabled,
                        sched_turn,
                        &profile,
                        cand,
                    )
                    .await?
                {
                    GateOutcome::SettledOrPaused => return Ok(()),
                    GateOutcome::BoundaryPreempted(preserved) => {
                        self.state.lock().unwrap().pending_settle_candidate = Some(preserved);
                        continue;
                    }
                    GateOutcome::ContinueSampling => continue,
                }
            }

            let (req_ref, batch_entries, remaining_input_tokens, reply_outcome) = match self
                .execute_sampling_step(
                    turn_id,
                    request_id,
                    &conv,
                    &profile,
                    scheduling_enabled,
                    pinned_core,
                )
                .await?
            {
                StepSamplingOutcome::Cancelled => return Ok(()),
                StepSamplingOutcome::RetryLoop => continue,
                StepSamplingOutcome::ToolBatch {
                    req_ref,
                    batch_entries,
                    remaining_input_tokens,
                } => (req_ref, batch_entries, remaining_input_tokens, None),
                StepSamplingOutcome::Reply {
                    text,
                    model_key,
                    req_ref,
                } => (req_ref, Vec::new(), 0i64, Some((text, model_key))),
            };

            // ==================== PHASE 4..7: Tool Batch Execution ====================
            if !batch_entries.is_empty() {
                self.execute_tool_batch(
                    turn_id,
                    request_id,
                    &req_ref,
                    batch_entries,
                    remaining_input_tokens,
                    scheduling_enabled,
                    &profile,
                    sched_turn,
                    pinned_core,
                )
                .await?;
                if *self.cancel_rx.borrow() {
                    return Ok(());
                }

                let accepted = self.state.lock().unwrap().accepted_contract_output.take();
                if let Some(val) = accepted {
                    match self
                        .execute_completion_gate(
                            turn_id,
                            request_id,
                            scheduling_enabled,
                            sched_turn,
                            &profile,
                            SettleCandidate::Contract { output: val },
                        )
                        .await?
                    {
                        GateOutcome::SettledOrPaused => return Ok(()),
                        GateOutcome::BoundaryPreempted(preserved) => {
                            self.state.lock().unwrap().pending_settle_candidate = Some(preserved);
                            continue;
                        }
                        GateOutcome::ContinueSampling => continue,
                    }
                }
                continue;
            }

            // ==================== PHASE 8: No Tool Calls -> CompletionGate ====================
            match self
                .execute_completion_gate(
                    turn_id,
                    request_id,
                    scheduling_enabled,
                    sched_turn,
                    &profile,
                    {
                        let (text, model) = reply_outcome.expect("reply outcome");
                        SettleCandidate::Reply {
                            text,
                            model,
                            response_ref: req_ref,
                        }
                    },
                )
                .await?
            {
                GateOutcome::SettledOrPaused => return Ok(()),
                GateOutcome::BoundaryPreempted(preserved) => {
                    self.state.lock().unwrap().pending_settle_candidate = Some(preserved);
                    continue;
                }
                GateOutcome::ContinueSampling => {}
            }
        }
        Ok(())
    }


    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime::execution) fn record_attempt_terminal(
        &self,
        req_ref: &str,
        attempt_number: u64,
        turn_id: &str,
        model_key: &str,
        started_at: &str,
        status: &str,
        code: &str,
        error_details: Option<&Value>,
        usage: Option<&Value>,
        final_fields: Option<&[String]>,
    ) -> Option<u64> {
        self.core
            .with_state(|st| -> Result<Option<u64>> {
                // `attempt:*` is session-global accounting (`commit_accounting_changes`), NOT
                // conversation timeline state. Intentionally commit confirmed usage/finalFields
                // even if this conversation is `closing` (`terminate()` race) as long as the
                // session itself is open and the started `attempt:<req_ref>:<n>` is still `pending`.
                let att_key = attempt_key(req_ref, attempt_number);
                if st.journal.latest_attempt_status(&att_key) != Some("pending") {
                    return Ok(None);
                }
                let mut err_obj = json!({"code": code});
                if let Some(d) = error_details {
                    err_obj["details"] = d.clone();
                }
                let mut rec = json!({
                    "requestRef": req_ref,
                    "number": attempt_number,
                    "status": status,
                    "conversationId": self.cid,
                    "turnId": turn_id,
                    "purpose": "turn",
                    "model": model_key,
                    "error": err_obj,
                    "createdAt": started_at,
                    "finishedAt": now(),
                });
                if let Some(u) = usage
                    && u.as_object().is_some_and(|m| !m.is_empty())
                {
                    rec["usage"] = u.clone();
                }
                if let Some(ff) = final_fields
                    && !ff.is_empty()
                {
                    rec["finalFields"] = json!(ff);
                }
                Ok(Some(st.commit_accounting_changes(&[attempt_change(rec)])?))
            })
            .ok()
            .flatten()
    }

    pub(in crate::runtime::execution) fn complete_turn(
        &self,
        turn_id: &str,
        request_id: &str,
        output: Value,
        output_kind: &str,
        response_ref: Option<&str>,
    ) -> Result<()> {
        self.clear_active_and_cancelled_partial_output();
        self.set_phase("Idle");
        self.core.with_state(|st| -> Result<()> {
            let Some(conv) = st.get_conversation(&self.cid) else {
                return Ok(());
            };
            if st.is_conv_record_closed_or_closing(&self.cid, &conv) {
                return Ok(());
            }
            let Some(mut turn_rec) = st
                .journal
                .get_record(&turn_key(&self.cid, turn_id))?
                .filter(|v| v.is_object() && v["status"].as_str() == Some("running"))
            else {
                return Ok(());
            };
            let stamp = now();
            let _ = request_id;
            turn_rec["status"] = json!("completed");
            turn_rec["output"] = output.clone();
            turn_rec["outputKind"] = json!(output_kind);
            turn_rec["finishedAt"] = json!(stamp);
            if let Some(rref) = response_ref {
                turn_rec["responseRef"] = json!(rref);
            } else if let Some(obj) = turn_rec.as_object_mut() {
                obj.remove("responseRef");
            }

            let mut changes: Vec<Value> = Vec::new();
            let mut upd_conv = conv;
            if let Some(obj) = upd_conv.as_object_mut() {
                obj.remove("pauseReason");
                obj.remove("pauseNote");
                obj.remove("activeTurnId");
            }

            // Settle any `running` formal delegation bound to this target turn FIRST so ephemeral
            // auto-close preserves the real terminal outcome (`completed`) rather than `"closed"`.
            let records_snap = st.journal.working_set().clone();
            let reply_text = if output_kind == "reply" {
                output.as_str().unwrap_or_default()
            } else {
                ""
            };
            let contract_opt = (output_kind == "contract").then_some(&output);
            let del_outcome =
                build_completed_delegation_outcome(output_kind, reply_text, contract_opt);
            let mut graph_edges_to_remove = settle_delegations_for_target_turn_locked(
                &records_snap,
                &self.cid,
                turn_id,
                "completed",
                del_outcome,
                None,
                &stamp,
                &mut changes,
            );
            let already_settled: HashSet<String> = graph_edges_to_remove.iter().cloned().collect();
            graph_edges_to_remove.extend(
                st.journal
                    .collect_outbound_unsettled_delegation_refs(&self.cid, turn_id),
            );

            let root_cid = SessionCore::root_conversation_id_locked(st);
            let ephemeral_close =
                upd_conv["retention"].as_str() == Some("ephemeral") && self.cid != root_cid;
            if ephemeral_close {
                let mut plan = crate::runtime::host::BoundedSettlementPlan::new(
                    true,
                    "conversation-turn",
                );
                let closed_set = HashSet::from([self.cid.clone()]);
                self.clear_pending_queues_locked();
                upd_conv["lifecycle"] = json!("closed");
                upd_conv["closedAt"] = json!(stamp);
                upd_conv["stagedEvents"] = json!([]);
                upd_conv["updatedAt"] = json!(stamp);

                // Phase 1: seal conversation closed + foreground reset first!
                plan.phase1_close_seals.push(conversation_change(upd_conv));
                SessionCore::maybe_reset_foreground_on_close_locked(
                    st,
                    &closed_set,
                    &stamp,
                    &mut plan.phase1_close_seals,
                );

                // Phase 3: turn completion, delegations, and compact cancel tombstones.
                plan.phase3_settlements.extend(changes);
                plan.phase3_settlements.push(turn_change(turn_rec));
                SessionCore::append_close_cleanup_locked(
                    &records_snap,
                    &self.cid,
                    &stamp,
                    &mut plan.phase3_settlements,
                );
                graph_edges_to_remove.extend(settle_delegations_on_close_locked(
                    &records_snap,
                    &closed_set,
                    &already_settled,
                    &stamp,
                    &mut plan.phase3_settlements,
                ));
                st.commit_bounded_settlement(plan)?;
            } else {
                // Global Schema v7 invariant: `lifecycle == "idle" => stagedEvents.is_empty()`.
                materialize_staged_events_into_changes(
                    &self.cid,
                    &mut upd_conv,
                    Some(turn_id),
                    Some(request_id),
                    &stamp,
                    &mut changes,
                );
                upd_conv["lifecycle"] = json!("idle");
                upd_conv["updatedAt"] = json!(stamp);
                changes.push(turn_change(turn_rec));
                changes.push(conversation_change(upd_conv));
                st.commit_with_timeline_point(&changes, "conversation-turn")?;
            }
            self.host
                .wait_graph()
                .remove_delegation_edges(&graph_edges_to_remove);
            Ok(())
        })?;
        self.core.notify_state_change();
        Ok(())
    }

    pub(in crate::runtime::execution) fn fail_turn(
        &self,
        turn_id: &str,
        request_id: &str,
        code: &str,
        message: &str,
        details: Option<&Value>,
    ) {
        self.clear_active_and_cancelled_partial_output();
        self.set_phase("Idle");
        let mut cancelled_interactions: Vec<Value> = Vec::new();
        let _ = self.core.with_state(|st| -> Result<()> {
            let Some(conv) = st.get_conversation(&self.cid) else {
                return Ok(());
            };
            if st.is_conv_record_closed_or_closing(&self.cid, &conv) {
                return Ok(());
            }
            let Some(mut turn_rec) = st
                .journal
                .get_record(&turn_key(&self.cid, turn_id))?
                .filter(|v| v.is_object() && v["status"].as_str() == Some("running"))
            else {
                return Ok(());
            };
            let stamp = now();
            let mut changes: Vec<Value> = Vec::new();
            let mut cursor = conv["messageCount"].as_u64().unwrap_or(0);

            // P0-3: Cancel all pending HITL interactions for this conversation atomically.
            for mut inter in crate::records::interaction::load_interactions(
                st.journal.working_set(),
                Some(&self.cid),
                Some("pending"),
            ) {
                inter["status"] = json!("cancelled");
                inter["cancelReason"] = json!(code);
                inter["settledAt"] = json!(stamp);
                cancelled_interactions.push(inter.clone());
                changes.push(crate::records::interaction::interaction_change(inter));
            }

            // P0-3: Settle all open "running" CallRecords for this conversation/turn atomically.
            let mut settled_calls: HashMap<String, (String, bool)> = HashMap::new();
            for (k, v) in st.journal.working_set() {
                if !k.starts_with("call:") || !v.is_object() {
                    continue;
                }
                if v["conversationId"].as_str() != Some(self.cid.as_str()) {
                    continue;
                }
                if v["status"].as_str() != Some("running") {
                    continue;
                }
                let mut upd_call = v.clone();
                let rc = error_content(code, Some(message));
                upd_call["status"] = json!("failed");
                upd_call["receiptContent"] = json!(rc);
                upd_call["receiptIsError"] = json!(true);
                upd_call["error"] = json!({"code": code, "message": message});
                upd_call["finishedAt"] = json!(stamp);
                if let Some(cr) = upd_call["callRef"].as_str() {
                    settled_calls.insert(cr.to_owned(), (rc, true));
                }
                changes.push(call_change(upd_call));
            }

            // P0-3: Pair every unpaired assistant(toolCalls) message so 100% pairing invariant holds!
            let unpaired = st.journal.unpaired_assistant_msg_indices(&self.cid);
            if !unpaired.is_empty() {
                let mut paired_refs: HashSet<String> = st
                    .journal
                    .active_conversation_messages_meta(&self.cid)
                    .map(|slots| {
                        slots
                            .values()
                            .filter(|s| s.meta.role == "tool")
                            .filter_map(|s| s.meta.call_ref.clone())
                            .collect()
                    })
                    .unwrap_or_default();
                for (idx, seq) in unpaired {
                    let Some(m) = st.journal.read_message_at_seq(&self.cid, idx, seq)? else {
                        continue;
                    };
                    if m["role"].as_str() == Some("assistant")
                        && let Some(tcs) = m["toolCalls"].as_array()
                    {
                        for tc in tcs {
                            let Some(cref) = tc["callRef"].as_str() else {
                                continue;
                            };
                            if paired_refs.contains(cref) {
                                continue;
                            }
                            let (rc, is_err) = if let Some((c, e)) = settled_calls.get(cref) {
                                (c.clone(), *e)
                            } else if let Some(co) = st
                                .journal
                                .get_record(&format!("call:{cref}"))?
                                .filter(|v| v.is_object())
                            {
                                (
                                    co["receiptContent"]
                                        .as_str()
                                        .map(str::to_owned)
                                        .unwrap_or_else(|| error_content(code, Some(message))),
                                    co["receiptIsError"].as_bool().unwrap_or(true),
                                )
                            } else {
                                (error_content(code, Some(message)), true)
                            };
                            paired_refs.insert(cref.to_owned());
                            changes.push(message_change(
                                &self.cid,
                                json!({
                                    "index": cursor,
                                    "role": "tool",
                                    "content": rc,
                                    "callRef": cref,
                                    "callId": tc["id"],
                                    "name": tc["name"],
                                    "isError": is_err,
                                    "turnId": turn_id,
                                    "requestId": request_id,
                                    "createdAt": stamp,
                                }),
                            ));
                            cursor += 1;
                        }
                    }
                }
            }

            turn_rec["status"] = json!("failed");
            turn_rec["code"] = json!(code);
            let mut turn_err = json!({"code": code, "message": message});
            if let Some(d) = details {
                turn_err["details"] = d.clone();
            }
            turn_rec["error"] = turn_err.clone();
            turn_rec["finishedAt"] = json!(stamp);

            let records_snap = st.journal.working_set().clone();
            let del_outcome = build_terminal_delegation_outcome("failed", Some(&turn_err), None);
            let mut graph_edges_to_remove = settle_delegations_for_target_turn_locked(
                &records_snap,
                &self.cid,
                turn_id,
                "failed",
                del_outcome,
                None,
                &stamp,
                &mut changes,
            );
            let already_settled: HashSet<String> = graph_edges_to_remove.iter().cloned().collect();
            graph_edges_to_remove.extend(
                st.journal
                    .collect_outbound_unsettled_delegation_refs(&self.cid, turn_id),
            );

            let orig_msg_count = conv["messageCount"].as_u64().unwrap_or(0);
            let mut upd_conv = conv;
            upd_conv["messageCount"] = json!(cursor);
            if let Some(obj) = upd_conv.as_object_mut() {
                obj.remove("pauseReason");
                obj.remove("pauseNote");
                obj.remove("activeTurnId");
            }
            let root_cid = SessionCore::root_conversation_id_locked(st);
            if upd_conv["retention"].as_str() == Some("ephemeral") && self.cid != root_cid {
                let mut plan = crate::runtime::host::BoundedSettlementPlan::new(
                    true,
                    "conversation-turn",
                );
                let closed_set = HashSet::from([self.cid.clone()]);
                self.clear_pending_queues_locked();
                upd_conv["lifecycle"] = json!("closed");
                upd_conv["closedAt"] = json!(stamp);
                upd_conv["stagedEvents"] = json!([]);
                upd_conv["updatedAt"] = json!(stamp);

                // Phase 1: seal closed with pre-receipt messageCount + reset foreground.
                let mut seal_conv = upd_conv.clone();
                seal_conv["messageCount"] = json!(orig_msg_count);
                plan.phase1_close_seals.push(conversation_change(seal_conv));
                SessionCore::maybe_reset_foreground_on_close_locked(
                    st,
                    &closed_set,
                    &stamp,
                    &mut plan.phase1_close_seals,
                );

                // Split any unpaired tool receipts into Phase 2 paired with `upd_conv`.
                let mut receipt_changes = Vec::new();
                for ch in changes {
                    if ch["id"]
                        .as_str()
                        .is_some_and(|id| crate::records::conversation::parse_message_key(id).is_some())
                    {
                        receipt_changes.push(ch);
                    } else {
                        plan.phase3_settlements.push(ch);
                    }
                }
                if !receipt_changes.is_empty() {
                    plan.phase2_paired_receipt_groups
                        .push(crate::runtime::host::PairedReceiptGroup::new(
                            receipt_changes,
                            upd_conv,
                        ));
                }
                plan.phase3_settlements.push(turn_change(turn_rec));
                SessionCore::append_close_cleanup_locked(
                    &records_snap,
                    &self.cid,
                    &stamp,
                    &mut plan.phase3_settlements,
                );
                graph_edges_to_remove.extend(settle_delegations_on_close_locked(
                    &records_snap,
                    &closed_set,
                    &already_settled,
                    &stamp,
                    &mut plan.phase3_settlements,
                ));
                st.commit_bounded_settlement(plan)?;
            } else {
                materialize_staged_events_into_changes(
                    &self.cid,
                    &mut upd_conv,
                    Some(turn_id),
                    Some(request_id),
                    &stamp,
                    &mut changes,
                );
                upd_conv["lifecycle"] = json!("idle");
                upd_conv["updatedAt"] = json!(stamp);
                changes.push(turn_change(turn_rec));
                changes.push(conversation_change(upd_conv));
                st.commit_with_timeline_point(&changes, "conversation-turn")?;
            }
            self.host
                .wait_graph()
                .remove_delegation_edges(&graph_edges_to_remove);
            Ok(())
        });
        if !cancelled_interactions.is_empty() {
            self.host
                .interactions()
                .notify_settled_batch(&cancelled_interactions);
        }
        self.core.notify_state_change();
    }
}

pub(in crate::runtime::execution) async fn wait_true(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            // Sender dropped without ever setting true: never treat drop as cancellation!
            std::future::pending::<()>().await;
        }
    }
}

pub(in crate::runtime::execution) async fn wait_done(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

pub(in crate::runtime::execution) async fn await_all_done(rxs: &mut [watch::Receiver<bool>]) {
    for rx in rxs {
        wait_done(rx).await;
    }
}

pub(in crate::runtime::execution) async fn await_interaction_or_abort(
    mut settled_rx: watch::Receiver<Option<Value>>,
    call_cancel: &watch::Receiver<bool>,
    batch_abort: &watch::Receiver<bool>,
    session_cancel: &watch::Receiver<bool>,
) -> Option<Value> {
    let mut cc = call_cancel.clone();
    let mut ba = batch_abort.clone();
    let mut sc = session_cancel.clone();
    loop {
        if let Some(val) = settled_rx.borrow().clone() {
            return Some(val);
        }
        if *cc.borrow() || *ba.borrow() || *sc.borrow() {
            return None;
        }
        tokio::select! {
            biased;
            res = settled_rx.changed() => {
                if res.is_err() {
                    return None;
                }
            }
            _ = wait_true(&mut cc) => return None,
            _ = wait_true(&mut ba) => return None,
            _ = wait_true(&mut sc) => return None,
        }
    }
}

/// P2-5: `ask_user` suspends until resolved/expired, cancelled, OR woken by interrupt / steer(message).
pub(in crate::runtime::execution) async fn await_ask_user_or_interrupt(
    mut settled_rx: watch::Receiver<Option<Value>>,
    call_cancel: &watch::Receiver<bool>,
    batch_abort: &watch::Receiver<bool>,
    session_cancel: &watch::Receiver<bool>,
    interrupt_rx: &watch::Receiver<bool>,
    state_notify: &Arc<Notify>,
    has_interruptive_boundary: impl Fn() -> bool,
) -> Option<Value> {
    let mut cc = call_cancel.clone();
    let mut ba = batch_abort.clone();
    let mut sc = session_cancel.clone();
    let mut ir = interrupt_rx.clone();
    loop {
        let notified = state_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(val) = settled_rx.borrow().clone() {
            return Some(val);
        }
        if *cc.borrow() || *ba.borrow() || *sc.borrow() || *ir.borrow() || has_interruptive_boundary() {
            return None;
        }
        tokio::select! {
            biased;
            res = settled_rx.changed() => {
                if res.is_err() {
                    return None;
                }
            }
            _ = wait_true(&mut cc) => return None,
            _ = wait_true(&mut ba) => return None,
            _ = wait_true(&mut sc) => return None,
            _ = wait_true(&mut ir) => return None,
            _ = &mut notified => {}
        }
    }
}
