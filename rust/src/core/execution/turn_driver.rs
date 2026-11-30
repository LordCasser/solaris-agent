//! Eleven-phase ConversationTurnDriver uniting ReActLoop, 5-lane TurnScheduler, Directives, Compaction, and HITL.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::sync::{Notify, watch};

use crate::core::context::messages::{assemble_system_prompt, build_model_messages_for_model};
use crate::core::conversation::delegation::ask::{parse_ask_arguments, run_conversation_ask};
use crate::core::conversation::delegation::cancel::parse_cancel_arguments;
use crate::core::conversation::delegation::observe::{
    parse_observe_arguments, run_conversation_observe,
};
use crate::core::conversation::delegation::send::{
    parse_send_arguments, prepare_conversation_send_locked,
};
use crate::core::conversation::delegation::spawn::parse_spawn_arguments;
use crate::core::conversation::inbox::{drain_inbox_to_synthetic_changes, has_wakeable_inbox};
use crate::core::execution::quotas::{ToolWatchdog, TurnQuotaTracker};
use crate::core::model::attempt::run_model_attempt;
use crate::core::model::request::{
    Layer7Notice, append_layer7_notices, build_layer7_notices, build_request_record,
    build_wire_payload,
};
use crate::core::model::schedule_projection::{
    build_scheduling_delivery_messages, collect_undelivered_late_settled,
    materialize_late_scheduling_results,
};
use crate::core::model::selection::{resolve_context_budget, validate_model_for_profile};
use crate::core::model::skill_catalog::{
    load_active_skills, load_skill_body_from_snapshot, render_skill_catalog,
    search_discoverable_skills,
};
use crate::core::recall::{parse_recall_arguments, run_recall_context};
use crate::core::sideband::{SidebandOptions, run_sideband};
use crate::core::surface::usage::project_usage;
use crate::core::tool::approval_gate::{
    ApprovalOutcome, approval_denied_receipt, approval_timeout_receipt, evaluate_tool_approval,
};
use crate::core::tool::arguments::{
    is_oversized_raw_arguments, persist_raw_arguments, reference_prepared,
    resolve_prepared_reference,
};
use crate::core::tool::ask_user::{
    ASK_USER_TOOL_NAME, ask_user_fail_timeout_receipt, ask_user_timeout_receipt,
    parse_ask_user_arguments,
};
use crate::core::tool::background::ForegroundOutcome;
use crate::core::tool::evidence::{load_evidence_value, read_artifact_slice, store_evidence};
use crate::core::tool::image_artifact::model_supports_image;
use crate::core::tool::projection::projected_content;
use crate::core::tool::records::{call_change, error_content, next_schedule_terminal_order};
use crate::core::tool::registry::{AnnouncedToolPool, evaluate_conversation_tools};
use crate::core::tool::schema::argument_violation;
use crate::core::tool::scheduling_turn::SchedulingTurn;
use crate::core::tool::submit_turn_output::{SUBMIT_TURN_OUTPUT_NAME, evaluate_turn_output};
use crate::core::tool::task_board::{
    TaskBoardToolArgs, can_read_conversation_task_board, parse_task_board_arguments,
};
use crate::core::tool::turn_scheduler::{LaneMode, ScheduledCall};
use crate::definitions::{
    ApprovalEvaluationContext, ApprovalPolicy, BoxFuture, CompletionPolicy,
    DEFAULT_APPROVAL_TIMEOUT_MS, DEFAULT_ASK_TIMEOUT_MS, DEFAULT_MAX_SETTLE_BOUNCES,
    DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS, DEFAULT_TOOL_GROUP, DEFAULT_TOOL_MAX_LIFETIME_MS,
    ProfileDefinition, SettleCandidate, SettleDecision, SettleProbeFn, SettleProbeOptions,
    SettleProbeResult, ToolContext, ToolDefinition, TurnSettleContext, TurnValidationContext,
    tool_fingerprint,
};
use crate::errors::{Error, Result};
use crate::llm::chat_completions::estimate_input_tokens;
use crate::records::attempt::{attempt_change, request_change};
use crate::records::conversation::{
    conversation_change, load_compaction_view, load_conversation_messages, load_conversation_turns,
    message_change, pending_directive_change, turn_change,
};
use crate::records::synthetic::{
    SYNTHETIC_COMPLETION_REMINDER_TOOL, build_settle_feedback_exchange, build_synthetic_exchange,
    build_task_board_clean_reminder_exchange, materialize_synthetic_pair,
};
use crate::records::task_board::{
    apply_task_board_update, empty_task_board_summary, load_task_board, task_board_change,
};
use crate::server::surface::{EffectiveSurface, HostSurfaceSnapshot, tool_exec_addr};
use crate::session::Session;
use crate::session::registry::{children_of_in_records, is_descendant_in_records};
use crate::util::ids::new_ref;
use crate::util::time::now;

/// Merge validated non-message behaviors into a copy of `activeBinding`.
pub(crate) fn apply_binding_behaviors(binding: &Value, behaviors: &[Value]) -> Value {
    let mut next_b = binding.clone();
    for b in behaviors {
        match b["type"].as_str() {
            Some("model") => {
                next_b["model"] = b["model"].clone();
            }
            Some("effort") => {
                // P1-4: Preserve explicit null so cleared effort never falls back to defaultEffort!
                next_b["effort"] = b["effort"].clone();
            }
            Some("maxOutputTokens") => {
                next_b["maxOutputTokens"] = b["maxOutputTokens"].clone();
            }
            Some("instructions") => {
                next_b["instructions"] = b["instructions"].clone();
            }
            Some("tools") => {
                if b["tools"].is_null() {
                    if let Some(obj) = next_b.as_object_mut() {
                        obj.remove("tools");
                    }
                } else {
                    next_b["tools"] = b["tools"].clone();
                }
            }
            Some("skills") => {
                next_b["loadedSkills"] = b["skills"].clone();
            }
            Some("timeout") => {
                next_b["turnDurationMs"] = b["turnDurationMs"].clone();
            }
            Some("allowAskUser") => {
                next_b["allowAskUser"] = b["allowAskUser"].clone();
            }
            Some("settlePolicy") => {
                next_b["settlePreset"] = b["preset"].clone();
            }
            _ => {}
        }
    }
    next_b
}

#[derive(Clone, Debug)]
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

enum GateOutcome {
    SettledOrPaused,
    BoundaryPreempted(SettleCandidate),
    ContinueSampling,
}

struct DriverMutable {
    phase: String,
    turn_task: Option<tokio::task::JoinHandle<()>>,
    active_pinned_core: Option<Arc<HostSurfaceSnapshot>>,
    active_model_abort: Option<tokio::task::AbortHandle>,
    scheduling_turn: Option<Arc<SchedulingTurn>>,
    batch_abort_tx: Option<watch::Sender<bool>>,
    steer_queue: Vec<SteerEntry>,
    interrupt_queue: Vec<InterruptEntry>,
    accepted_contract_output: Option<Value>,
    pending_settle_candidate: Option<SettleCandidate>,
    seen_failed_call_refs: HashSet<String>,
    settle_bounce_count: usize,
    clean_board_reminded_rev: Option<u64>,
}

/// RAII guard guaranteeing `non_ack_refs` cleanup and `done_tx` resolution even on abort/panic (P0-2!).
struct CallDoneGuard {
    call_ref: String,
    non_ack_refs: Arc<Mutex<HashSet<String>>>,
    done_tx: watch::Sender<bool>,
    handed_off: bool,
}

impl CallDoneGuard {
    fn new(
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

    fn hand_off(&mut self) {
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

struct SuspendPhaseGuard {
    driver: Arc<ConversationTurnDriver>,
}

impl Drop for SuspendPhaseGuard {
    fn drop(&mut self) {
        self.driver
            .active_suspend_count
            .fetch_sub(1, Ordering::SeqCst);
    }
}

enum DispatchCheckResult {
    Allowed(ToolDefinition),
    Disabled,
    Changed,
}

#[derive(Clone)]
struct BatchEntry {
    call_ref: String,
    call_id: String,
    name: String,
    raw_arguments: String,
    persisted_raw_arguments: Option<Value>,
    is_oversized: bool,
    def: Option<ToolDefinition>,
    /// Copied strictly from `FrozenRequest.toolFingerprints[call.name]` at `BatchAdmit`.
    tool_fingerprint: Option<String>,
}

#[derive(Clone)]
struct TerminalReceipt {
    content: String,
    parts: Option<Vec<Value>>,
    is_error: bool,
}

/// Drives one conversation's active Turn through all 11 ReActLoop phases.
pub(crate) struct ConversationTurnDriver {
    session: Arc<Session>,
    cid: String,
    quota_tracker: TurnQuotaTracker,
    running: AtomicBool,
    active_suspend_count: AtomicUsize,
    cancel_tx: watch::Sender<bool>,
    cancel_rx: watch::Receiver<bool>,
    interrupt_tx: watch::Sender<bool>,
    interrupt_rx: watch::Receiver<bool>,
    done_notify: Arc<Notify>,
    state: Mutex<DriverMutable>,
}

impl ConversationTurnDriver {
    pub(crate) fn new(session: Arc<Session>, cid: String) -> Arc<Self> {
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (interrupt_tx, interrupt_rx) = watch::channel(false);
        Arc::new(Self {
            session,
            cid,
            quota_tracker: TurnQuotaTracker::new(),
            running: AtomicBool::new(false),
            active_suspend_count: AtomicUsize::new(0),
            cancel_tx,
            cancel_rx,
            interrupt_tx,
            interrupt_rx,
            done_notify: Arc::new(Notify::new()),
            state: Mutex::new(DriverMutable {
                phase: "Idle".to_owned(),
                turn_task: None,
                active_pinned_core: None,
                active_model_abort: None,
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
    fn check_tool_dispatch_allowed_locked(
        &self,
        st: &crate::session::session::SessionState,
        pinned_core: &Arc<HostSurfaceSnapshot>,
        tool_name: &str,
        expected_fingerprint: Option<&str>,
    ) -> DispatchCheckResult {
        let Some(conv) = st.get_conversation(&self.cid) else {
            return DispatchCheckResult::Disabled;
        };
        let live_surface = self.session.surface_snapshot();
        let eff = EffectiveSurface::pinned(Arc::clone(pinned_core), live_surface);
        let pk = conv["profileKey"].as_str().unwrap_or_default();
        let Some(profile) = eff.profiles().get(pk) else {
            return DispatchCheckResult::Disabled;
        };
        let sess_ov = st.session_overrides();
        let has_comp = load_compaction_view(st.journal.records(), &self.cid).is_some();
        let has_bg = self
            .session
            .background_tasks()
            .has_active_for_conversation(&self.cid);
        let assembled = evaluate_conversation_tools(
            &eff,
            profile,
            &conv,
            &sess_ov,
            &st.memory_overrides,
            &st.journal,
            has_comp,
            has_bg,
        );
        let Some(curr_def) = assembled.active_domain_by_name.get(tool_name) else {
            return DispatchCheckResult::Disabled;
        };
        let curr_fp = tool_fingerprint(curr_def);
        if let Some(exp_fp) = expected_fingerprint
            && !exp_fp.is_empty()
            && curr_fp != exp_fp
        {
            return DispatchCheckResult::Changed;
        }
        // For core tools (`group == "default"`), if `live_surface` holds a refreshed closure with
        // an IDENTICAL `tool_fingerprint`, adopt the live closure so `retired` drains cleanly while
        // preserving the turn's pinned core schema/policy!
        let chosen_def = if curr_def.effective_group() == DEFAULT_TOOL_GROUP
            && let Some(live_core_def) = eff.dynamic.core_tools.get(tool_name)
            && tool_fingerprint(live_core_def) == curr_fp
        {
            live_core_def.clone()
        } else {
            curr_def.clone()
        };
        DispatchCheckResult::Allowed(chosen_def)
    }

    pub(crate) fn active_pinned_core(&self) -> Option<Arc<HostSurfaceSnapshot>> {
        self.state.lock().unwrap().active_pinned_core.clone()
    }

    pub(crate) fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    pub(crate) fn phase(&self) -> String {
        self.state.lock().unwrap().phase.clone()
    }

    fn set_phase(&self, p: &str) {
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
            self.session.emit_watch(json!({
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

    fn enter_suspend_phase(self: &Arc<Self>) -> SuspendPhaseGuard {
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
        self.session.notify_state_change();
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
        self.session
            .with_state(|st| Ok(has_wakeable_inbox(st.journal.records(), &self.cid)))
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
    pub(crate) async fn abort_for_cancel(&self) {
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
        {
            let mut g = self.state.lock().unwrap();
            g.steer_queue.clear();
            g.interrupt_queue.clear();
            g.phase = "Idle".to_owned();
        }
        self.running.store(false, Ordering::SeqCst);
        self.done_notify.notify_waiters();
    }

    pub(crate) fn start_turn(
        self: &Arc<Self>,
        turn_id: String,
        request_id: String,
        fresh_turn: bool,
        recovered_pending_calls: Option<Vec<RecoveredPendingCall>>,
    ) {
        let _ = self.cancel_tx.send(false);
        let _ = self.interrupt_tx.send(false);
        let rehydrated_candidate = if fresh_turn {
            None
        } else {
            // [P2-1]: When resuming a Paused turn without appending a new user/inbox message, if the tail
            // stored message of this turn is either a succeeded `submit_turn_output` receipt (`contract`)
            // OR an already-committed plain `assistant` reply (`reply`), rehydrate the candidate so the
            // turn re-enters `CompletionGate` directly without duplicate sampling!
            self.session
                .with_state(|st| {
                    let msgs = load_conversation_messages(st.journal.records(), &self.cid);
                    let Some(tail) = msgs.last() else {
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
                            .records()
                            .get(&format!("call:{cref}"))
                            .filter(|v| v["status"].as_str() == Some("succeeded"))
                        && let Some(ev) = call_rec.get("evidence")
                    {
                        return Ok(load_evidence_value(ev, self.session.artifacts_dir())?
                            .map(|output| SettleCandidate::Contract { output }));
                    }
                    if tail["role"].as_str() == Some("assistant")
                        && tail.get("toolCalls").is_none()
                        && tail["synthetic"].as_bool() != Some(true)
                    {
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
                })
                .ok()
                .flatten()
        };
        // Pin core HostSurfaceSnapshot synchronously at Turn Start (two-tier granularity, design.md §4.2 #4)
        // BEFORE spawning the turn task so concurrent mid-turn `steer`/`interrupt` directives immediately
        // observe the exact pinned core snapshot with zero startup race window!
        let pinned_core = self.session.surface_snapshot();
        {
            let mut g = self.state.lock().unwrap();
            g.active_pinned_core = Some(Arc::clone(&pinned_core));
            g.accepted_contract_output = None;
            g.pending_settle_candidate = rehydrated_candidate;
            g.seen_failed_call_refs.clear();
            if fresh_turn {
                g.settle_bounce_count = 0;
                g.clean_board_reminded_rev = None;
            }
        }
        if fresh_turn {
            self.quota_tracker.reset_for_fresh_turn();
        } else {
            // P1-4: Resuming from Paused MUST preserve Tier 1 counters & settle bounce count!
            self.quota_tracker.resume_clock();
        }
        self.running.store(true, Ordering::SeqCst);

        let drv = Arc::clone(self);
        let tid_run = turn_id.clone();
        let req_run = request_id.clone();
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
                g.scheduling_turn.take()
            };
            if let Some(st) = sched {
                st.close().await;
            }
            drv.session
                .background_tasks()
                .stop_turn(&drv.cid, &tid_run)
                .await;
            drv.running.store(false, Ordering::SeqCst);
            drv.done_notify.notify_waiters();
            drv.session.notify_state_change();
            // Drain queued followUp directives ONLY after Turn has cleanly reached Idle!
            drv.session.schedule_post_turn_drain(&drv.cid);
        });
        self.state.lock().unwrap().turn_task = Some(handle);
    }

    async fn run_turn_loop(
        self: &Arc<Self>,
        turn_id: String,
        request_id: String,
        recovered_pending_calls: Option<Vec<RecoveredPendingCall>>,
        pinned_core: Arc<HostSurfaceSnapshot>,
    ) {
        let init = self.session.with_state(|st| -> Result<_> {
            let Some(conv) = st.get_conversation(&self.cid) else {
                return Ok(None);
            };
            let pk = conv["profileKey"].as_str().unwrap_or_default();
            let profile = pinned_core
                .profiles
                .get(pk)
                .cloned()
                .ok_or_else(|| Error::new("unknown-profile", 404).with_details(json!({"profileId": pk})))?;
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
            self.fail_turn(&turn_id, &request_id, &err.code, &err.to_string());
        }
    }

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
                .ok_or_else(|| Error::new("unknown-profile", 404).with_details(json!({"profileId": pk})))?;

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

            let active_binding = conv["activeBinding"].clone();
            let limits = self
                .session
                .with_state(|st| Ok(st.effective_limits(&profile)))?;

            // Enforce Tier 1 turn quotas BEFORE starting step!
            self.quota_tracker
                .check_before_step(&limits, &active_binding)?;

            let model_key = active_binding["model"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| profile.models.default.clone());
            let effort: Option<String> = if active_binding
                .as_object()
                .is_some_and(|m| m.contains_key("effort"))
            {
                active_binding["effort"].as_str().map(str::to_owned)
            } else {
                profile.models.default_effort.clone()
            };
            let max_out_opt = active_binding["maxOutputTokens"].as_u64();
            let (provider, model_entry, resolved_max_out) = {
                let (p, e, rm) = validate_model_for_profile(
                    &profile,
                    &pinned_core.providers,
                    &model_key,
                    effort.as_deref(),
                    max_out_opt,
                )?;
                (p.clone(), e.clone(), rm)
            };
            let budget = resolve_context_budget(&profile, &model_entry, resolved_max_out);

            struct StepPayloadBuilt {
                payload: Value,
                est_tokens: u64,
                by_name: HashMap<String, ToolDefinition>,
                announced_tool_pool: AnnouncedToolPool,
                tool_fingerprints: BTreeMap<String, String>,
                layer7_notices: Vec<Layer7Notice>,
            }

            let build_step_payload = || -> Result<StepPayloadBuilt> {
                self.session.with_state(|st| {
                    let records = st.journal.records();
                    let live_conv = st.get_conversation(&self.cid).unwrap_or_else(|| conv.clone());
                    let live_comp = load_compaction_view(records, &self.cid);
                    let has_compact = live_comp
                        .as_ref()
                        .and_then(|v| v["entries"].as_array())
                        .is_some_and(|arr| arr.iter().any(|e| e["kind"].as_str() == Some("compact")));
                    let eff_surface = EffectiveSurface::pinned(
                        Arc::clone(pinned_core),
                        self.session.surface_snapshot(),
                    );
                    let sess_ov = st.session_overrides();
                    let has_bg = self
                        .session
                        .background_tasks()
                        .has_active_for_conversation(&self.cid);
                    let assembled = evaluate_conversation_tools(
                        &eff_surface,
                        &profile,
                        &live_conv,
                        &sess_ov,
                        &st.memory_overrides,
                        &st.journal,
                        has_compact,
                        has_bg,
                    );
                    let raw_msgs = load_conversation_messages(records, &self.cid);
                    let loaded_ids: Vec<String> = active_binding["loadedSkills"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect();
                    let loaded_skills =
                        load_active_skills(&profile, &loaded_ids, &st.skill_snapshot);
                    let catalog_text = render_skill_catalog(&profile, &st.skill_snapshot);
                    let sys_prompt = assemble_system_prompt(
                        &profile,
                        eff_surface.workspace_instructions(),
                        &active_binding,
                        &assembled.tools,
                        &loaded_skills,
                        catalog_text.as_deref(),
                        assembled.can_spawn,
                        assembled.can_comm,
                        assembled.has_submit_output,
                        assembled.has_ask_user,
                        assembled.has_search_tools,
                        assembled.scheduling_limit,
                    );
                    let sched_msgs = if scheduling_enabled {
                        build_scheduling_delivery_messages(records, &self.cid, turn_id)
                    } else {
                        Vec::new()
                    };
                    let staged_backfills = live_conv["stagedBackfills"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default();
                    let mut wire_msgs = build_model_messages_for_model(
                        &sys_prompt,
                        &raw_msgs,
                        live_comp.as_ref(),
                        &staged_backfills,
                        &sched_msgs,
                        Some(self.session.artifacts_dir()),
                        model_supports_image(&model_entry),
                        Some(&model_key),
                    )?;
                    let layer7_notices = build_layer7_notices(
                        records,
                        &self.cid,
                        &profile,
                        &raw_msgs,
                        live_comp.as_ref(),
                        &assembled.announced_tool_pool,
                        assembled.has_search_tools,
                    );
                    append_layer7_notices(&mut wire_msgs, &layer7_notices);
                    let payload = build_wire_payload(
                        &model_entry,
                        wire_msgs,
                        if assembled.wire_tools.is_empty() {
                            None
                        } else {
                            Some(assembled.wire_tools)
                        },
                        resolved_max_out,
                        effort.as_deref(),
                        None,
                        None,
                    );
                    let est_tokens = estimate_input_tokens(&payload) as u64;
                    let by_name: HashMap<String, ToolDefinition> =
                        assembled.by_name.into_iter().collect();
                    Ok(StepPayloadBuilt {
                        payload,
                        est_tokens,
                        by_name,
                        announced_tool_pool: assembled.announced_tool_pool,
                        tool_fingerprints: assembled.tool_fingerprints,
                        layer7_notices,
                    })
                })
            };

            let mut step_built = build_step_payload()?;

            // ==================== PHASE 2: Compaction Watermarks ====================
            if profile
                .context
                .as_ref()
                .and_then(|c| c.compaction.as_ref())
                .is_some()
            {
                if step_built.est_tokens >= budget.blocking_trigger_tokens {
                    self.set_phase("BlockingCompact");
                    let was_already_running = self.session.compactor().is_running(&self.cid);
                    let _ = self
                        .session
                        .compactor()
                        .run_blocking(&self.session, &self.cid, &self.cancel_rx, &self.interrupt_rx)
                        .await;
                    if *self.cancel_rx.borrow() {
                        return Ok(());
                    }
                    if *self.interrupt_rx.borrow() {
                        continue;
                    }
                    step_built = build_step_payload()?;
                    // P1-6: If joined an older background compaction and STILL >= 0.95, run one fresh pass!
                    if was_already_running && step_built.est_tokens >= budget.blocking_trigger_tokens {
                        let _ = self
                            .session
                            .compactor()
                            .run_blocking(
                                &self.session,
                                &self.cid,
                                &self.cancel_rx,
                                &self.interrupt_rx,
                            )
                            .await;
                        if *self.cancel_rx.borrow() {
                            return Ok(());
                        }
                        if *self.interrupt_rx.borrow() {
                            continue;
                        }
                        step_built = build_step_payload()?;
                    }
                    // P1-4: After BlockingCompact, refuse to blindly send an oversized request!
                    if step_built.est_tokens > budget.available_input_tokens {
                        return Err(Error::new("context-overflow", 400).with_details(json!({
                            "estimatedInputTokens": step_built.est_tokens,
                            "availableInputTokens": budget.available_input_tokens,
                        })));
                    }
                } else if step_built.est_tokens >= budget.soft_trigger_tokens {
                    self.session
                        .compactor()
                        .trigger_background(&self.session, &self.cid);
                }
            }

            let StepPayloadBuilt {
                payload,
                est_tokens: _,
                by_name,
                announced_tool_pool,
                tool_fingerprints,
                layer7_notices,
            } = step_built;

            // ==================== PHASE 3: Sampling ====================
            if *self.cancel_rx.borrow() {
                return Ok(());
            }
            if *self.interrupt_rx.borrow() {
                continue;
            }
            self.set_phase("Sampling");
            self.quota_tracker.inc_steps();
            self.quota_tracker.inc_model_calls();

            let req_ref = new_ref();
            let started_at = now();
            let cred_ref = provider["auth"]["credentialRef"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            // P1-2: Race resolve_credential with cancel/interrupt so interrupt aborts immediately!
            let secret = {
                let mut c_rx = self.cancel_rx.clone();
                let mut i_rx = self.interrupt_rx.clone();
                let fut = self.session.resolve_credential(&cred_ref);
                tokio::select! {
                    biased;
                    _ = wait_true(&mut c_rx) => return Ok(()),
                    _ = wait_true(&mut i_rx) => continue,
                    res = fut => res?,
                }
            };
            if *self.cancel_rx.borrow() {
                return Ok(());
            }
            if *self.interrupt_rx.borrow() {
                continue;
            }

            self.session.with_state(|st| -> Result<()> {
                let mut req_rec = build_request_record(
                    &req_ref,
                    "turn",
                    json!({
                        "conversationId": self.cid,
                        "turnId": turn_id,
                        "requestId": request_id,
                    }),
                    &model_key,
                    provider["id"].as_str().unwrap_or_default(),
                    &payload,
                    &budget,
                    &started_at,
                );
                req_rec["announcedToolPool"] = announced_tool_pool.to_json();
                req_rec["toolFingerprints"] = json!(tool_fingerprints);
                if !layer7_notices.is_empty() {
                    req_rec["layer7Notices"] = Value::Array(
                        layer7_notices
                            .iter()
                            .map(Layer7Notice::to_record_json)
                            .collect(),
                    );
                }
                let att_rec = json!({
                    "requestRef": req_ref,
                    "number": 1,
                    "status": "pending",
                    "conversationId": self.cid,
                    "turnId": turn_id,
                    "purpose": "turn",
                    "model": model_key,
                    "createdAt": started_at,
                });
                st.commit_accounting_changes(&[request_change(req_rec), attempt_change(att_rec)])?;
                Ok(())
            })?;

            let sess_delta = Arc::clone(&self.session);
            let cid_delta = self.cid.clone();
            let tid_delta = turn_id.to_owned();
            let req_ref_delta = req_ref.clone();
            let proto_opt = self.session.protocol().cloned();
            let prov_clone = provider.clone();
            let entry_clone = model_entry.clone();
            let payload_clone = payload.clone();
            let secret_clone = secret.clone();
            let idle_ms = limits.stream_idle_timeout_ms;

            let model_task = tokio::spawn(async move {
                let delta_seq = AtomicUsize::new(0);
                let on_delta = move |ev: &Value| {
                    if ev["type"].as_str() == Some("delta") {
                        let seq = delta_seq.fetch_add(1, Ordering::Relaxed);
                        sess_delta.emit_watch(json!({
                            "type": "delta",
                            "conversationId": cid_delta,
                            "turnId": tid_delta,
                            "requestRef": req_ref_delta,
                            "attempt": 1,
                            "sequence": seq,
                            "kind": ev.get("kind"),
                            "text": ev["text"].as_str().unwrap_or(""),
                        }));
                    }
                };
                run_model_attempt(
                    proto_opt.as_ref(),
                    &prov_clone,
                    &entry_clone,
                    &payload_clone,
                    &secret_clone,
                    idle_ms,
                    Some(&on_delta),
                )
                .await
            });
            let abort_handle = model_task.abort_handle();
            {
                let mut g = self.state.lock().unwrap();
                if *self.interrupt_rx.borrow() || !g.interrupt_queue.is_empty() || *self.cancel_rx.borrow() {
                    abort_handle.abort();
                } else {
                    g.active_model_abort = Some(abort_handle.clone());
                }
            }

            let sess_dur = Arc::clone(&self.session);
            let cid_dur = self.cid.clone();
            let prof_dur = profile.clone();
            let raced = self
                .quota_tracker
                .race_with_turn_duration(
                    model_task,
                    move || {
                        sess_dur
                            .with_state(|st| {
                                let eff = st.effective_limits(&prof_dur);
                                Ok(st
                                    .get_conversation(&cid_dur)
                                    .and_then(|c| c["activeBinding"]["turnDurationMs"].as_u64())
                                    .or(eff.turn_duration_ms))
                            })
                            .ok()
                            .flatten()
                    },
                    &self.cancel_rx,
                    Some(&self.interrupt_rx),
                )
                .await;
            self.state.lock().unwrap().active_model_abort = None;
            if raced.is_err() {
                abort_handle.abort();
            }

            let outcome = match raced {
                Ok(Ok(Ok(o))) => o,
                Ok(Ok(Err(model_err))) => {
                    self.record_attempt_terminal(
                        &req_ref,
                        turn_id,
                        &model_key,
                        &started_at,
                        "failed",
                        &model_err.code,
                        None,
                    );
                    return Err(model_err);
                }
                Ok(Err(_join_err)) => {
                    // Task was aborted by interrupt or cancel!
                    let status = if *self.interrupt_rx.borrow() && !*self.cancel_rx.borrow() {
                        "interrupted"
                    } else {
                        "cancelled"
                    };
                    self.record_attempt_terminal(
                        &req_ref,
                        turn_id,
                        &model_key,
                        &started_at,
                        status,
                        status,
                        None,
                    );
                    if *self.cancel_rx.borrow() {
                        return Ok(());
                    }
                    if *self.interrupt_rx.borrow() {
                        continue;
                    }
                    return Err(Error::new("cancelled", 499));
                }
                Err(quota_or_cancel_err) => {
                    let is_int = quota_or_cancel_err.code == "interrupted" && !*self.cancel_rx.borrow();
                    self.record_attempt_terminal(
                        &req_ref,
                        turn_id,
                        &model_key,
                        &started_at,
                        if is_int { "interrupted" } else { "cancelled" },
                        &quota_or_cancel_err.code,
                        None,
                    );
                    if *self.cancel_rx.borrow() {
                        return Ok(());
                    }
                    if is_int {
                        continue;
                    }
                    return Err(quota_or_cancel_err);
                }
            };

            // If an interrupt landed right as sampling completed, discard unadopted response,
            // while STILL persisting confirmed token usage on the attempt record (P1-11)!
            if *self.interrupt_rx.borrow() && !*self.cancel_rx.borrow() {
                self.record_attempt_terminal(
                    &req_ref,
                    turn_id,
                    &model_key,
                    &started_at,
                    "interrupted",
                    "interrupted",
                    Some(&outcome.usage),
                );
                continue;
            }

            // Prepare tool batch entries (P0-6: NEVER embed > 1 MiB raw arguments into JSONL!)
            let mut batch_entries: Vec<BatchEntry> = Vec::with_capacity(outcome.tool_calls.len());
            for tc in &outcome.tool_calls {
                let cref = new_ref();
                let raw_args = match tc.get("arguments") {
                    Some(Value::String(s)) => s.clone(),
                    Some(other) => other.to_string(),
                    None => String::new(),
                };
                let oversized = is_oversized_raw_arguments(&raw_args);
                let persisted_raw = if oversized {
                    None
                } else {
                    Some(persist_raw_arguments(&raw_args, self.session.artifacts_dir())?)
                };
                let name = tc["name"].as_str().unwrap_or_default().to_owned();
                let fp = tool_fingerprints.get(&name).cloned();
                batch_entries.push(BatchEntry {
                    call_ref: cref,
                    call_id: tc["id"].as_str().unwrap_or_default().to_owned(),
                    def: by_name.get(&name).cloned(),
                    tool_fingerprint: fp,
                    name,
                    raw_arguments: raw_args,
                    persisted_raw_arguments: persisted_raw,
                    is_oversized: oversized,
                });
            }

            if !batch_entries.is_empty() {
                if let Err(limit_err) = self
                    .quota_tracker
                    .check_tool_budget(&limits, batch_entries.len() as u64)
                {
                    // P1-11: Persist completed attempt + usage BEFORE failing with turn-tool-limit!
                    self.session.with_state(|st| -> Result<()> {
                        let stamp = now();
                        let mut req_val = st
                            .journal
                            .records()
                            .get(&format!("request:{req_ref}"))
                            .cloned()
                            .unwrap_or_else(|| json!({"requestRef": req_ref}));
                        req_val["result"] = json!({
                            "text": outcome.text,
                            "blocks": outcome.blocks,
                            "stop": outcome.stop,
                        });
                        st.commit_accounting_changes(&[
                            request_change(req_val),
                            attempt_change(json!({
                                "requestRef": req_ref,
                                "number": 1,
                                "status": "succeeded",
                                "responseRef": req_ref,
                                "conversationId": self.cid,
                                "turnId": turn_id,
                                "purpose": "turn",
                                "model": model_key,
                                "text": outcome.text,
                                "blocks": outcome.blocks,
                                "stop": outcome.stop,
                                "usage": outcome.usage,
                                "createdAt": started_at,
                                "finishedAt": stamp,
                            })),
                        ])?;
                        Ok(())
                    })?;
                    return Err(limit_err);
                }
                self.quota_tracker.add_tool_calls(batch_entries.len() as u64);
            }

            // Commit 1: succeeded request + attempt + assistant message + running CallRecords
            self.session.with_state(|st| -> Result<()> {
                let Some(live_conv) = st.get_conversation(&self.cid) else {
                    return Ok(());
                };
                let stamp = now();
                let mut req_val = st
                    .journal
                    .records()
                    .get(&format!("request:{req_ref}"))
                    .cloned()
                    .unwrap_or_else(|| json!({"requestRef": req_ref}));
                req_val["result"] = json!({
                    "text": outcome.text,
                    "blocks": outcome.blocks,
                    "stop": outcome.stop,
                });
                let msg_idx = live_conv["messageCount"].as_u64().unwrap_or(0);
                let mut msg_rec = json!({
                    "index": msg_idx,
                    "role": "assistant",
                    "model": model_key,
                    "content": outcome.text,
                    "blocks": outcome.blocks,
                    "responseRef": req_ref,
                    "turnId": turn_id,
                    "requestId": request_id,
                    "createdAt": stamp,
                });
                if !batch_entries.is_empty() {
                    let tcs: Vec<Value> = batch_entries
                        .iter()
                        .map(|e| {
                            let bounded_args = if e.is_oversized {
                                json!({"_oversized": true, "bytes": e.raw_arguments.len()})
                                    .to_string()
                            } else if e.raw_arguments.chars().count() <= 4096 {
                                e.raw_arguments.clone()
                            } else {
                                e.raw_arguments.chars().take(4096).collect()
                            };
                            json!({
                                "id": e.call_id,
                                "callRef": e.call_ref,
                                "name": e.name,
                                "arguments": bounded_args,
                            })
                        })
                        .collect();
                    msg_rec["toolCalls"] = Value::Array(tcs);
                }

                let mut upd_conv = live_conv;
                upd_conv["messageCount"] = json!(msg_idx + 1);
                upd_conv["updatedAt"] = json!(stamp);

                let mut changes = vec![
                    request_change(req_val),
                    attempt_change(json!({
                        "requestRef": req_ref,
                        "number": 1,
                        "status": "succeeded",
                        "responseRef": req_ref,
                        "conversationId": self.cid,
                        "turnId": turn_id,
                        "purpose": "turn",
                        "model": model_key,
                        "text": outcome.text,
                        "blocks": outcome.blocks,
                        "stop": outcome.stop,
                        "usage": outcome.usage,
                        "createdAt": started_at,
                        "finishedAt": stamp,
                    })),
                    message_change(&self.cid, msg_rec),
                    conversation_change(upd_conv),
                ];

                for e in &batch_entries {
                    let mut call_rec = json!({
                        "callRef": e.call_ref,
                        "callId": e.call_id,
                        "conversationId": self.cid,
                        "name": e.name,
                        "rawArguments": e.persisted_raw_arguments,
                        "prepared": Value::Null,
                        "status": "running",
                        "dispatchStarted": false,
                        "turnId": turn_id,
                        "requestId": request_id,
                        "createdAt": stamp,
                    });
                    if let Some(ref fp) = e.tool_fingerprint {
                        call_rec["toolFingerprint"] = json!(fp);
                    }
                    if e.is_oversized {
                        call_rec["argumentsOversized"] = json!(true);
                    }
                    if scheduling_enabled {
                        call_rec["schedule"] = json!({"batchRef": req_ref, "callId": e.call_id});
                    }
                    changes.push(call_change(call_rec));
                }
                st.commit_changes(&changes)?;
                Ok(())
            })?;

            // ==================== PHASE 4..7: Tool Batch Execution ====================
            if !batch_entries.is_empty() {
                self.execute_tool_batch(
                    turn_id,
                    request_id,
                    &req_ref,
                    batch_entries,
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
                    SettleCandidate::Reply {
                        text: outcome.text,
                        model: model_key,
                        response_ref: req_ref,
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

    fn boundary_commit(
        &self,
        turn_id: &str,
        request_id: &str,
        pinned_core: &Arc<HostSurfaceSnapshot>,
    ) -> Result<BoundaryResult> {
        self.session.with_state(|st| -> Result<BoundaryResult> {
            if *self.cancel_rx.borrow() {
                return Ok(BoundaryResult {
                    action: BoundaryAction::Cancelled,
                    conv: Value::Null,
                });
            }
            let Some(conv) = st.get_conversation(&self.cid) else {
                return Ok(BoundaryResult {
                    action: BoundaryAction::Cancelled,
                    conv: Value::Null,
                });
            };
            if conv["lifecycle"].as_str() == Some("closed") {
                return Ok(BoundaryResult {
                    action: BoundaryAction::Cancelled,
                    conv: Value::Null,
                });
            }
            let pk = conv["profileKey"].as_str().unwrap_or_default();
            let profile = pinned_core
                .profiles
                .get(pk)
                .ok_or_else(|| Error::new("unknown-profile", 404).with_details(json!({"profileId": pk})))?;
            let limits = st.effective_limits(profile);
            let mut updated = conv;
            let mut changes: Vec<Value> = Vec::new();
            let initial_cursor = updated["messageCount"].as_u64().unwrap_or(0);
            let mut cursor = initial_cursor;
            let stamp = now();

            // 1. Drain stagedBackfills
            if let Some(staged) = updated["stagedBackfills"]
                .as_array()
                .filter(|a| !a.is_empty())
                .cloned()
            {
                for ex in staged {
                    let (a_msg, t_msg) =
                        materialize_synthetic_pair(&ex, cursor, Some(turn_id), Some(request_id));
                    changes.push(message_change(&self.cid, a_msg));
                    changes.push(message_change(&self.cid, t_msg));
                    cursor += 2;
                }
                updated["stagedBackfills"] = json!([]);
            }

            // 2. Claim queued inbox messages as paired synthetic exchanges
            let (inbox_ch, inbox_msgs, next_cursor_inbox) = drain_inbox_to_synthetic_changes(
                st.journal.records(),
                &self.cid,
                cursor,
                Some(turn_id),
                Some(request_id),
            );
            cursor = next_cursor_inbox;
            if !inbox_ch.is_empty() {
                changes.extend(inbox_ch);
                for im in inbox_msgs {
                    changes.push(message_change(&self.cid, im));
                }
            }

            // 2.5. P0-4 / P1-3: Durably materialize undelivered late-settled scheduled tool results!
            let (sched_call_ch, sched_msgs, next_cursor) = materialize_late_scheduling_results(
                st.journal.records(),
                &self.cid,
                turn_id,
                request_id,
                cursor,
            );
            cursor = next_cursor;
            if !sched_call_ch.is_empty() {
                changes.extend(sched_call_ch);
                for sm in sched_msgs {
                    changes.push(message_change(&self.cid, sm));
                }
            }

            // 3. Drain interrupt directives (takes precedence over steer!)
            let (pending_ints, pending_steers) = {
                let mut g = self.state.lock().unwrap();
                let ints = std::mem::take(&mut g.interrupt_queue);
                // P1-2: Reset interrupt_tx UNDER self.state lock so concurrent enqueue_interrupt cannot lose its edge!
                if !ints.is_empty() {
                    let _ = self.interrupt_tx.send(false);
                }
                let has_empty_int = ints.iter().last().is_some_and(|i| i.behaviors.is_empty());
                let steers = if has_empty_int {
                    Vec::new()
                } else {
                    std::mem::take(&mut g.steer_queue)
                };
                (ints, steers)
            };

            let mut should_pause_interrupt = false;
            for item in pending_ints {
                let pd_key = format!("conv:{}:pending-directive:{}", self.cid, item.request_id);
                let pd_existing = st
                    .journal
                    .records()
                    .get(&pd_key)
                    .filter(|v| v.is_object())
                    .cloned();
                // P1-2: Skip if already absorbed (e.g., by drain_one_follow_up across turn transition)!
                if pd_existing
                    .as_ref()
                    .is_some_and(|pd| pd["status"].as_str() != Some("queued"))
                {
                    continue;
                }
                if item.behaviors.is_empty() {
                    should_pause_interrupt = true;
                } else {
                    should_pause_interrupt = false;
                    updated["activeBinding"] =
                        apply_binding_behaviors(&updated["activeBinding"], &item.behaviors);
                    for b in &item.behaviors {
                        if b["type"].as_str() == Some("message") {
                            let mut mrec = json!({
                                "index": cursor,
                                "role": "user",
                                "content": b["content"],
                                "turnId": turn_id,
                                "requestId": item.request_id,
                                "createdAt": stamp,
                            });
                            if let Some(parts) = b.get("parts") {
                                mrec["parts"] = parts.clone();
                            }
                            changes.push(message_change(&self.cid, mrec));
                            cursor += 1;
                        }
                    }
                }
                if let Some(mut upd_pd) = pd_existing {
                    upd_pd["status"] = json!("absorbed");
                    upd_pd["absorbedAt"] = json!(stamp);
                    changes.push(pending_directive_change(upd_pd));
                }
            }

            // 4. Drain steer directives (NEVER drain followUpQueue mid-Turn! P0-6!)
            if !should_pause_interrupt {
                for item in pending_steers {
                    let pd_key =
                        format!("conv:{}:pending-directive:{}", self.cid, item.request_id);
                    let pd_existing = st
                        .journal
                        .records()
                        .get(&pd_key)
                        .filter(|v| v.is_object())
                        .cloned();
                    // P1-2: Skip if already absorbed by post-turn drain!
                    if pd_existing
                        .as_ref()
                        .is_some_and(|pd| pd["status"].as_str() != Some("queued"))
                    {
                        continue;
                    }
                    updated["activeBinding"] =
                        apply_binding_behaviors(&updated["activeBinding"], &item.behaviors);
                    for b in &item.behaviors {
                        if b["type"].as_str() == Some("message") {
                            let mut mrec = json!({
                                "index": cursor,
                                "role": "user",
                                "content": b["content"],
                                "turnId": turn_id,
                                "requestId": item.request_id,
                                "createdAt": stamp,
                            });
                            if let Some(parts) = b.get("parts") {
                                mrec["parts"] = parts.clone();
                            }
                            changes.push(message_change(&self.cid, mrec));
                            cursor += 1;
                        }
                    }
                    if let Some(mut upd_pd) = pd_existing {
                        upd_pd["status"] = json!("absorbed");
                        upd_pd["absorbedAt"] = json!(stamp);
                        changes.push(pending_directive_change(upd_pd));
                    }
                }
            }

            if cursor > initial_cursor {
                let mut g = self.state.lock().unwrap();
                g.accepted_contract_output = None;
                g.pending_settle_candidate = None;
            }

            // 5. Check pause from empty interrupt([])
            if should_pause_interrupt {
                updated["messageCount"] = json!(cursor);
                updated["lifecycle"] = json!("paused");
                updated["pauseReason"] = json!("user_interrupt");
                if let Some(obj) = updated.as_object_mut() {
                    obj.remove("pauseNote");
                }
                updated["updatedAt"] = json!(stamp);
                changes.push(conversation_change(updated.clone()));
                st.commit_changes(&changes)?;
                return Ok(BoundaryResult {
                    action: BoundaryAction::Pause,
                    conv: updated,
                });
            }

            // 6. Check Tier 3 cumulative maxSessionTokens watermark -> Paused(quota_paused)
            if let Some(max_sess_tok) = limits.max_session_tokens {
                let usage_now = project_usage(st.journal.records(), None, None, st.journal.seq())
                    ["totals"]["tokens"]["total"]
                    .as_u64()
                    .unwrap_or(0);
                if usage_now >= max_sess_tok {
                    updated["messageCount"] = json!(cursor);
                    updated["lifecycle"] = json!("paused");
                    updated["pauseReason"] = json!("quota_paused");
                    if let Some(obj) = updated.as_object_mut() {
                        obj.remove("pauseNote");
                    }
                    updated["updatedAt"] = json!(stamp);
                    changes.push(conversation_change(updated.clone()));
                    st.commit_changes(&changes)?;
                    return Ok(BoundaryResult {
                        action: BoundaryAction::Pause,
                        conv: updated,
                    });
                }
            }

            if !changes.is_empty() {
                updated["messageCount"] = json!(cursor);
                updated["updatedAt"] = json!(stamp);
                changes.push(conversation_change(updated.clone()));
                st.commit_changes(&changes)?;
            }

            Ok(BoundaryResult {
                action: BoundaryAction::Continue,
                conv: updated,
            })
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_tool_batch(
        self: &Arc<Self>,
        turn_id: &str,
        request_id: &str,
        response_ref: &str,
        batch_entries: Vec<BatchEntry>,
        scheduling_enabled: bool,
        profile: &ProfileDefinition,
        sched_turn: &Arc<SchedulingTurn>,
        pinned_core: &Arc<HostSurfaceSnapshot>,
    ) -> Result<()> {
        self.set_phase("BatchAdmit");
        let (batch_abort_tx, batch_abort_rx) = watch::channel(false);
        self.state.lock().unwrap().batch_abort_tx = Some(batch_abort_tx);

        let batch_terminal: Arc<Mutex<HashMap<String, TerminalReceipt>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let non_ack_refs: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
        let mut all_done_rxs: Vec<watch::Receiver<bool>> = Vec::new();
        let mut scheduled_batch: Vec<ScheduledCall> = Vec::new();
        let serial_set: HashSet<String> = profile
            .tool_scheduling
            .as_ref()
            .map(|s| s.serial_tools.iter().cloned().collect())
            .unwrap_or_default();
        let limits = self
            .session
            .with_state(|st| Ok(st.effective_limits(profile)))?;

        let commit_call_terminal_with_parts = {
            let sess = Arc::clone(&self.session);
            let cid = self.cid.clone();
            let tid = turn_id.to_owned();
            let rid = request_id.to_owned();
            let rref = response_ref.to_owned();
            let bt = Arc::clone(&batch_terminal);
            let st_ref = Arc::clone(sched_turn);
            Arc::new(
                move |entry: &BatchEntry,
                      status: &str,
                      content: String,
                      receipt_parts: Option<Vec<Value>>,
                      is_error: bool,
                      prepared: Option<&Value>,
                      evidence: Option<Value>,
                      continuation: Option<Value>,
                      error: Option<Value>,
                      interaction_id: Option<&str>,
                      dispatch_started: Option<bool>| {
                    let _ = sess.with_state(|st| -> Result<()> {
                        let existing = st
                            .journal
                            .records()
                            .get(&format!("call:{}", entry.call_ref))
                            .filter(|v| v.is_object())
                            .cloned();
                        let order = if scheduling_enabled {
                            Some(next_schedule_terminal_order(st.journal.records(), &tid))
                        } else {
                            None
                        };
                        let prep_val = if let Some(p) = prepared {
                            reference_prepared(p, sess.artifacts_dir())
                        } else {
                            existing
                                .as_ref()
                                .and_then(|e| e.get("prepared").cloned())
                                .unwrap_or(Value::Null)
                        };
                        let disp = dispatch_started.unwrap_or_else(|| {
                            existing
                                .as_ref()
                                .and_then(|e| e["dispatchStarted"].as_bool())
                                .unwrap_or(false)
                        });
                        let created = existing
                            .as_ref()
                            .and_then(|e| e["createdAt"].as_str().map(str::to_owned))
                            .unwrap_or_else(now);
                        let mut next_rec = json!({
                            "callRef": entry.call_ref,
                            "callId": entry.call_id,
                            "conversationId": cid,
                            "name": entry.name,
                            "rawArguments": entry.persisted_raw_arguments,
                            "prepared": prep_val,
                            "status": status,
                            "dispatchStarted": disp,
                            "turnId": tid,
                            "requestId": rid,
                            "receiptContent": content,
                            "receiptIsError": is_error,
                            "createdAt": created,
                            "finishedAt": now(),
                        });
                        if let Some(fp) = entry.tool_fingerprint.as_deref().or_else(|| {
                            existing
                                .as_ref()
                                .and_then(|e| e["toolFingerprint"].as_str())
                        }) {
                            next_rec["toolFingerprint"] = json!(fp);
                        }
                        if let Some(ref rp) = receipt_parts
                            && !is_error
                        {
                            next_rec["receiptParts"] = Value::Array(rp.clone());
                        }
                        if entry.is_oversized {
                            next_rec["argumentsOversized"] = json!(true);
                        }
                        if let Some(ev) = evidence {
                            next_rec["evidence"] = ev;
                        }
                        if let Some(cont) = continuation {
                            next_rec["continuation"] = cont;
                        }
                        if let Some(err) = error {
                            next_rec["error"] = err;
                        }
                        let eff_inter = interaction_id.map(str::to_owned).or_else(|| {
                            existing
                                .as_ref()
                                .and_then(|e| e["interactionId"].as_str().map(str::to_owned))
                        });
                        if let Some(iid) = eff_inter {
                            next_rec["interactionId"] = json!(iid);
                        }
                        if scheduling_enabled {
                            let mut prev_sched = existing
                                .as_ref()
                                .and_then(|e| e.get("schedule").cloned())
                                .filter(|v| v.is_object())
                                .unwrap_or_else(|| json!({"batchRef": rref, "callId": entry.call_id}));
                            prev_sched["content"] = json!(content);
                            if let Some(o) = order {
                                prev_sched["terminalOrder"] = json!(o);
                            }
                            next_rec["schedule"] = prev_sched;
                        }
                        st.commit_changes(&[call_change(next_rec)])?;
                        Ok(())
                    });
                    bt.lock().unwrap().insert(
                        entry.call_ref.clone(),
                        TerminalReceipt {
                            content,
                            parts: receipt_parts,
                            is_error,
                        },
                    );
                    st_ref.notify();
                },
            )
        };

        let commit_call_terminal = {
            let inner = Arc::clone(&commit_call_terminal_with_parts);
            Arc::new(
                move |entry: &BatchEntry,
                      status: &str,
                      content: String,
                      is_error: bool,
                      prepared: Option<&Value>,
                      evidence: Option<Value>,
                      continuation: Option<Value>,
                      error: Option<Value>,
                      interaction_id: Option<&str>,
                      dispatch_started: Option<bool>| {
                    inner(
                        entry,
                        status,
                        content,
                        None,
                        is_error,
                        prepared,
                        evidence,
                        continuation,
                        error,
                        interaction_id,
                        dispatch_started,
                    );
                },
            )
        };

        let fail_immediately = |entry: &BatchEntry, code: &str, msg: &str| {
            commit_call_terminal(
                entry,
                "failed",
                error_content(code, Some(msg)),
                true,
                None,
                None,
                None,
                Some(json!({"code": code, "message": msg})),
                None,
                Some(false),
            );
        };

        // Lane 5 exclusivity check: `submit_turn_output` MUST be called alone in its own batch!
        let has_submit = batch_entries
            .iter()
            .any(|e| e.name == SUBMIT_TURN_OUTPUT_NAME);
        if has_submit && batch_entries.len() > 1 {
            for entry in &batch_entries {
                fail_immediately(
                    entry,
                    "invalid-tool-batch",
                    "submit_turn_output must be called alone in its own tool batch without sibling tool calls.",
                );
            }
            self.commit_batch_receipts(
                turn_id,
                request_id,
                &batch_entries,
                &batch_terminal,
                scheduling_enabled,
            )?;
            self.state.lock().unwrap().batch_abort_tx = None;
            return Ok(());
        }

        for entry in batch_entries.clone() {
            if entry.is_oversized {
                fail_immediately(
                    &entry,
                    "tool-arguments-too-large",
                    "Tool arguments exceed the 1 MiB byte bound.",
                );
                continue;
            }
            let Some(tdef) = entry.def.clone() else {
                fail_immediately(
                    &entry,
                    "unknown-tool",
                    &format!("Tool '{}' is not available on this conversation.", entry.name),
                );
                continue;
            };

            // 1. Lane 5 (`submit_turn_output`)
            if tdef.system.as_deref() == Some("submit-output") {
                non_ack_refs.lock().unwrap().insert(entry.call_ref.clone());
                let (done_tx, done_rx) = watch::channel(false);
                all_done_rxs.push(done_rx);

                let e_start = entry.clone();
                let nar_start = Arc::clone(&non_ack_refs);
                let dtx_start = done_tx.clone();
                let cct_start = Arc::clone(&commit_call_terminal);
                let drv_start = Arc::clone(self);
                let prof_start = profile.clone();
                let tid_s = turn_id.to_owned();
                let babort_s = batch_abort_rx.clone();
                let tool_timeout = limits.tool_execution_timeout_ms;

                let start_fn = Box::new(move |call_cancel: watch::Receiver<bool>| {
                    Box::pin(async move {
                        let _guard = CallDoneGuard::new(
                            e_start.call_ref.clone(),
                            nar_start,
                            dtx_start,
                        );
                        if *call_cancel.borrow() || *babort_s.borrow() {
                            if !*drv_start.cancel_rx.borrow() {
                                cct_start(
                                    &e_start,
                                    "not-executed",
                                    error_content("cancelled", Some("Tool call cancelled before execution started.")),
                                    true,
                                    None,
                                    None,
                                    None,
                                    Some(json!({"code": "cancelled"})),
                                    None,
                                    Some(false),
                                );
                            }
                            return;
                        }
                        // P0-4: If earlier scheduled tools settled while submit_turn_output waited, let model review them!
                        if scheduling_enabled {
                            let has_late = drv_start
                                .session
                                .with_state(|st| {
                                    Ok(!collect_undelivered_late_settled(
                                        st.journal.records(),
                                        &drv_start.cid,
                                        &tid_s,
                                    )
                                    .is_empty())
                                })
                                .unwrap_or(false);
                            if has_late {
                                cct_start(
                                    &e_start,
                                    "failed",
                                    error_content(
                                        "pending-tool-results",
                                        Some("Earlier scheduled tool calls have now settled; review their results before submitting final output."),
                                    ),
                                    true,
                                    None,
                                    None,
                                    None,
                                    Some(json!({"code": "pending-tool-results"})),
                                    None,
                                    Some(true),
                                );
                                return;
                            }
                        }
                        let conv_opt = drv_start
                            .session
                            .with_state(|st| Ok(st.get_conversation(&drv_start.cid)))
                            .ok()
                            .flatten();
                        let ctx = TurnValidationContext {
                            session_id: drv_start.session.session_id().to_owned(),
                            conversation_id: drv_start.cid.clone(),
                            parent_conversation_id: conv_opt
                                .as_ref()
                                .and_then(|c| c["parentId"].as_str().map(str::to_owned)),
                            depth: conv_opt
                                .as_ref()
                                .and_then(|c| c["depth"].as_u64())
                                .unwrap_or(0) as u32,
                            profile_key: conv_opt
                                .as_ref()
                                .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                                .unwrap_or_default(),
                            conversation_metadata: conv_opt
                                .as_ref()
                                .and_then(|c| c.get("metadata").filter(|v| v.is_object()).cloned()),
                            turn_id: tid_s,
                            call_ref: e_start.call_ref.clone(),
                        };
                        let ev = evaluate_turn_output(
                            &prof_start.completion,
                            &e_start.raw_arguments,
                            ctx,
                            tool_timeout,
                        )
                        .await;
                        if ev.accepted {
                            let out_val = ev.output.unwrap_or(Value::Null);
                            drv_start.state.lock().unwrap().accepted_contract_output =
                                Some(out_val.clone());
                            cct_start(
                                &e_start,
                                "succeeded",
                                ev.receipt_content,
                                false,
                                None,
                                Some(json!({"value": out_val})),
                                None,
                                None,
                                None,
                                Some(true),
                            );
                        } else {
                            cct_start(
                                &e_start,
                                "failed",
                                ev.receipt_content,
                                true,
                                None,
                                None,
                                None,
                                Some(json!({"code": ev.code, "message": ev.feedback})),
                                None,
                                Some(true),
                            );
                        }
                    }) as BoxFuture<()>
                });

                let e_cq = entry.clone();
                let nar_cq = Arc::clone(&non_ack_refs);
                let cct_cq = Arc::clone(&commit_call_terminal);
                let cancel_queued = Box::new(move || {
                    cct_cq(
                        &e_cq,
                        "not-executed",
                        error_content("cancelled", Some("Queued tool call was cancelled.")),
                        true,
                        None,
                        None,
                        None,
                        Some(json!({"code": "cancelled"})),
                        None,
                        Some(false),
                    );
                    nar_cq.lock().unwrap().remove(&e_cq.call_ref);
                    let _ = done_tx.send(true);
                });

                scheduled_batch.push(ScheduledCall {
                    call_ref: entry.call_ref,
                    mode: LaneMode::Serial,
                    start: start_fn,
                    cancel_queued: Some(cancel_queued),
                });
                continue;
            }

            // Parse JSON arguments for all other tools.
            let raw_parsed: Value = match serde_json::from_str(&entry.raw_arguments) {
                Ok(v) => v,
                Err(_) => {
                    fail_immediately(
                        &entry,
                        "invalid-arguments",
                        "Tool arguments must be valid JSON.",
                    );
                    continue;
                }
            };

            // 2. Lane 2 (`ask_user`)
            if tdef.system.as_deref() == Some("ask-user") || entry.name == ASK_USER_TOOL_NAME {
                let allow_ask = self
                    .session
                    .with_state(|st| {
                        Ok(st
                            .get_conversation(&self.cid)
                            .and_then(|c| c["activeBinding"]["allowAskUser"].as_bool())
                            .unwrap_or(false))
                    })
                    .unwrap_or(false);
                if !allow_ask {
                    fail_immediately(
                        &entry,
                        "ask-user-not-allowed",
                        "ask_user is disabled on this conversation.",
                    );
                    continue;
                }
                let ask_args = match parse_ask_user_arguments(&raw_parsed) {
                    Ok(a) => a,
                    Err(_) => {
                        fail_immediately(&entry, "invalid-arguments", "Invalid ask_user arguments.");
                        continue;
                    }
                };
                non_ack_refs.lock().unwrap().insert(entry.call_ref.clone());
                let (done_tx, done_rx) = watch::channel(false);
                all_done_rxs.push(done_rx);

                let e_start = entry.clone();
                let args_start = ask_args.clone();
                let nar_start = Arc::clone(&non_ack_refs);
                let dtx_start = done_tx.clone();
                let cct_start = Arc::clone(&commit_call_terminal);
                let drv_start = Arc::clone(self);
                let prof_start = profile.clone();
                let tid_s = turn_id.to_owned();
                let rid_s = request_id.to_owned();
                let rref_s = response_ref.to_owned();
                let babort_s = batch_abort_rx.clone();

                let start_fn = Box::new(move |call_cancel: watch::Receiver<bool>| {
                    Box::pin(async move {
                        let _guard = CallDoneGuard::new(
                            e_start.call_ref.clone(),
                            nar_start,
                            dtx_start,
                        );
                        let _susp = drv_start.enter_suspend_phase();
                        let _hitl = drv_start.quota_tracker.enter_hitl_wait();
                        if *call_cancel.borrow() || *babort_s.borrow() {
                            if !*drv_start.cancel_rx.borrow() {
                                cct_start(
                                    &e_start,
                                    "not-executed",
                                    error_content("cancelled", Some("ask_user cancelled before start.")),
                                    true,
                                    Some(&args_start),
                                    None,
                                    None,
                                    Some(json!({"code": "cancelled"})),
                                    None,
                                    Some(false),
                                );
                            }
                            return;
                        }
                        let hitl_cfg = prof_start.human_interaction.as_ref();
                        let timeout_ms = args_start["timeoutMs"]
                            .as_u64()
                            .or_else(|| hitl_cfg.and_then(|h| h.ask_timeout_ms))
                            .unwrap_or(DEFAULT_ASK_TIMEOUT_MS);
                        let timeout_behavior = hitl_cfg
                            .and_then(|h| h.on_ask_timeout.as_deref())
                            .unwrap_or("return_timeout_notice");
                        let mut payload_obj = json!({"question": args_start["question"]});
                        for k in ["options", "multiSelect", "responseSchema"] {
                            if let Some(v) = args_start.get(k) {
                                payload_obj[k] = v.clone();
                            }
                        }

                        let prep_ref = reference_prepared(&args_start, drv_start.session.artifacts_dir());
                        let created = drv_start.session.interactions().create_pending(
                            &drv_start.session,
                            &drv_start.cid,
                            &tid_s,
                            &e_start.call_ref,
                            "ask_user",
                            payload_obj,
                            timeout_ms,
                            timeout_behavior,
                            |iid| {
                                let mut c = json!({
                                    "callRef": e_start.call_ref,
                                    "callId": e_start.call_id,
                                    "conversationId": drv_start.cid,
                                    "name": e_start.name,
                                    "rawArguments": e_start.persisted_raw_arguments,
                                    "prepared": prep_ref,
                                    "status": "running",
                                    "dispatchStarted": true,
                                    "interactionId": iid,
                                    "turnId": tid_s,
                                    "requestId": rid_s,
                                });
                                if scheduling_enabled {
                                    c["schedule"] = json!({"batchRef": rref_s, "callId": e_start.call_id});
                                }
                                vec![call_change(c)]
                            },
                        );
                        let Ok((inter_rec, settled_rx)) = created else {
                            cct_start(
                                &e_start,
                                "failed",
                                error_content("tool-error", Some("Failed to create ask_user interaction.")),
                                true,
                                Some(&args_start),
                                None,
                                None,
                                Some(json!({"code": "tool-error"})),
                                None,
                                Some(false),
                            );
                            return;
                        };
                        let iid = inter_rec["interactionId"].as_str().unwrap_or_default().to_owned();
                        let state_notify = drv_start.session.state_notifier();
                        let mut outcome = await_ask_user_or_interrupt(
                            settled_rx,
                            &call_cancel,
                            &babort_s,
                            &drv_start.cancel_rx,
                            &drv_start.interrupt_rx,
                            &state_notify,
                            || drv_start.has_interruptive_boundary(),
                        )
                        .await;
                        if outcome.is_none() {
                            // R2-P1-6: Atomically cancel pending OR read authoritative already-settled record
                            // so a concurrent `200 OK` human resolve is NEVER overwritten as cancelled!
                            outcome = drv_start
                                .session
                                .interactions()
                                .cancel_one(&iid, "interrupted")
                                .ok()
                                .flatten();
                        }
                        match outcome {
                            None => {
                                if !*drv_start.cancel_rx.borrow() {
                                    cct_start(
                                        &e_start,
                                        "failed",
                                        error_content("cancelled", Some("ask_user interaction was interrupted.")),
                                        true,
                                        Some(&args_start),
                                        None,
                                        None,
                                        Some(json!({"code": "cancelled"})),
                                        Some(&iid),
                                        Some(true),
                                    );
                                }
                            }
                            Some(rec) if rec["status"].as_str() == Some("cancelled") => {
                                if !*drv_start.cancel_rx.borrow() {
                                    cct_start(
                                        &e_start,
                                        "failed",
                                        error_content("cancelled", Some("ask_user interaction was cancelled.")),
                                        true,
                                        Some(&args_start),
                                        None,
                                        None,
                                        Some(json!({"code": "cancelled"})),
                                        Some(&iid),
                                        Some(true),
                                    );
                                }
                            }
                            Some(rec) if rec["status"].as_str() == Some("expired") => {
                                let (content, is_err, val) = if timeout_behavior == "fail_tool" {
                                    ask_user_fail_timeout_receipt()
                                } else {
                                    ask_user_timeout_receipt()
                                };
                                cct_start(
                                    &e_start,
                                    if is_err { "failed" } else { "succeeded" },
                                    content,
                                    is_err,
                                    Some(&args_start),
                                    if is_err { None } else { Some(json!({"value": val})) },
                                    None,
                                    if is_err { Some(json!({"code": "ask-user-timed-out"})) } else { None },
                                    Some(&iid),
                                    Some(true),
                                );
                            }
                            Some(rec) => {
                                let mut res_payload = json!({
                                    "status": "answered",
                                    "interactionId": iid,
                                });
                                if let Some(res_obj) = rec["resolution"].as_object() {
                                    for (k, v) in res_obj {
                                        res_payload[k] = v.clone();
                                    }
                                }
                                cct_start(
                                    &e_start,
                                    "succeeded",
                                    res_payload.to_string(),
                                    false,
                                    Some(&args_start),
                                    Some(json!({"value": res_payload})),
                                    None,
                                    None,
                                    Some(&iid),
                                    Some(true),
                                );
                            }
                        }
                    }) as BoxFuture<()>
                });

                let e_cq = entry.clone();
                let args_cq = ask_args;
                let nar_cq = Arc::clone(&non_ack_refs);
                let cct_cq = Arc::clone(&commit_call_terminal);
                let cancel_queued = Box::new(move || {
                    cct_cq(
                        &e_cq,
                        "not-executed",
                        error_content("cancelled", Some("Queued ask_user cancelled.")),
                        true,
                        Some(&args_cq),
                        None,
                        None,
                        Some(json!({"code": "cancelled"})),
                        None,
                        Some(false),
                    );
                    nar_cq.lock().unwrap().remove(&e_cq.call_ref);
                    let _ = done_tx.send(true);
                });

                scheduled_batch.push(ScheduledCall {
                    call_ref: entry.call_ref,
                    mode: LaneMode::Suspend,
                    start: start_fn,
                    cancel_queued: Some(cancel_queued),
                });
                continue;
            }

            // 3. Cross-conversation collaboration tools (`observe`, `spawn`, `send`, `cancel`, `ask`)
            if tdef.system.as_deref() == Some("conversation") {
                if entry.name == "conversation_observe" {
                    let obs_args = match parse_observe_arguments(&raw_parsed) {
                        Ok(a) => a,
                        Err(_) => {
                            fail_immediately(
                                &entry,
                                "invalid-arguments",
                                "Invalid conversation_observe arguments.",
                            );
                            continue;
                        }
                    };
                    let is_wait = obs_args["wait"].as_bool() == Some(true);
                    if !is_wait {
                        non_ack_refs.lock().unwrap().insert(entry.call_ref.clone());
                        let (done_tx, done_rx) = watch::channel(false);
                        all_done_rxs.push(done_rx);

                        let e_s = entry.clone();
                        let oa_s = obs_args.clone();
                        let nar_s = Arc::clone(&non_ack_refs);
                        let dtx_s = done_tx.clone();
                        let cct_s = Arc::clone(&commit_call_terminal);
                        let drv_s = Arc::clone(self);

                        let start_fn = Box::new(move |call_cancel: watch::Receiver<bool>| {
                            Box::pin(async move {
                                let _guard =
                                    CallDoneGuard::new(e_s.call_ref.clone(), nar_s, dtx_s);
                                let wake = drv_s.session.state_notifier();
                                let res = run_conversation_observe(
                                    &oa_s,
                                    &drv_s.cid,
                                    &call_cancel,
                                    |req| drv_s.session.resolve_observe_targets(&drv_s.cid, req),
                                    |tid| drv_s.session.snapshot_observe_item(&drv_s.cid, tid),
                                    |i| {
                                        drv_s
                                            .session
                                            .with_state(|st| {
                                                Ok(has_wakeable_inbox(st.journal.records(), i))
                                            })
                                            .unwrap_or(false)
                                    },
                                    || drv_s.has_interruptive_boundary(),
                                    wake,
                                    None,
                                )
                                .await;
                                match res {
                                    Ok(v) => cct_s(
                                        &e_s,
                                        "succeeded",
                                        v.to_string(),
                                        false,
                                        Some(&oa_s),
                                        Some(json!({"value": v})),
                                        None,
                                        None,
                                        None,
                                        Some(true),
                                    ),
                                    Err(err) => cct_s(
                                        &e_s,
                                        "failed",
                                        error_content(&err.code, Some(&err.to_string())),
                                        true,
                                        Some(&oa_s),
                                        None,
                                        None,
                                        Some(json!({"code": err.code})),
                                        None,
                                        Some(true),
                                    ),
                                }
                            }) as BoxFuture<()>
                        });

                        let e_cq = entry.clone();
                        let oa_cq = obs_args;
                        let nar_cq = Arc::clone(&non_ack_refs);
                        let cct_cq = Arc::clone(&commit_call_terminal);
                        let cancel_queued = Box::new(move || {
                            cct_cq(
                                &e_cq,
                                "not-executed",
                                error_content("cancelled", Some("Queued observe cancelled.")),
                                true,
                                Some(&oa_cq),
                                None,
                                None,
                                Some(json!({"code": "cancelled"})),
                                None,
                                Some(false),
                            );
                            nar_cq.lock().unwrap().remove(&e_cq.call_ref);
                            let _ = done_tx.send(true);
                        });
                        scheduled_batch.push(ScheduledCall {
                            call_ref: entry.call_ref,
                            mode: LaneMode::Control,
                            start: start_fn,
                            cancel_queued: Some(cancel_queued),
                        });
                        continue;
                    }

                    // Lane 2 (`SuspendWait`): synchronous WaitGraph check at BatchAdmit!
                    let explicit_ids: Option<Vec<String>> = obs_args
                        .get("conversationIds")
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|v| v.as_str().map(str::to_owned))
                                .collect()
                        });
                    let target_ids = self
                        .session
                        .resolve_observe_targets(&self.cid, explicit_ids.as_deref());
                    let mut missing = None;
                    for tid in &target_ids {
                        if self.session.snapshot_observe_item(&self.cid, tid).is_none() {
                            missing = Some(tid.clone());
                            break;
                        }
                    }
                    if let Some(m) = missing {
                        fail_immediately(
                            &entry,
                            "conversation-not-found",
                            &format!("Unknown target conversation '{m}' for observe."),
                        );
                        continue;
                    }
                    let pre_lease = if !target_ids.is_empty() {
                        match self
                            .session
                            .wait_graph()
                            .try_acquire_wait_edge(&self.cid, &target_ids)
                        {
                            Ok(lease) => Some(lease),
                            Err(err) => {
                                fail_immediately(
                                    &entry,
                                    &err.code,
                                    "Cyclic cross-conversation wait detected (deadlock-detected).",
                                );
                                continue;
                            }
                        }
                    } else {
                        None
                    };

                    non_ack_refs.lock().unwrap().insert(entry.call_ref.clone());
                    let (done_tx, done_rx) = watch::channel(false);
                    all_done_rxs.push(done_rx);

                    let e_s = entry.clone();
                    let oa_s = obs_args.clone();
                    let tids_s = target_ids;
                    let nar_s = Arc::clone(&non_ack_refs);
                    let dtx_s = done_tx.clone();
                    let cct_s = Arc::clone(&commit_call_terminal);
                    let drv_s = Arc::clone(self);
                    let shared_lease = Arc::new(Mutex::new(pre_lease));
                    let lease_start = Arc::clone(&shared_lease);

                    let start_fn = Box::new(move |call_cancel: watch::Receiver<bool>| {
                        Box::pin(async move {
                            let _guard = CallDoneGuard::new(e_s.call_ref.clone(), nar_s, dtx_s);
                            let _susp = drv_s.enter_suspend_phase();
                            let lease = lease_start.lock().unwrap().take();
                            let wake = drv_s.session.state_notifier();
                            let res = run_conversation_observe(
                                &oa_s,
                                &drv_s.cid,
                                &call_cancel,
                                |_| tids_s.clone(),
                                |tid| drv_s.session.snapshot_observe_item(&drv_s.cid, tid),
                                |i| {
                                    drv_s
                                        .session
                                        .with_state(|st| {
                                            Ok(has_wakeable_inbox(st.journal.records(), i))
                                        })
                                        .unwrap_or(false)
                                },
                                || drv_s.has_interruptive_boundary(),
                                wake,
                                lease,
                            )
                            .await;
                            match res {
                                Ok(v) => cct_s(
                                    &e_s,
                                    "succeeded",
                                    v.to_string(),
                                    false,
                                    Some(&oa_s),
                                    Some(json!({"value": v})),
                                    None,
                                    None,
                                    None,
                                    Some(true),
                                ),
                                Err(err) => cct_s(
                                    &e_s,
                                    "failed",
                                    error_content(&err.code, Some(&err.to_string())),
                                    true,
                                    Some(&oa_s),
                                    None,
                                    None,
                                    Some(json!({"code": err.code})),
                                    None,
                                    Some(true),
                                ),
                            }
                        }) as BoxFuture<()>
                    });

                    let e_cq = entry.clone();
                    let oa_cq = obs_args;
                    let nar_cq = Arc::clone(&non_ack_refs);
                    let cct_cq = Arc::clone(&commit_call_terminal);
                    let lease_cq = shared_lease;
                    let cancel_queued = Box::new(move || {
                        drop(lease_cq.lock().unwrap().take());
                        cct_cq(
                            &e_cq,
                            "not-executed",
                            error_content("cancelled", Some("Queued observe wait cancelled.")),
                            true,
                            Some(&oa_cq),
                            None,
                            None,
                            Some(json!({"code": "cancelled"})),
                            None,
                            Some(false),
                        );
                        nar_cq.lock().unwrap().remove(&e_cq.call_ref);
                        let _ = done_tx.send(true);
                    });

                    scheduled_batch.push(ScheduledCall {
                        call_ref: entry.call_ref,
                        mode: LaneMode::Suspend,
                        start: start_fn,
                        cancel_queued: Some(cancel_queued),
                    });
                    continue;
                }

                // spawn / send / cancel (Lane 1 control) & ask (Lane 3 parallel + WaitGraph!)
                let is_ask = entry.name == "conversation_ask";
                let mut parsed_ask: Option<Value> = None;
                let mut pre_ask_lease = None;
                if is_ask {
                    let pa = match parse_ask_arguments(&raw_parsed) {
                        Ok(a) => a,
                        Err(_) => {
                            fail_immediately(
                                &entry,
                                "invalid-arguments",
                                "Invalid conversation_ask arguments.",
                            );
                            continue;
                        }
                    };
                    let target_id = pa["targetId"].as_str().unwrap_or_default().to_owned();
                    if target_id == self.cid {
                        fail_immediately(
                            &entry,
                            "self-target-forbidden",
                            "A conversation cannot ask itself.",
                        );
                        continue;
                    }
                    match self
                        .session
                        .wait_graph()
                        .try_acquire_wait_edge(&self.cid, &[target_id])
                    {
                        Ok(l) => pre_ask_lease = Some(l),
                        Err(err) => {
                            fail_immediately(
                                &entry,
                                &err.code,
                                "Cyclic cross-conversation ask/wait detected (deadlock-detected).",
                            );
                            continue;
                        }
                    }
                    parsed_ask = Some(pa);
                } else {
                    non_ack_refs.lock().unwrap().insert(entry.call_ref.clone());
                }

                let (done_tx, done_rx) = watch::channel(false);
                all_done_rxs.push(done_rx);

                let e_s = entry.clone();
                let rp_s = raw_parsed.clone();
                let pask_s = parsed_ask;
                let shared_ask_lease = Arc::new(Mutex::new(pre_ask_lease));
                let lease_s = Arc::clone(&shared_ask_lease);
                let nar_s = Arc::clone(&non_ack_refs);
                let dtx_s = done_tx.clone();
                let cct_s = Arc::clone(&commit_call_terminal);
                let drv_s = Arc::clone(self);
                let babort_s = batch_abort_rx.clone();
                let tid_s = turn_id.to_owned();

                let start_fn = Box::new(move |call_cancel: watch::Receiver<bool>| {
                    Box::pin(async move {
                        let _guard = CallDoneGuard::new(e_s.call_ref.clone(), nar_s, dtx_s);
                        let _lease = lease_s.lock().unwrap().take();
                        if *call_cancel.borrow() || *babort_s.borrow() {
                            cct_s(
                                &e_s,
                                "not-executed",
                                error_content("cancelled", Some("Cancelled before execution.")),
                                true,
                                Some(&rp_s),
                                None,
                                None,
                                Some(json!({"code": "cancelled"})),
                                None,
                                Some(false),
                            );
                            return;
                        }
                        let res: Result<Value> = match e_s.name.as_str() {
                            "conversation_spawn" => match parse_spawn_arguments(&rp_s) {
                                Ok(pa) => {
                                    drv_s
                                        .session
                                        .spawn_child(
                                            &drv_s.cid,
                                            &tid_s,
                                            &e_s.call_ref,
                                            &pa,
                                            &call_cancel,
                                            &babort_s,
                                        )
                                        .await
                                }
                                Err(e) => Err(e),
                            },
                            "conversation_send" => match parse_send_arguments(&rp_s) {
                                Ok(pa) => {
                                    let r = drv_s.session.with_state(|st| {
                                        let (inbox_ch, tid, msg_id, wake_mode) =
                                            prepare_conversation_send_locked(
                                                &pa,
                                                &drv_s.cid,
                                                &e_s.call_ref,
                                                st.journal.records(),
                                            )?;
                                        st.commit_changes(&[inbox_ch])?;
                                        let woke = if let Some(ref mode) = wake_mode {
                                            drv_s.session.wake_peer_locked(st, &tid, mode)
                                        } else {
                                            false
                                        };
                                        Ok(json!({
                                            "targetId": tid,
                                            "messageId": msg_id,
                                            "status": "queued",
                                            "woke": woke,
                                        }))
                                    });
                                    // P1-7: Always notify state listeners so observe(wait=True) wakes even with autoWake=False!
                                    drv_s.session.notify_state_change();
                                    r
                                }
                                Err(e) => Err(e),
                            },
                            "conversation_cancel" => match parse_cancel_arguments(&rp_s) {
                                Ok(pa) => {
                                    let tid = pa["targetId"].as_str().unwrap_or_default().to_owned();
                                    let (exists, is_desc) = drv_s
                                        .session
                                        .with_state(|st| {
                                            Ok((
                                                st.get_conversation(&tid).is_some(),
                                                crate::session::registry::is_descendant_in_records(
                                                    st.journal.records(),
                                                    &drv_s.cid,
                                                    &tid,
                                                ),
                                            ))
                                        })
                                        .unwrap_or((false, false));
                                    if !exists {
                                        Err(Error::new("conversation-not-found", 404)
                                            .with_details(json!({"conversationId": tid})))
                                    } else if !is_desc {
                                        Err(Error::new("not-descendant", 403).with_details(
                                            json!({"callerId": drv_s.cid, "targetId": tid}),
                                        ))
                                    } else {
                                        drv_s.session.cancel_conversation(&tid, true, None).await
                                    }
                                }
                                Err(e) => Err(e),
                            },
                            _ => {
                                let pa = pask_s.unwrap_or(Value::Null);
                                run_conversation_ask(&drv_s.session, &drv_s.cid, &pa).await
                            }
                        };
                        match res {
                            Ok(v) => cct_s(
                                &e_s,
                                "succeeded",
                                v.to_string(),
                                false,
                                Some(&rp_s),
                                Some(json!({"value": v})),
                                None,
                                None,
                                None,
                                Some(true),
                            ),
                            Err(err) => cct_s(
                                &e_s,
                                "failed",
                                error_content(&err.code, Some(&err.to_string())),
                                true,
                                Some(&rp_s),
                                None,
                                None,
                                Some(json!({"code": err.code})),
                                None,
                                Some(true),
                            ),
                        }
                    }) as BoxFuture<()>
                });

                let e_cq = entry.clone();
                let rp_cq = raw_parsed;
                let nar_cq = Arc::clone(&non_ack_refs);
                let cct_cq = Arc::clone(&commit_call_terminal);
                let lease_cq = shared_ask_lease;
                let cancel_queued = Box::new(move || {
                    drop(lease_cq.lock().unwrap().take());
                    cct_cq(
                        &e_cq,
                        "not-executed",
                        error_content("cancelled", Some("Queued conversation tool cancelled.")),
                        true,
                        Some(&rp_cq),
                        None,
                        None,
                        Some(json!({"code": "cancelled"})),
                        None,
                        Some(false),
                    );
                    nar_cq.lock().unwrap().remove(&e_cq.call_ref);
                    let _ = done_tx.send(true);
                });

                scheduled_batch.push(ScheduledCall {
                    call_ref: entry.call_ref,
                    mode: if is_ask {
                        LaneMode::Parallel
                    } else {
                        LaneMode::Control
                    },
                    start: start_fn,
                    cancel_queued: Some(cancel_queued),
                });
                continue;
            }

            // 4. Other built-ins (`read_artifact`, `recall_context` -> serial; `background_task(wait)` -> suspend; rest -> control)
            if let Some(sys_role) = tdef.system.clone() {
                let is_bg_wait = sys_role == "background-task"
                    && raw_parsed["action"].as_str() == Some("wait");
                let is_serial_builtin = matches!(sys_role.as_str(), "read-artifact" | "recall");
                non_ack_refs.lock().unwrap().insert(entry.call_ref.clone());
                let (done_tx, done_rx) = watch::channel(false);
                all_done_rxs.push(done_rx);

                let e_s = entry.clone();
                let rp_s = raw_parsed.clone();
                let prof_s = profile.clone();
                let nar_s = Arc::clone(&non_ack_refs);
                let dtx_s = done_tx.clone();
                let cct_s = Arc::clone(&commit_call_terminal);
                let drv_s = Arc::clone(self);
                let babort_s = batch_abort_rx.clone();
                let pinned_core_b = Arc::clone(pinned_core);

                let start_fn = Box::new(move |call_cancel: watch::Receiver<bool>| {
                    Box::pin(async move {
                        let _guard = CallDoneGuard::new(e_s.call_ref.clone(), nar_s, dtx_s);
                        let _susp = if is_bg_wait {
                            Some(drv_s.enter_suspend_phase())
                        } else {
                            None
                        };
                        if *call_cancel.borrow() || *babort_s.borrow() {
                            cct_s(
                                &e_s,
                                "not-executed",
                                error_content("cancelled", Some("Cancelled before execution.")),
                                true,
                                Some(&rp_s),
                                None,
                                None,
                                Some(json!({"code": "cancelled"})),
                                None,
                                Some(false),
                            );
                            return;
                        }
                        match drv_s
                            .execute_builtin(
                                &sys_role,
                                &rp_s,
                                &prof_s,
                                &pinned_core_b,
                                &call_cancel,
                                &babort_s,
                            )
                            .await
                        {
                            Ok((content, ev)) => cct_s(
                                &e_s,
                                "succeeded",
                                content,
                                false,
                                Some(&rp_s),
                                Some(ev),
                                None,
                                None,
                                None,
                                Some(true),
                            ),
                            Err(err) => cct_s(
                                &e_s,
                                "failed",
                                error_content(&err.code, Some(&err.to_string())),
                                true,
                                Some(&rp_s),
                                None,
                                None,
                                Some(json!({"code": err.code})),
                                None,
                                Some(true),
                            ),
                        }
                    }) as BoxFuture<()>
                });

                let e_cq = entry.clone();
                let rp_cq = raw_parsed;
                let nar_cq = Arc::clone(&non_ack_refs);
                let cct_cq = Arc::clone(&commit_call_terminal);
                let cancel_queued = Box::new(move || {
                    cct_cq(
                        &e_cq,
                        "not-executed",
                        error_content("cancelled", Some("Queued built-in cancelled.")),
                        true,
                        Some(&rp_cq),
                        None,
                        None,
                        Some(json!({"code": "cancelled"})),
                        None,
                        Some(false),
                    );
                    nar_cq.lock().unwrap().remove(&e_cq.call_ref);
                    let _ = done_tx.send(true);
                });

                let mode = if is_bg_wait {
                    LaneMode::Suspend
                } else if is_serial_builtin {
                    LaneMode::Serial
                } else {
                    LaneMode::Control
                };
                scheduled_batch.push(ScheduledCall {
                    call_ref: entry.call_ref,
                    mode,
                    start: start_fn,
                    cancel_queued: Some(cancel_queued),
                });
                continue;
            }

            // 5. Domain tools (Lane 3 parallel or Lane 4 serial + ApprovalGate + Background + Tier 2 watchdog)
            if let Some(v) = argument_violation(&tdef.parameters, &raw_parsed, "$") {
                fail_immediately(
                    &entry,
                    "invalid-arguments",
                    &format!("{}: {}", v.field, v.message),
                );
                continue;
            }
            let prepared_args = if let Some(ref parse_fn) = tdef.parse {
                match parse_fn(raw_parsed) {
                    Ok(v) => v,
                    Err(e) => {
                        fail_immediately(&entry, "invalid-arguments", &e.to_string());
                        continue;
                    }
                }
            } else {
                raw_parsed
            };

            let mode = if serial_set.contains(&tdef.name) {
                LaneMode::Serial
            } else {
                LaneMode::Parallel
            };
            let eff_policy = tdef.approval_policy.as_ref().or_else(|| {
                profile
                    .human_interaction
                    .as_ref()
                    .and_then(|h| h.approval_policy.as_ref())
            });
            let needs_approval_guard = eff_policy
                .is_some_and(|p| !matches!(p, ApprovalPolicy::Never));
            if needs_approval_guard || mode == LaneMode::Serial {
                non_ack_refs.lock().unwrap().insert(entry.call_ref.clone());
            }

            let (done_tx, done_rx) = watch::channel(false);
            all_done_rxs.push(done_rx);
            let persisted_prepared =
                reference_prepared(&prepared_args, self.session.artifacts_dir());

            let e_s = entry.clone();
            let def_s = tdef.clone();
            let pargs_s = prepared_args.clone();
            let pprep_s = persisted_prepared;
            let nar_s = Arc::clone(&non_ack_refs);
            let dtx_s = done_tx.clone();
            let cct_s = Arc::clone(&commit_call_terminal);
            let cct_parts_s = Arc::clone(&commit_call_terminal_with_parts);
            let drv_s = Arc::clone(self);
            let prof_s = profile.clone();
            let st_s = Arc::clone(sched_turn);
            let tid_s = turn_id.to_owned();
            let rid_s = request_id.to_owned();
            let rref_s = response_ref.to_owned();
            let babort_s = batch_abort_rx.clone();
            let tool_timeout_ms = limits.tool_execution_timeout_ms;
            let pinned_core_s = Arc::clone(pinned_core);

            let start_fn = Box::new(move |call_cancel: watch::Receiver<bool>| {
                Box::pin(async move {
                    let mut guard = CallDoneGuard::new(
                        e_s.call_ref.clone(),
                        Arc::clone(&nar_s),
                        dtx_s.clone(),
                    );
                    if *call_cancel.borrow()
                        || *babort_s.borrow()
                        || *drv_s.cancel_rx.borrow()
                    {
                        if !*drv_s.cancel_rx.borrow() {
                            cct_s(
                                &e_s,
                                "not-executed",
                                error_content(
                                    "cancelled",
                                    Some("Tool call cancelled before approval evaluation."),
                                ),
                                true,
                                Some(&pargs_s),
                                None,
                                None,
                                Some(json!({"code": "cancelled"})),
                                None,
                                Some(false),
                            );
                        }
                        return;
                    }

                    // Point 1 atomic pre-dispatch re-check BEFORE approval evaluation (design.md §6.3)!
                    let pre_check = drv_s.session.with_state(|st| {
                        let conv_snap = st.get_conversation(&drv_s.cid);
                        let chk = drv_s.check_tool_dispatch_allowed_locked(
                            st,
                            &pinned_core_s,
                            &e_s.name,
                            e_s.tool_fingerprint.as_deref(),
                        );
                        Ok((conv_snap, chk))
                    });
                    let (conv_snap, live_def_for_approval) = match pre_check {
                        Ok((conv_snap, DispatchCheckResult::Allowed(live_def))) => {
                            (conv_snap, live_def)
                        }
                        Ok((_, DispatchCheckResult::Disabled)) => {
                            cct_s(
                                &e_s,
                                "not-executed",
                                error_content(
                                    "tool-disabled",
                                    Some(&format!(
                                        "Tool '{}' was disabled or removed before dispatch.",
                                        e_s.name
                                    )),
                                ),
                                true,
                                Some(&pargs_s),
                                None,
                                None,
                                Some(json!({"code": "tool-disabled"})),
                                None,
                                Some(false),
                            );
                            return;
                        }
                        Ok((_, DispatchCheckResult::Changed)) => {
                            cct_s(
                                &e_s,
                                "not-executed",
                                error_content(
                                    "tool-changed",
                                    Some(&format!(
                                        "Tool '{}' definition changed before dispatch.",
                                        e_s.name
                                    )),
                                ),
                                true,
                                Some(&pargs_s),
                                None,
                                None,
                                Some(json!({"code": "tool-changed"})),
                                None,
                                Some(false),
                            );
                            return;
                        }
                        Err(_) => return,
                    };

                    let eval_ctx = ApprovalEvaluationContext {
                        session_id: drv_s.session.session_id().to_owned(),
                        conversation_id: drv_s.cid.clone(),
                        parent_conversation_id: conv_snap
                            .as_ref()
                            .and_then(|c| c["parentId"].as_str().map(str::to_owned)),
                        depth: conv_snap
                            .as_ref()
                            .and_then(|c| c["depth"].as_u64())
                            .unwrap_or(0) as u32,
                        profile_key: conv_snap
                            .as_ref()
                            .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                            .unwrap_or_default(),
                        conversation_metadata: conv_snap
                            .as_ref()
                            .and_then(|c| c.get("metadata").filter(|v| v.is_object()).cloned()),
                        turn_id: tid_s.clone(),
                        call_id: e_s.call_id.clone(),
                        call_ref: e_s.call_ref.clone(),
                        name: live_def_for_approval.name.clone(),
                    };
                    let prof_pol = prof_s
                        .human_interaction
                        .as_ref()
                        .and_then(|h| h.approval_policy.as_ref());
                    let approval = evaluate_tool_approval(
                        &live_def_for_approval,
                        &pargs_s,
                        eval_ctx,
                        prof_pol,
                    )
                    .await;

                    if *call_cancel.borrow()
                        || *babort_s.borrow()
                        || *drv_s.cancel_rx.borrow()
                    {
                        if !*drv_s.cancel_rx.borrow() {
                            cct_s(
                                &e_s,
                                "not-executed",
                                error_content(
                                    "cancelled",
                                    Some("Tool call cancelled during approval evaluation."),
                                ),
                                true,
                                Some(&pargs_s),
                                None,
                                None,
                                Some(json!({"code": "cancelled"})),
                                None,
                                Some(false),
                            );
                        }
                        return;
                    }

                    match approval {
                        ApprovalOutcome::Deny { reason } => {
                            nar_s.lock().unwrap().remove(&e_s.call_ref);
                            cct_s(
                                &e_s,
                                "failed",
                                approval_denied_receipt(Some(&reason)),
                                true,
                                Some(&pargs_s),
                                None,
                                None,
                                Some(json!({"code": "approval-denied", "message": reason})),
                                None,
                                Some(false),
                            );
                            return;
                        }
                        ApprovalOutcome::RequireApproval { summary, metadata } => {
                            let susp_guard = drv_s.enter_suspend_phase();
                            let hitl_guard = drv_s.quota_tracker.enter_hitl_wait();
                            let timeout_ms = prof_s
                                .human_interaction
                                .as_ref()
                                .and_then(|h| h.approval_timeout_ms)
                                .unwrap_or(DEFAULT_APPROVAL_TIMEOUT_MS);
                            let mut payload_obj = json!({
                                "toolName": def_s.name,
                                "arguments": pargs_s,
                                "summary": summary,
                            });
                            if let Some(meta) = metadata {
                                payload_obj["metadata"] = meta;
                            }
                            let created = drv_s.session.interactions().create_pending(
                                &drv_s.session,
                                &drv_s.cid,
                                &tid_s,
                                &e_s.call_ref,
                                "tool_approval",
                                payload_obj,
                                timeout_ms,
                                "deny",
                                |iid| {
                                    let mut c = json!({
                                        "callRef": e_s.call_ref,
                                        "callId": e_s.call_id,
                                        "conversationId": drv_s.cid,
                                        "name": e_s.name,
                                        "rawArguments": e_s.persisted_raw_arguments,
                                        "prepared": pprep_s,
                                        "status": "running",
                                        "dispatchStarted": false,
                                        "interactionId": iid,
                                        "turnId": tid_s,
                                        "requestId": rid_s,
                                    });
                                    if let Some(ref fp) = e_s.tool_fingerprint {
                                        c["toolFingerprint"] = json!(fp);
                                    }
                                    if scheduling_enabled {
                                        c["schedule"] =
                                            json!({"batchRef": rref_s, "callId": e_s.call_id});
                                    }
                                    vec![call_change(c)]
                                },
                            );
                            let Ok((inter_rec, settled_rx)) = created else {
                                drop(hitl_guard);
                                drop(susp_guard);
                                cct_s(
                                    &e_s,
                                    "failed",
                                    error_content(
                                        "tool-error",
                                        Some("Failed to create tool approval request."),
                                    ),
                                    true,
                                    Some(&pargs_s),
                                    None,
                                    None,
                                    Some(json!({"code": "tool-error"})),
                                    None,
                                    Some(false),
                                );
                                return;
                            };
                            let iid = inter_rec["interactionId"]
                                .as_str()
                                .unwrap_or_default()
                                .to_owned();

                            // Release concurrency slot IMMEDIATELY so waiting sibling tools run at full speed!
                            st_s.scheduler.suspend_for_approval(&e_s.call_ref);
                            guard.hand_off();

                            // Spawn approval monitor with its OWN RAII guard so it can NEVER deadlock done_tx!
                            tokio::spawn(async move {
                                let mut mon_guard = CallDoneGuard::new(
                                    e_s.call_ref.clone(),
                                    Arc::clone(&nar_s),
                                    dtx_s.clone(),
                                );
                                let outcome = await_interaction_or_abort(
                                    settled_rx,
                                    &call_cancel,
                                    &babort_s,
                                    &drv_s.cancel_rx,
                                )
                                .await;
                                drop(hitl_guard);
                                drop(susp_guard);

                                match outcome {
                                    None => {
                                        if !*drv_s.cancel_rx.borrow() {
                                            cct_s(
                                                &e_s,
                                                "failed",
                                                error_content(
                                                    "cancelled",
                                                    Some("Tool approval was cancelled."),
                                                ),
                                                true,
                                                Some(&pargs_s),
                                                None,
                                                None,
                                                Some(json!({"code": "cancelled"})),
                                                Some(&iid),
                                                Some(false),
                                            );
                                        }
                                        st_s.scheduler.finish_without_slot(&e_s.call_ref);
                                        return;
                                    }
                                    Some(rec) if rec["status"].as_str() == Some("cancelled") => {
                                        if !*drv_s.cancel_rx.borrow() {
                                            cct_s(
                                                &e_s,
                                                "failed",
                                                error_content(
                                                    "cancelled",
                                                    Some("Tool approval was cancelled."),
                                                ),
                                                true,
                                                Some(&pargs_s),
                                                None,
                                                None,
                                                Some(json!({"code": "cancelled"})),
                                                Some(&iid),
                                                Some(false),
                                            );
                                        }
                                        st_s.scheduler.finish_without_slot(&e_s.call_ref);
                                        return;
                                    }
                                    Some(rec) if rec["status"].as_str() == Some("expired") => {
                                        cct_s(
                                            &e_s,
                                            "failed",
                                            approval_timeout_receipt(),
                                            true,
                                            Some(&pargs_s),
                                            None,
                                            None,
                                            Some(json!({"code": "approval-timed-out"})),
                                            Some(&iid),
                                            Some(false),
                                        );
                                        st_s.scheduler.finish_without_slot(&e_s.call_ref);
                                        return;
                                    }
                                    Some(rec)
                                        if rec["resolution"]["approved"].as_bool() != Some(true) =>
                                    {
                                        let reason = rec["resolution"]["reason"].as_str();
                                        let mut err_obj = json!({"code": "approval-denied"});
                                        if let Some(r) = reason {
                                            err_obj["message"] = json!(r);
                                        }
                                        cct_s(
                                            &e_s,
                                            "failed",
                                            approval_denied_receipt(reason),
                                            true,
                                            Some(&pargs_s),
                                            None,
                                            None,
                                            Some(err_obj),
                                            Some(&iid),
                                            Some(false),
                                        );
                                        st_s.scheduler.finish_without_slot(&e_s.call_ref);
                                        return;
                                    }
                                    Some(_) => {}
                                }

                                // Approved! P2-5: Preserve non_ack_refs for serial tools!
                                if mode != LaneMode::Serial {
                                    nar_s.lock().unwrap().remove(&e_s.call_ref);
                                }
                                st_s.notify();

                                let e_app = e_s.clone();
                                let def_app = def_s.clone();
                                let pargs_app = pargs_s.clone();
                                let pprep_app = pprep_s.clone();
                                let nar_app = Arc::clone(&nar_s);
                                let dtx_app = dtx_s.clone();
                                let cct_parts_app = Arc::clone(&cct_parts_s);
                                let drv_app = Arc::clone(&drv_s);
                                let prof_app = prof_s.clone();
                                let tid_app = tid_s.clone();
                                let rid_app = rid_s.clone();
                                let babort_app = babort_s.clone();
                                let pinned_core_app = Arc::clone(&pinned_core_s);

                                let run_approved = Box::new(move |app_cancel: watch::Receiver<bool>| {
                                    Box::pin(async move {
                                        let _app_guard = CallDoneGuard::new(
                                            e_app.call_ref.clone(),
                                            nar_app,
                                            dtx_app,
                                        );
                                        drv_app
                                            .run_domain_body(
                                                &e_app,
                                                &def_app,
                                                &pargs_app,
                                                &pprep_app,
                                                &prof_app,
                                                &pinned_core_app,
                                                &tid_app,
                                                &rid_app,
                                                tool_timeout_ms,
                                                &app_cancel,
                                                &babort_app,
                                                cct_parts_app.as_ref(),
                                            )
                                            .await;
                                    }) as BoxFuture<()>
                                });

                                let e_acq = e_s.clone();
                                let pargs_acq = pargs_s.clone();
                                let nar_acq = Arc::clone(&nar_s);
                                let dtx_acq = dtx_s.clone();
                                let cct_acq = Arc::clone(&cct_s);
                                let cancel_app_q = Box::new(move || {
                                    cct_acq(
                                        &e_acq,
                                        "not-executed",
                                        error_content(
                                            "cancelled",
                                            Some("Approved tool call cancelled while queued."),
                                        ),
                                        true,
                                        Some(&pargs_acq),
                                        None,
                                        None,
                                        Some(json!({"code": "cancelled"})),
                                        None,
                                        Some(false),
                                    );
                                    nar_acq.lock().unwrap().remove(&e_acq.call_ref);
                                    let _ = dtx_acq.send(true);
                                });

                                let resumed = st_s.scheduler.resume_approved(
                                    &e_s.call_ref,
                                    run_approved,
                                    Some(cancel_app_q),
                                );
                                if resumed {
                                    mon_guard.hand_off();
                                } else if !*drv_s.cancel_rx.borrow() {
                                    cct_s(
                                        &e_s,
                                        "failed",
                                        error_content(
                                            "cancelled",
                                            Some("Scheduler closed before approved tool ran."),
                                        ),
                                        true,
                                        Some(&pargs_s),
                                        None,
                                        None,
                                        Some(json!({"code": "cancelled"})),
                                        Some(&iid),
                                        Some(false),
                                    );
                                }
                            });
                            return;
                        }
                        ApprovalOutcome::Allow => {
                            if mode != LaneMode::Serial
                                && nar_s.lock().unwrap().remove(&e_s.call_ref)
                            {
                                st_s.notify();
                            }
                            drv_s
                                .run_domain_body(
                                    &e_s,
                                    &def_s,
                                    &pargs_s,
                                    &pprep_s,
                                    &prof_s,
                                    &pinned_core_s,
                                    &tid_s,
                                    &rid_s,
                                    tool_timeout_ms,
                                    &call_cancel,
                                    &babort_s,
                                    cct_parts_s.as_ref(),
                                )
                                .await;
                        }
                    }
                }) as BoxFuture<()>
            });

            let e_cq = entry.clone();
            let pargs_cq = prepared_args;
            let nar_cq = Arc::clone(&non_ack_refs);
            let cct_cq = Arc::clone(&commit_call_terminal);
            let cancel_queued = Box::new(move || {
                cct_cq(
                    &e_cq,
                    "not-executed",
                    error_content("cancelled", Some("Queued domain tool cancelled.")),
                    true,
                    Some(&pargs_cq),
                    None,
                    None,
                    Some(json!({"code": "cancelled"})),
                    None,
                    Some(false),
                );
                nar_cq.lock().unwrap().remove(&e_cq.call_ref);
                let _ = done_tx.send(true);
            });

            scheduled_batch.push(ScheduledCall {
                call_ref: entry.call_ref,
                mode,
                start: start_fn,
                cancel_queued: Some(cancel_queued),
            });
        }

        if !scheduled_batch.is_empty() {
            sched_turn.scheduler.admit(scheduled_batch);
        }

        // ==================== PHASE: Coalescing / Wait ====================
        if self.active_suspend_count.load(Ordering::SeqCst) > 0 {
            self.set_phase("SuspendedWait");
        } else {
            self.set_phase("Coalescing");
        }
        let batch_refs: Vec<String> = batch_entries.iter().map(|e| e.call_ref.clone()).collect();
        let sess_rem = Arc::clone(&self.session);
        let cid_rem = self.cid.clone();
        let prof_rem = profile.clone();
        let qt_rem = self.quota_tracker.clone();
        let get_rem = move || {
            let dur = sess_rem
                .with_state(|st| {
                    let eff = st.effective_limits(&prof_rem);
                    Ok(st
                        .get_conversation(&cid_rem)
                        .and_then(|c| c["activeBinding"]["turnDurationMs"].as_u64())
                        .or(eff.turn_duration_ms))
                })
                .ok()
                .flatten();
            qt_rem.remaining_duration(dur)
        };

        let wait_res = if scheduling_enabled {
            let r = sched_turn
                .wait_for_round(
                    &batch_refs,
                    &non_ack_refs,
                    |cref| batch_terminal.lock().unwrap().contains_key(cref),
                    |cref| {
                        batch_terminal
                            .lock()
                            .unwrap()
                            .get(cref)
                            .is_some_and(|t| t.is_error)
                    },
                    &get_rem,
                    &self.cancel_rx,
                    &batch_abort_rx,
                    || self.has_external_boundary(),
                )
                .await;
            if *batch_abort_rx.borrow() && !*self.cancel_rx.borrow() {
                await_all_done(&mut all_done_rxs).await;
            }
            r
        } else {
            let sess_d2 = Arc::clone(&self.session);
            let cid_d2 = self.cid.clone();
            let prof_d2 = profile.clone();
            self.quota_tracker
                .race_with_turn_duration(
                    await_all_done(&mut all_done_rxs),
                    move || {
                        sess_d2
                            .with_state(|st| {
                                let eff = st.effective_limits(&prof_d2);
                                Ok(st
                                    .get_conversation(&cid_d2)
                                    .and_then(|c| c["activeBinding"]["turnDurationMs"].as_u64())
                                    .or(eff.turn_duration_ms))
                            })
                            .ok()
                            .flatten()
                    },
                    &self.cancel_rx,
                    None,
                )
                .await
        };

        self.state.lock().unwrap().batch_abort_tx = None;
        wait_res?;
        if *self.cancel_rx.borrow() {
            return Ok(());
        }

        // ==================== PHASE: PairReceipts ====================
        self.set_phase("PairReceipts");
        self.commit_batch_receipts(
            turn_id,
            request_id,
            &batch_entries,
            &batch_terminal,
            scheduling_enabled,
        )?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_domain_body<F>(
        &self,
        entry: &BatchEntry,
        _initial_tdef: &ToolDefinition,
        prepared_args: &Value,
        persisted_prepared: &Value,
        profile: &ProfileDefinition,
        pinned_core: &Arc<HostSurfaceSnapshot>,
        turn_id: &str,
        request_id: &str,
        tool_timeout_ms: Option<u64>,
        call_cancel: &watch::Receiver<bool>,
        batch_abort: &watch::Receiver<bool>,
        commit_call_terminal: &F,
    ) where
        F: Fn(
            &BatchEntry,
            &str,
            String,
            Option<Vec<Value>>,
            bool,
            Option<&Value>,
            Option<Value>,
            Option<Value>,
            Option<Value>,
            Option<&str>,
            Option<bool>,
        ),
    {
        if *call_cancel.borrow() || *batch_abort.borrow() || *self.cancel_rx.borrow() {
            if !*self.cancel_rx.borrow() {
                commit_call_terminal(
                    entry,
                    "not-executed",
                    error_content("cancelled", Some("Tool call cancelled before execution started.")),
                    None,
                    true,
                    Some(prepared_args),
                    None,
                    None,
                    Some(json!({"code": "cancelled"})),
                    None,
                    Some(false),
                );
            }
            return;
        }

        // Point 2 atomic pre-dispatch re-check + `dispatchStarted = true` + `InFlightCallGuard`
        // ALL inside ONE commit-lock critical section (design.md §4.1 & §6.3)!
        let dispatch_res = self.session.with_state(|st| {
            match self.check_tool_dispatch_allowed_locked(
                st,
                pinned_core,
                &entry.name,
                entry.tool_fingerprint.as_deref(),
            ) {
                DispatchCheckResult::Disabled => {
                    return Ok(Err((
                        "tool-disabled",
                        format!("Tool '{}' was disabled or removed before dispatch.", entry.name),
                    )));
                }
                DispatchCheckResult::Changed => {
                    return Ok(Err((
                        "tool-changed",
                        format!("Tool '{}' definition changed before dispatch.", entry.name),
                    )));
                }
                DispatchCheckResult::Allowed(live_tdef) => {
                    let mut base = st
                        .journal
                        .records()
                        .get(&format!("call:{}", entry.call_ref))
                        .filter(|v| v.is_object())
                        .cloned()
                        .unwrap_or_else(|| {
                            json!({
                                "callRef": entry.call_ref,
                                "callId": entry.call_id,
                                "conversationId": self.cid,
                                "name": entry.name,
                                "rawArguments": entry.persisted_raw_arguments,
                                "status": "running",
                                "turnId": turn_id,
                                "requestId": request_id,
                            })
                        });
                    base["prepared"] = persisted_prepared.clone();
                    base["dispatchStarted"] = json!(true);
                    st.commit_changes(&[call_change(base)])?;
                    let inflight_guard = self
                        .session
                        .in_flight_tools()
                        .register(&live_tdef.name, tool_exec_addr(&live_tdef));
                    let conv = st.get_conversation(&self.cid);
                    Ok(Ok((live_tdef, inflight_guard, conv)))
                }
            }
        });

        let (live_tdef, in_flight_guard, conv) = match dispatch_res {
            Ok(Ok(triple)) => triple,
            Ok(Err((code, msg))) => {
                commit_call_terminal(
                    entry,
                    "not-executed",
                    error_content(code, Some(&msg)),
                    None,
                    true,
                    Some(prepared_args),
                    None,
                    None,
                    Some(json!({"code": code, "message": msg})),
                    None,
                    Some(false),
                );
                return;
            }
            Err(_) => return,
        };
        let tdef = &live_tdef;

        let make_progress_watch = || -> Arc<dyn Fn(&str) + Send + Sync> {
            let sess_p = Arc::clone(&self.session);
            let cid_p = self.cid.clone();
            let tid_p = turn_id.to_owned();
            let cref_p = entry.call_ref.clone();
            let name_p = tdef.name.clone();
            Arc::new(move |progress: &str| {
                sess_p.emit_watch(json!({
                    "type": "tool_progress",
                    "conversationId": cid_p,
                    "turnId": tid_p,
                    "callRef": cref_p,
                    "name": name_p,
                    "progress": progress,
                }));
            })
        };

        // Background-eligible domain tool
        if let Some(ref bg) = tdef.background {
            let fg_ms = bg
                .foreground_timeout_ms
                .unwrap_or(DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS);
            let life_ms = bg.max_lifetime_ms.unwrap_or(DEFAULT_TOOL_MAX_LIFETIME_MS);
            let allow_detach = bg.allow_detach == Some(true)
                && profile
                    .background
                    .as_ref()
                    .and_then(|b| b.allow_detach)
                    .unwrap_or(true);

            let exec_fn = Arc::clone(&tdef.execute);
            let args_bg = prepared_args.clone();
            let sid_bg = self.session.session_id().to_owned();
            let cid_bg = self.cid.clone();
            let pid_bg = conv
                .as_ref()
                .and_then(|c| c["parentId"].as_str().map(str::to_owned));
            let depth_bg = conv
                .as_ref()
                .and_then(|c| c["depth"].as_u64())
                .unwrap_or(0) as u32;
            let pkey_bg = conv
                .as_ref()
                .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                .unwrap_or_default();
            let cmeta_bg = conv
                .as_ref()
                .and_then(|c| c.get("metadata"))
                .filter(|v| v.is_object())
                .cloned();
            let tid_bg = turn_id.to_owned();
            let call_id_bg = entry.call_id.clone();
            let call_ref_bg = entry.call_ref.clone();
            let tname_bg = tdef.name.clone();
            let progress_watch = make_progress_watch();

            let started = self.session.background_tasks().start(
                entry.call_ref.clone(),
                self.cid.clone(),
                turn_id.to_owned(),
                tdef.name.clone(),
                allow_detach,
                fg_ms,
                life_ms,
                bg.kind.clone(),
                Some(progress_watch),
                Box::new(move |bg_cancel, _expires, report_progress, ready_cb| {
                    let ctx = ToolContext {
                        session_id: sid_bg,
                        conversation_id: cid_bg,
                        parent_conversation_id: pid_bg,
                        depth: depth_bg,
                        profile_key: pkey_bg,
                        conversation_metadata: cmeta_bg,
                        turn_id: tid_bg,
                        call_id: call_id_bg,
                        call_ref: call_ref_bg,
                        name: tname_bg,
                        cancel: bg_cancel,
                        expires_at: Some(_expires),
                        heartbeat: Some(Arc::new(|| {})),
                        report_progress: Some(report_progress),
                        ready: ready_cb,
                    };
                    // Hold `in_flight_guard` across the ENTIRE background task lifetime so
                    // `update_surface().retired` never resolves prematurely on foreground handoff!
                    Box::pin(async move {
                        let _guard = in_flight_guard;
                        exec_fn(args_bg, ctx).await
                    })
                }),
            );
            let Some(started_bg) = started else {
                commit_call_terminal(
                    entry,
                    "failed",
                    error_content("background-capacity", Some("Background task capacity reached.")),
                    None,
                    true,
                    Some(prepared_args),
                    None,
                    None,
                    Some(json!({"code": "background-capacity"})),
                    None,
                    Some(true),
                );
                return;
            };

            let mut cc = call_cancel.clone();
            let mut ba = batch_abort.clone();
            let mut sc = self.cancel_rx.clone();
            let fg_res = tokio::select! {
                biased;
                fg = started_bg.foreground => Some(fg),
                _ = wait_true(&mut cc) => None,
                _ = wait_true(&mut ba) => None,
                _ = wait_true(&mut sc) => None,
            };
            let Some(fg) = fg_res else {
                // P1-11: Cancel & remove the spawned background task so it does not leak a capacity slot!
                self.session.background_tasks().cancel_task(&entry.call_ref).await;
                if !*self.cancel_rx.borrow() {
                    commit_call_terminal(
                        entry,
                        "failed",
                        error_content("cancelled", Some(&format!("Tool '{}' was cancelled.", tdef.name))),
                        None,
                        true,
                        Some(prepared_args),
                        None,
                        None,
                        Some(json!({"code": "cancelled"})),
                        None,
                        Some(true),
                    );
                }
                return;
            };
            match fg {
                ForegroundOutcome::Finished(val) => {
                    match store_evidence(&val, self.session.artifacts_dir()) {
                        Ok(ev) => {
                            // P0-1: Pass raw `val` (NOT storage wrapper `ev`) to projected_content!
                            match projected_content(
                                tdef,
                                &val,
                                &entry.call_ref,
                                self.session.artifacts_dir(),
                            ) {
                                Ok(proj) => commit_call_terminal(
                                    entry,
                                    "succeeded",
                                    proj.content,
                                    proj.parts,
                                    false,
                                    Some(prepared_args),
                                    Some(ev),
                                    proj.continuation,
                                    None,
                                    None,
                                    Some(true),
                                ),
                                Err(err) => commit_call_terminal(
                                    entry,
                                    "failed",
                                    error_content(&err.code, Some(&err.to_string())),
                                    None,
                                    true,
                                    Some(prepared_args),
                                    Some(ev),
                                    None,
                                    Some(json!({"code": err.code, "message": err.to_string()})),
                                    None,
                                    Some(true),
                                ),
                            }
                        }
                        Err(err) => {
                            // P1-5: Never drop commit_call_terminal on evidence storage error!
                            commit_call_terminal(
                                entry,
                                "failed",
                                error_content(&err.code, Some("Failed to store evidence.")),
                                None,
                                true,
                                Some(prepared_args),
                                None,
                                None,
                                Some(json!({"code": err.code})),
                                None,
                                Some(true),
                            );
                        }
                    }
                }
                ForegroundOutcome::Handoff => {
                    (started_bg.publish)();
                    let rc = json!({"status": "backgrounded", "taskId": entry.call_ref}).to_string();
                    commit_call_terminal(
                        entry,
                        "backgrounded",
                        rc,
                        None,
                        false,
                        Some(prepared_args),
                        None,
                        None,
                        None,
                        None,
                        Some(true),
                    );
                }
                ForegroundOutcome::Ready(val) => {
                    (started_bg.publish)();
                    match store_evidence(&val, self.session.artifacts_dir()) {
                        Ok(ev) => {
                            match projected_content(
                                tdef,
                                &val,
                                &entry.call_ref,
                                self.session.artifacts_dir(),
                            ) {
                                Ok(proj) => commit_call_terminal(
                                    entry,
                                    "backgrounded",
                                    proj.content,
                                    proj.parts,
                                    false,
                                    Some(prepared_args),
                                    Some(ev),
                                    proj.continuation,
                                    None,
                                    None,
                                    Some(true),
                                ),
                                Err(err) => commit_call_terminal(
                                    entry,
                                    "failed",
                                    error_content(&err.code, Some(&err.to_string())),
                                    None,
                                    true,
                                    Some(prepared_args),
                                    Some(ev),
                                    None,
                                    Some(json!({"code": err.code, "message": err.to_string()})),
                                    None,
                                    Some(true),
                                ),
                            }
                        }
                        Err(err) => {
                            commit_call_terminal(
                                entry,
                                "failed",
                                error_content(&err.code, Some("Failed to store evidence.")),
                                None,
                                true,
                                Some(prepared_args),
                                None,
                                None,
                                Some(json!({"code": err.code})),
                                None,
                                Some(true),
                            );
                        }
                    }
                }
                ForegroundOutcome::Failed { code, message } => {
                    commit_call_terminal(
                        entry,
                        "failed",
                        error_content(&code, Some(&message)),
                        None,
                        true,
                        Some(prepared_args),
                        None,
                        None,
                        Some(json!({"code": code, "message": message})),
                        None,
                        Some(true),
                    );
                }
            }
            return;
        }

        // Standard domain tool with Tier 2 isolated watchdog + heartbeat() + universal report_progress()
        let _in_flight_guard = in_flight_guard;
        let mut watchdog = ToolWatchdog::new(tool_timeout_ms, call_cancel);
        let wd_cancel = watchdog.cancel_rx();
        let progress_watch = make_progress_watch();
        let std_progress: Arc<dyn Fn(String) + Send + Sync> = Arc::new(move |s: String| {
            let truncated: String = s.chars().take(512).collect();
            progress_watch(&truncated);
        });
        let ctx = ToolContext {
            session_id: self.session.session_id().to_owned(),
            conversation_id: self.cid.clone(),
            parent_conversation_id: conv
                .as_ref()
                .and_then(|c| c["parentId"].as_str().map(str::to_owned)),
            depth: conv.as_ref().and_then(|c| c["depth"].as_u64()).unwrap_or(0) as u32,
            profile_key: conv
                .as_ref()
                .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                .unwrap_or_default(),
            conversation_metadata: conv
                .as_ref()
                .and_then(|c| c.get("metadata"))
                .filter(|v| v.is_object())
                .cloned(),
            turn_id: turn_id.to_owned(),
            call_id: entry.call_id.clone(),
            call_ref: entry.call_ref.clone(),
            name: tdef.name.clone(),
            cancel: wd_cancel.clone(),
            expires_at: None,
            heartbeat: Some(watchdog.heartbeat_fn()),
            report_progress: Some(std_progress),
            ready: None,
        };

        let fut = (tdef.execute)(prepared_args.clone(), ctx);
        let mut w_rx = wd_cancel;
        let mut b_rx = batch_abort.clone();
        let mut s_rx = self.cancel_rx.clone();
        let res = tokio::select! {
            biased;
            r = fut => r,
            _ = wait_true(&mut w_rx) => {
                if watchdog.timed_out() {
                    Err(Error::new("tool-timeout", 408))
                } else {
                    Err(Error::new("cancelled", 499))
                }
            }
            _ = wait_true(&mut b_rx) => Err(Error::new("cancelled", 499)),
            _ = wait_true(&mut s_rx) => Err(Error::new("cancelled", 499)),
        };
        let timed_out = watchdog.timed_out();
        watchdog.dispose();

        if *self.cancel_rx.borrow() {
            return;
        }

        match res {
            Ok(raw_val) => match store_evidence(&raw_val, self.session.artifacts_dir()) {
                Ok(ev) => {
                    // P0-1: Pass raw `&raw_val` (NOT storage wrapper `&ev`) to projected_content!
                    match projected_content(
                        tdef,
                        &raw_val,
                        &entry.call_ref,
                        self.session.artifacts_dir(),
                    ) {
                        Ok(proj) => commit_call_terminal(
                            entry,
                            "succeeded",
                            proj.content,
                            proj.parts,
                            false,
                            Some(prepared_args),
                            Some(ev),
                            proj.continuation,
                            None,
                            None,
                            Some(true),
                        ),
                        Err(err) => commit_call_terminal(
                            entry,
                            "failed",
                            error_content(&err.code, Some(&err.to_string())),
                            None,
                            true,
                            Some(prepared_args),
                            Some(ev),
                            None,
                            Some(json!({"code": err.code, "message": err.to_string()})),
                            None,
                            Some(true),
                        ),
                    }
                }
                Err(err) => {
                    commit_call_terminal(
                        entry,
                        "failed",
                        error_content(&err.code, Some("Failed to store evidence.")),
                        None,
                        true,
                        Some(prepared_args),
                        None,
                        None,
                        Some(json!({"code": err.code})),
                        None,
                        Some(true),
                    );
                }
            },
            Err(err) => {
                let code = if timed_out {
                    "tool-timeout".to_owned()
                } else if *call_cancel.borrow() || *batch_abort.borrow() {
                    "cancelled".to_owned()
                } else {
                    err.code.clone()
                };
                let msg = if timed_out {
                    format!("Tool '{}' exceeded toolExecutionTimeoutMs.", tdef.name)
                } else {
                    err.to_string()
                };
                commit_call_terminal(
                    entry,
                    "failed",
                    error_content(&code, Some(&msg)),
                    None,
                    true,
                    Some(prepared_args),
                    None,
                    None,
                    Some(json!({"code": code, "message": msg})),
                    None,
                    Some(true),
                );
            }
        }
    }

    fn commit_batch_receipts(
        &self,
        turn_id: &str,
        request_id: &str,
        batch_entries: &[BatchEntry],
        batch_terminal: &Arc<Mutex<HashMap<String, TerminalReceipt>>>,
        scheduling_enabled: bool,
    ) -> Result<()> {
        let term_snap = batch_terminal.lock().unwrap().clone();
        self.session.with_state(|st| -> Result<()> {
            let Some(conv) = st.get_conversation(&self.cid) else {
                return Ok(());
            };
            let mut changes = Vec::new();
            let mut cursor = conv["messageCount"].as_u64().unwrap_or(0);
            let stamp = now();

            for entry in batch_entries {
                if let Some(term) = term_snap.get(&entry.call_ref) {
                    let mut mrec = json!({
                        "index": cursor,
                        "role": "tool",
                        "content": term.content,
                        "callRef": entry.call_ref,
                        "callId": entry.call_id,
                        "name": entry.name,
                        "isError": term.is_error,
                        "turnId": turn_id,
                        "requestId": request_id,
                        "createdAt": stamp,
                    });
                    if let Some(ref p) = term.parts
                        && !term.is_error
                    {
                        mrec["parts"] = Value::Array(p.clone());
                    }
                    changes.push(message_change(&self.cid, mrec));
                    cursor += 1;
                    continue;
                }
                // Still running under async scheduling: emit compact ACK!
                let raw_call = st
                    .journal
                    .records()
                    .get(&format!("call:{}", entry.call_ref))
                    .filter(|v| v.is_object())
                    .cloned();
                let ack = if raw_call
                    .as_ref()
                    .and_then(|c| c["dispatchStarted"].as_bool())
                    == Some(true)
                {
                    "running"
                } else {
                    "queued"
                };
                let ack_content = json!({"status": ack}).to_string();
                if scheduling_enabled
                    && let Some(mut updated_call) = raw_call
                    && updated_call["schedule"].is_object()
                {
                    updated_call["schedule"]["ack"] = json!(ack);
                    changes.push(call_change(updated_call));
                }
                changes.push(message_change(
                    &self.cid,
                    json!({
                        "index": cursor,
                        "role": "tool",
                        "content": ack_content,
                        "callRef": entry.call_ref,
                        "callId": entry.call_id,
                        "name": entry.name,
                        "isError": false,
                        "turnId": turn_id,
                        "requestId": request_id,
                        "createdAt": stamp,
                    }),
                ));
                cursor += 1;
            }
            let mut upd = conv;
            upd["messageCount"] = json!(cursor);
            upd["updatedAt"] = json!(stamp);
            changes.push(conversation_change(upd));
            st.commit_changes(&changes)?;
            Ok(())
        })
    }

    async fn execute_builtin(
        &self,
        system_role: &str,
        raw_parsed: &Value,
        profile: &ProfileDefinition,
        pinned_core: &Arc<HostSurfaceSnapshot>,
        call_cancel: &watch::Receiver<bool>,
        batch_abort: &watch::Receiver<bool>,
    ) -> Result<(String, Value)> {
        match system_role {
            "read-artifact" => {
                let cref = raw_parsed["callRef"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| Error::new("invalid-arguments", 400))?;
                let offset = match raw_parsed.get("offset") {
                    None | Some(Value::Null) => 0usize,
                    Some(v) => v
                        .as_u64()
                        .ok_or_else(|| Error::new("invalid-arguments", 400))?
                        as usize,
                };
                let limit = match raw_parsed.get("limit") {
                    None | Some(Value::Null) => 8_000usize,
                    Some(v) => v
                        .as_u64()
                        .filter(|n| *n >= 1)
                        .ok_or_else(|| Error::new("invalid-arguments", 400))?
                        as usize,
                };
                let res = self.session.with_state(|st| {
                    read_artifact_slice(
                        st.journal.records(),
                        self.session.artifacts_dir(),
                        &self.cid,
                        cref,
                        offset,
                        limit,
                    )
                })?;
                Ok((res.to_string(), json!({"value": res})))
            }
            "recall" => {
                let parsed = parse_recall_arguments(raw_parsed)?;
                let res = run_recall_context(&self.session, &self.cid, &parsed).await?;
                Ok((res.to_string(), json!({"value": res})))
            }
            "search-tools" => {
                let query = raw_parsed["query"]
                    .as_str()
                    .ok_or_else(|| Error::new("invalid-arguments", 400))?
                    .trim()
                    .to_ascii_lowercase();
                let tokens: Vec<&str> = query.split_whitespace().collect();
                let limit = raw_parsed["limit"].as_u64().unwrap_or(10) as usize;
                let res = self.session.with_state(|st| -> Result<Value> {
                    let Some(conv) = st.get_conversation(&self.cid) else {
                        return Ok(json!({"tools": [], "admitted": []}));
                    };
                    let eff_surface = EffectiveSurface::pinned(
                        Arc::clone(pinned_core),
                        self.session.surface_snapshot(),
                    );
                    let sess_ov = st.session_overrides();
                    let has_comp = load_compaction_view(st.journal.records(), &self.cid).is_some();
                    let has_bg = self
                        .session
                        .background_tasks()
                        .has_active_for_conversation(&self.cid);
                    let assembled = evaluate_conversation_tools(
                        &eff_surface,
                        profile,
                        &conv,
                        &sess_ov,
                        &st.memory_overrides,
                        &st.journal,
                        has_comp,
                        has_bg,
                    );
                    let mut matches = Vec::new();
                    let mut admitted = Vec::new();
                    for tdef in &assembled.effective_deferred_pool {
                        let hay = format!(
                            "{} {} {} {}",
                            tdef.name,
                            tdef.description,
                            tdef.effective_group(),
                            tdef.effective_kind()
                        )
                        .to_ascii_lowercase();
                        if tokens.is_empty() || tokens.iter().any(|tok| hay.contains(tok)) {
                            matches.push(json!({
                                "name": tdef.name,
                                "description": tdef.description,
                                "group": tdef.effective_group(),
                                "kind": tdef.effective_kind(),
                            }));
                            admitted.push(tdef.name.clone());
                        }
                        if matches.len() >= limit {
                            break;
                        }
                    }
                    Ok(json!({"tools": matches, "admitted": admitted}))
                })?;
                Ok((res.to_string(), json!({"value": res})))
            }
            "skill-search" => {
                let query = raw_parsed["query"]
                    .as_str()
                    .ok_or_else(|| Error::new("invalid-arguments", 400))?;
                let limit = raw_parsed["limit"].as_u64().unwrap_or(8) as usize;
                let hits = self.session.with_state(|st| {
                    Ok(search_discoverable_skills(
                        profile,
                        &st.skill_snapshot,
                        query,
                        limit,
                    ))
                })?;
                let res = json!({"skills": hits});
                Ok((res.to_string(), json!({"value": res})))
            }
            "skill-load" => {
                let sid = raw_parsed["skillId"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| Error::new("invalid-arguments", 400))?;
                let k = profile
                    .knowledge
                    .as_ref()
                    .ok_or_else(|| Error::new("invalid-arguments", 404))?;
                let mut allowed: HashSet<&str> =
                    k.on_demand_skills.iter().map(String::as_str).collect();
                if let Some(ref d) = k.discoverable_skills {
                    for e in &d.entries {
                        allowed.insert(&e.id);
                    }
                }
                if !allowed.contains(sid) {
                    return Err(
                        Error::new("invalid-arguments", 404).with_details(json!({"skillId": sid})),
                    );
                }
                let text = self.session.with_state(|st| -> Result<String> {
                    let body = load_skill_body_from_snapshot(profile, sid, &st.skill_snapshot)
                        .ok_or_else(|| {
                            Error::new("invalid-arguments", 404)
                                .with_details(json!({"skillId": sid}))
                        })?;
                    if let Some(mut upd) = st.get_conversation(&self.cid) {
                        let mut loaded: Vec<String> = upd["activeBinding"]["loadedSkills"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(|v| v.as_str().map(str::to_owned))
                            .collect();
                        if !loaded.iter().any(|x| x == sid) {
                            loaded.push(sid.to_owned());
                            upd["activeBinding"]["loadedSkills"] = json!(loaded);
                            upd["updatedAt"] = json!(now());
                            st.commit_changes(&[conversation_change(upd)])?;
                        }
                    }
                    Ok(body)
                })?;
                let res = json!({"skillId": sid, "loaded": true, "length": text.chars().count()});
                Ok((res.to_string(), json!({"value": res})))
            }
            "background-task" => {
                let res = self
                    .session
                    .background_tasks()
                    .execute_tool(&self.cid, raw_parsed, call_cancel, batch_abort, &self.cancel_rx)
                    .await?;
                Ok((res.to_string(), json!({"value": res})))
            }
            "task-board" => match parse_task_board_arguments(raw_parsed)? {
                TaskBoardToolArgs::Update {
                    items,
                    conversation_id,
                } => {
                    if let Some(ref target_cid) = conversation_id
                        && target_cid != &self.cid
                    {
                        return Err(Error::new("board-access-denied", 403)
                            .with_details(json!({"conversationId": target_cid})));
                    }
                    let board_cfg = profile.task_board.as_ref().ok_or_else(|| {
                        Error::new("invalid-arguments", 400)
                            .with_details(json!({"reason": "task-board-disabled"}))
                    })?;
                    let cur_step = self.quota_tracker.steps();
                    let updated = self.session.with_state(|st| -> Result<Value> {
                        let conv = st.get_conversation(&self.cid).ok_or_else(|| {
                            Error::new("conversation-not-found", 404)
                                .with_details(json!({"conversationId": self.cid}))
                        })?;
                        let existing = load_task_board(st.journal.records(), &self.cid);
                        let stamp = now();
                        let msg_count = conv["messageCount"].as_i64().unwrap_or(0);
                        let msg_index = (msg_count - 1).max(0);
                        let predicted_seq = st.journal.seq() + 1;
                        let next_board = apply_task_board_update(
                            &self.cid,
                            existing.as_ref(),
                            &items,
                            board_cfg.max_items,
                            cur_step,
                            predicted_seq,
                            msg_index,
                            &stamp,
                        )?;
                        st.commit_changes(&[task_board_change(next_board.clone())])?;
                        Ok(next_board)
                    })?;
                    let val = json!({
                        "conversationId": self.cid,
                        "rev": updated["rev"],
                        "activeHeadline": updated["activeHeadline"],
                        "summary": updated["summary"],
                        "items": updated["items"],
                    });
                    Ok((val.to_string(), json!({"value": val})))
                }
                TaskBoardToolArgs::Read { conversation_id } => {
                    let target_id = conversation_id.unwrap_or_else(|| self.cid.clone());
                    let val = self.session.with_state(|st| -> Result<Value> {
                        let records = st.journal.records();
                        let target_conv = st.get_conversation(&target_id).ok_or_else(|| {
                            Error::new("conversation-not-found", 404)
                                .with_details(json!({"conversationId": target_id}))
                        })?;
                        let target_prof = target_conv["profileKey"]
                            .as_str()
                            .and_then(|pk| pinned_core.profiles.get(pk));
                        let allowed = can_read_conversation_task_board(
                            &self.cid,
                            &target_id,
                            Some(profile),
                            target_prof,
                            |anc, tgt| is_descendant_in_records(records, anc, tgt),
                        );
                        if !allowed {
                            return Err(Error::new("board-access-denied", 403)
                                .with_details(json!({"conversationId": target_id})));
                        }
                        let out = match load_task_board(records, &target_id) {
                            Some(board) => json!({
                                "conversationId": target_id,
                                "rev": board["rev"],
                                "activeHeadline": board["activeHeadline"],
                                "summary": board["summary"],
                                "items": board["items"],
                            }),
                            None => json!({
                                "conversationId": target_id,
                                "rev": 0,
                                "activeHeadline": Value::Null,
                                "summary": empty_task_board_summary(0),
                                "items": [],
                            }),
                        };
                        Ok(out)
                    })?;
                    Ok((val.to_string(), json!({"value": val})))
                }
            },
            _ => Err(Error::new("unknown-tool", 400)),
        }
    }

    async fn run_completion_gate(
        &self,
        turn_id: &str,
        scheduling_enabled: bool,
        sched_turn: &Arc<SchedulingTurn>,
        profile: &ProfileDefinition,
    ) -> Result<&'static str> {
        self.set_phase("CompletionGate");
        if !scheduling_enabled {
            if self.has_external_boundary() {
                return Ok("boundary-preempted");
            }
            return Ok("drained");
        }

        let sess_r = Arc::clone(&self.session);
        let cid_r = self.cid.clone();
        let tid_r = turn_id.to_owned();
        let running_refs_fn = move || -> Vec<String> {
            sess_r
                .with_state(|st| {
                    let mut refs = Vec::new();
                    for (k, v) in st.journal.records() {
                        if k.starts_with("call:")
                            && v.is_object()
                            && v["conversationId"].as_str() == Some(cid_r.as_str())
                            && v["turnId"].as_str() == Some(tid_r.as_str())
                            && v["status"].as_str() == Some("running")
                            && let Some(cr) = v["callRef"].as_str()
                        {
                            refs.push(cr.to_owned());
                        }
                    }
                    Ok(refs)
                })
                .unwrap_or_default()
        };

        let sess_f = Arc::clone(&self.session);
        let cid_f = self.cid.clone();
        let tid_f = turn_id.to_owned();
        let has_new_failure_fn = || -> bool {
            let mut found_ref: Option<String> = None;
            let _ = sess_f.with_state(|st| {
                let seen = &self.state.lock().unwrap().seen_failed_call_refs;
                for (k, v) in st.journal.records() {
                    if !k.starts_with("call:") || !v.is_object() {
                        continue;
                    }
                    if v["conversationId"].as_str() != Some(cid_f.as_str())
                        || v["turnId"].as_str() != Some(tid_f.as_str())
                    {
                        continue;
                    }
                    let Some(sched) = v.get("schedule").and_then(Value::as_object) else {
                        continue;
                    };
                    if !matches!(
                        sched.get("ack").and_then(Value::as_str),
                        Some("running" | "queued")
                    ) {
                        continue;
                    }
                    if sched.get("delivered").and_then(Value::as_bool) == Some(true) {
                        continue;
                    }
                    if v["status"].as_str() == Some("failed")
                        && let Some(cr) = v["callRef"].as_str()
                        && !seen.contains(cr)
                    {
                        found_ref = Some(cr.to_owned());
                        break;
                    }
                }
                Ok(())
            });
            if let Some(cr) = found_ref {
                self.state.lock().unwrap().seen_failed_call_refs.insert(cr);
                return true;
            }
            false
        };

        let sess_rem = Arc::clone(&self.session);
        let cid_rem = self.cid.clone();
        let prof_rem = profile.clone();
        let qt_rem = self.quota_tracker.clone();
        let get_rem = move || {
            let dur = sess_rem
                .with_state(|st| {
                    let eff = st.effective_limits(&prof_rem);
                    Ok(st
                        .get_conversation(&cid_rem)
                        .and_then(|c| c["activeBinding"]["turnDurationMs"].as_u64())
                        .or(eff.turn_duration_ms))
                })
                .ok()
                .flatten();
            qt_rem.remaining_duration(dur)
        };

        let gate = sched_turn
            .drain_for_completion_gate(
                running_refs_fn,
                has_new_failure_fn,
                get_rem,
                &self.cancel_rx,
                || self.has_external_boundary(),
            )
            .await?;

        // P0-4: Even when all drained tools SUCCEEDED, if ANY late result is undelivered, re-enter BoundaryCommit -> Sampling!
        if gate == "drained" {
            let has_late = self
                .session
                .with_state(|st| {
                    Ok(!collect_undelivered_late_settled(
                        st.journal.records(),
                        &self.cid,
                        turn_id,
                    )
                    .is_empty())
                })
                .unwrap_or(false);
            if has_late {
                return Ok("late-results");
            }
        }
        Ok(gate)
    }

    async fn drain_active_children_for_gate(
        self: &Arc<Self>,
        profile: &ProfileDefinition,
    ) -> Result<&'static str> {
        let state_notify = self.session.state_notifier();
        let mut c_rx = self.cancel_rx.clone();
        let mut i_rx = self.interrupt_rx.clone();
        let mut _susp: Option<SuspendPhaseGuard> = None;

        loop {
            let notified = state_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if *c_rx.borrow() {
                return Ok("cancelled");
            }
            if *i_rx.borrow() {
                return Ok("boundary-preempted");
            }
            {
                let g = self.state.lock().unwrap();
                if !g.steer_queue.is_empty() || !g.interrupt_queue.is_empty() {
                    return Ok("boundary-preempted");
                }
            }

            let (wakeable_inbox, has_active_children, eff_turn_dur_ms) =
                self.session.with_state(|st| {
                    let records = st.journal.records();
                    let wakeable = has_wakeable_inbox(records, &self.cid);
                    let active_child = children_of_in_records(records, &self.cid, false)
                        .iter()
                        .any(|c| c["lifecycle"].as_str() == Some("active"))
                        || st
                            .pending_spawn_counts_by_parent
                            .get(&self.cid)
                            .copied()
                            .unwrap_or(0)
                            > 0;
                    let eff = st.effective_limits(profile);
                    let dur = st
                        .get_conversation(&self.cid)
                        .and_then(|c| c["activeBinding"]["turnDurationMs"].as_u64())
                        .or(eff.turn_duration_ms);
                    Ok((wakeable, active_child, dur))
                })?;

            if wakeable_inbox {
                return Ok("boundary-preempted");
            }
            if !has_active_children {
                return Ok("drained");
            }

            if _susp.is_none() {
                _susp = Some(self.enter_suspend_phase());
            }

            let rem_dur = self.quota_tracker.remaining_duration(eff_turn_dur_ms);
            if matches!(rem_dur, Some(d) if d.is_zero()) {
                return Err(Error::new("turn-duration-exceeded", 408));
            }

            tokio::select! {
                _ = &mut notified => {}
                _ = wait_true(&mut c_rx) => return Ok("cancelled"),
                _ = wait_true(&mut i_rx) => return Ok("boundary-preempted"),
                _ = async {
                    match rem_dur {
                        Some(d) => tokio::time::sleep(d).await,
                        None => std::future::pending::<()>().await,
                    }
                } => return Err(Error::new("turn-duration-exceeded", 408)),
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_completion_gate(
        self: &Arc<Self>,
        turn_id: &str,
        request_id: &str,
        scheduling_enabled: bool,
        sched_turn: &Arc<SchedulingTurn>,
        profile: &ProfileDefinition,
        candidate: SettleCandidate,
    ) -> Result<GateOutcome> {
        // 1. Drain scheduled tools & late results
        let gate = self
            .run_completion_gate(turn_id, scheduling_enabled, sched_turn, profile)
            .await?;
        if gate == "cancelled" {
            return Ok(GateOutcome::SettledOrPaused);
        }
        if gate == "boundary-preempted" {
            return Ok(GateOutcome::BoundaryPreempted(candidate));
        }
        if gate != "drained" {
            return Ok(GateOutcome::ContinueSampling);
        }
        if *self.cancel_rx.borrow() {
            return Ok(GateOutcome::SettledOrPaused);
        }
        if self.has_external_boundary() {
            return Ok(GateOutcome::BoundaryPreempted(candidate));
        }

        // 2. Drain direct active child conversations & in-flight spawn reservations (Step ②)
        let child_gate = self.drain_active_children_for_gate(profile).await?;
        if child_gate == "cancelled" {
            return Ok(GateOutcome::SettledOrPaused);
        }
        if child_gate == "boundary-preempted" {
            return Ok(GateOutcome::BoundaryPreempted(candidate));
        }
        self.set_phase("CompletionGate");
        if scheduling_enabled {
            let has_late = self
                .session
                .with_state(|st| {
                    Ok(!collect_undelivered_late_settled(
                        st.journal.records(),
                        &self.cid,
                        turn_id,
                    )
                    .is_empty())
                })
                .unwrap_or(false);
            if has_late {
                return Ok(GateOutcome::ContinueSampling);
            }
        }
        if *self.cancel_rx.borrow() {
            return Ok(GateOutcome::SettledOrPaused);
        }
        if self.has_external_boundary() {
            return Ok(GateOutcome::BoundaryPreempted(candidate));
        }

        // 3. Enforce Strict completion mode (plain reply without submit_turn_output)
        if matches!(&candidate, SettleCandidate::Reply { .. })
            && matches!(profile.completion, CompletionPolicy::Strict { .. })
        {
            self.session.with_state(|st| -> Result<()> {
                let Some(live_conv) = st.get_conversation(&self.cid) else {
                    return Ok(());
                };
                let ex = build_synthetic_exchange(
                    SYNTHETIC_COMPLETION_REMINDER_TOOL,
                    json!({"mode": "strict", "requiredTool": SUBMIT_TURN_OUTPUT_NAME}),
                    json!({
                        "error": {
                            "code": "completion-output-required",
                            "message": format!(
                                "This conversation uses strict completion mode. \
                                 Call `{SUBMIT_TURN_OUTPUT_NAME}` alone in its own tool batch \
                                 with JSON matching the output schema to complete the turn."
                            )
                        }
                    }),
                    true,
                );
                let idx = live_conv["messageCount"].as_u64().unwrap_or(0);
                let (a_msg, t_msg) =
                    materialize_synthetic_pair(&ex, idx, Some(turn_id), Some(request_id));
                let mut upd = live_conv;
                upd["messageCount"] = json!(idx + 2);
                upd["updatedAt"] = json!(now());
                st.commit_changes(&[
                    message_change(&self.cid, a_msg),
                    message_change(&self.cid, t_msg),
                    conversation_change(upd),
                ])?;
                Ok(())
            })?;
            return Ok(GateOutcome::ContinueSampling);
        }

        // 3. Enforce optional TaskBoard clean-settle guard (`require_clean_on_settle`, max once per board `rev`)
        if profile
            .task_board
            .as_ref()
            .is_some_and(|tb| tb.require_clean_on_settle)
        {
            let reminded = self.session.with_state(|st| -> Result<bool> {
                let Some(board) = load_task_board(st.journal.records(), &self.cid) else {
                    return Ok(false);
                };
                let rev = board["rev"].as_u64().unwrap_or(0);
                let in_progress_ids: Vec<String> = board["items"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|item| item["status"].as_str() == Some("in_progress"))
                    .filter_map(|item| item["id"].as_str().map(str::to_owned))
                    .collect();
                if in_progress_ids.is_empty() {
                    return Ok(false);
                }
                {
                    let mut g = self.state.lock().unwrap();
                    if g.clean_board_reminded_rev == Some(rev) {
                        return Ok(false);
                    }
                    g.clean_board_reminded_rev = Some(rev);
                }
                let Some(live_conv) = st.get_conversation(&self.cid) else {
                    return Ok(false);
                };
                let msg = format!(
                    "Task board still has in_progress item(s) ({}). Update task_board to mark completed/blocked/skipped items before finishing this turn, or finish the remaining work.",
                    in_progress_ids.join(", ")
                );
                let ex = build_task_board_clean_reminder_exchange(rev, &in_progress_ids, &msg);
                let idx = live_conv["messageCount"].as_u64().unwrap_or(0);
                let (a_msg, t_msg) =
                    materialize_synthetic_pair(&ex, idx, Some(turn_id), Some(request_id));
                let mut upd = live_conv;
                upd["messageCount"] = json!(idx + 2);
                upd["updatedAt"] = json!(now());
                st.commit_changes(&[
                    message_change(&self.cid, a_msg),
                    message_change(&self.cid, t_msg),
                    conversation_change(upd),
                ])?;
                Ok(true)
            })?;
            if reminded {
                return Ok(GateOutcome::ContinueSampling);
            }
        }

        // 4. Evaluate optional host settle policy (`settle_presets[activeBinding.settlePreset]` or `on_before_settle`)
        let (conv_snap, eff_turn_dur_ms, task_board_snap) =
            self.session.with_state(|st| -> Result<(Option<Value>, Option<u64>, Option<Value>)> {
                let conv = st.get_conversation(&self.cid);
                let eff = st.effective_limits(profile);
                let dur = conv
                    .as_ref()
                    .and_then(|c| c["activeBinding"]["turnDurationMs"].as_u64())
                    .or(eff.turn_duration_ms);
                let tb = load_task_board(st.journal.records(), &self.cid);
                Ok((conv, dur, tb))
            })?;
        let Some(conv_snap) = conv_snap else {
            return Ok(GateOutcome::SettledOrPaused);
        };

        let (policy_fn, effective_preset) = match conv_snap["activeBinding"].get("settlePreset") {
            Some(Value::Null) => (None, None),
            Some(Value::String(p)) => (profile.settle_presets.get(p).cloned(), Some(p.clone())),
            _ => (profile.on_before_settle.clone(), None),
        };

        let mut resolved_output = match &candidate {
            SettleCandidate::Contract { output } => output.clone(),
            SettleCandidate::Reply { text, .. } => json!(text),
        };

        if let Some(pfn) = policy_fn {
            let max_bounces = profile
                .max_settle_bounces
                .unwrap_or(DEFAULT_MAX_SETTLE_BOUNCES);
            let cur_bounce = self.state.lock().unwrap().settle_bounce_count;
            let (settle_cancel_tx, settle_cancel_rx) = watch::channel(false);
            struct SettleCancelGuard(watch::Sender<bool>);
            impl Drop for SettleCancelGuard {
                fn drop(&mut self) {
                    let _ = self.0.send(true);
                }
            }
            let settle_cancel_guard = SettleCancelGuard(settle_cancel_tx);

            let sess_p = Arc::clone(&self.session);
            let cid_p = self.cid.clone();
            let crx_p = settle_cancel_rx.clone();
            let probe_fn: SettleProbeFn = Arc::new(move |p_opts: SettleProbeOptions| {
                let sess_i = Arc::clone(&sess_p);
                let cid_i = cid_p.clone();
                let crx_i = crx_p.clone();
                Box::pin(async move {
                    let has_schema = p_opts.output_schema.is_some();
                    let mut sb = SidebandOptions::new(p_opts.prompt);
                    sb.purpose = "probe".to_owned();
                    sb.model = p_opts.model;
                    sb.effort = p_opts.effort;
                    sb.max_output_tokens = p_opts.max_output_tokens;
                    sb.output_schema = p_opts.output_schema;
                    sb.tools_mode = p_opts.tools_mode;
                    sb.on_complete = None;
                    sb.cancel = Some(crx_i);
                    let res = run_sideband(&sess_i, &cid_i, sb)
                        .await?
                        .ok_or_else(|| Error::new("invalid-sideband", 400))?;
                    let raw_text = res["text"].as_str().unwrap_or_default().to_owned();
                    let output = if has_schema {
                        res.get("output").cloned().unwrap_or(Value::Null)
                    } else {
                        json!(raw_text)
                    };
                    Ok(SettleProbeResult {
                        output,
                        raw_text,
                        snapshot_seq: res["snapshotSeq"].as_u64().unwrap_or(0),
                        request_ref: res["requestRef"].as_str().unwrap_or_default().to_owned(),
                        usage: res.get("usage").filter(|u| u.is_object()).cloned(),
                    })
                })
            });

            let settle_ctx = TurnSettleContext::new(
                self.session.session_id().to_owned(),
                self.cid.clone(),
                conv_snap["parentId"].as_str().map(str::to_owned),
                conv_snap["depth"].as_u64().unwrap_or(0) as u32,
                conv_snap["profileKey"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                turn_id.to_owned(),
                candidate.clone(),
                cur_bounce,
                max_bounces,
                effective_preset.clone(),
                conv_snap
                    .get("metadata")
                    .filter(|v| v.is_object())
                    .cloned(),
                task_board_snap,
                settle_cancel_rx,
                probe_fn,
            );

            let mut c_rx = self.cancel_rx.clone();
            let mut i_rx = self.interrupt_rx.clone();
            if *c_rx.borrow() {
                drop(settle_cancel_guard);
                return Ok(GateOutcome::SettledOrPaused);
            }
            if *i_rx.borrow() || self.has_external_boundary() {
                drop(settle_cancel_guard);
                return Ok(GateOutcome::BoundaryPreempted(candidate));
            }
            let rem_dur = self.quota_tracker.remaining_duration(eff_turn_dur_ms);
            if matches!(rem_dur, Some(d) if d.is_zero()) {
                drop(settle_cancel_guard);
                return Err(Error::new("turn-duration-exceeded", 408));
            }

            let policy_outcome: std::result::Result<Result<SettleDecision>, &'static str> =
                tokio::select! {
                    res = pfn(settle_ctx) => Ok(res),
                    _ = wait_true(&mut c_rx) => Err("cancelled"),
                    _ = wait_true(&mut i_rx) => Err("interrupted"),
                    _ = async {
                        match rem_dur {
                            Some(d) => tokio::time::sleep(d).await,
                            None => std::future::pending::<()>().await,
                        }
                    } => Err("timeout"),
                };
            // [P1-3]: Immediately fire settle cancellation on return/timeout/interrupt/error so any in-flight `ctx.probe()` aborts!
            drop(settle_cancel_guard);

            let decision = match policy_outcome {
                Ok(Ok(d)) => d,
                Ok(Err(err)) => {
                    if *self.cancel_rx.borrow() {
                        return Ok(GateOutcome::SettledOrPaused);
                    }
                    if self.has_external_boundary() {
                        return Ok(GateOutcome::BoundaryPreempted(candidate));
                    }
                    return Err(err);
                }
                Err("cancelled") => return Ok(GateOutcome::SettledOrPaused),
                Err("interrupted") => return Ok(GateOutcome::BoundaryPreempted(candidate)),
                Err(_) => return Err(Error::new("turn-duration-exceeded", 408)),
            };

            if *self.cancel_rx.borrow() {
                return Ok(GateOutcome::SettledOrPaused);
            }
            if self.has_external_boundary() {
                return Ok(GateOutcome::BoundaryPreempted(candidate));
            }

            match decision {
                SettleDecision::Continue { feedback, source } => {
                    let fb = feedback.trim();
                    if fb.is_empty() {
                        return Err(Error::new("invalid-settle-decision", 500)
                            .with_details(json!({"reason": "missing-feedback"})));
                    }
                    if cur_bounce < max_bounces {
                        let next_bounce = {
                            let mut g = self.state.lock().unwrap();
                            g.settle_bounce_count += 1;
                            g.settle_bounce_count
                        };
                        let src = source
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty());
                        self.session.with_state(|st| -> Result<()> {
                            let Some(live_conv) = st.get_conversation(&self.cid) else {
                                return Ok(());
                            };
                            let ex = build_settle_feedback_exchange(
                                fb,
                                next_bounce,
                                max_bounces,
                                src,
                                effective_preset.as_deref(),
                            );
                            let idx = live_conv["messageCount"].as_u64().unwrap_or(0);
                            let (a_msg, t_msg) = materialize_synthetic_pair(
                                &ex,
                                idx,
                                Some(turn_id),
                                Some(request_id),
                            );
                            let mut upd = live_conv;
                            upd["messageCount"] = json!(idx + 2);
                            upd["updatedAt"] = json!(now());
                            st.commit_changes(&[
                                message_change(&self.cid, a_msg),
                                message_change(&self.cid, t_msg),
                                conversation_change(upd),
                            ])?;
                            Ok(())
                        })?;
                        return Ok(GateOutcome::ContinueSampling);
                    }
                }
                SettleDecision::Pause { reason } => {
                    let pause_note = reason
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned);
                    self.session.with_state(|st| -> Result<()> {
                        let Some(live_conv) = st.get_conversation(&self.cid) else {
                            return Ok(());
                        };
                        let mut upd = live_conv;
                        upd["lifecycle"] = json!("paused");
                        upd["pauseReason"] = json!("host_pause");
                        if let Some(note) = pause_note {
                            upd["pauseNote"] = json!(note);
                        } else if let Some(obj) = upd.as_object_mut() {
                            obj.remove("pauseNote");
                        }
                        upd["updatedAt"] = json!(now());
                        st.commit_changes(&[conversation_change(upd)])?;
                        Ok(())
                    })?;
                    self.set_phase("Paused");
                    self.session.notify_state_change();
                    return Ok(GateOutcome::SettledOrPaused);
                }
                SettleDecision::Settle { normalized_output } => {
                    if let Some(norm) = normalized_output {
                        resolved_output = norm;
                    }
                }
            }
        }

        // 5. Commit terminal turn output + retention lifecycle transition atomically!
        let output_kind = match &candidate {
            SettleCandidate::Contract { .. } => "contract",
            SettleCandidate::Reply { .. } => {
                if resolved_output.is_string() {
                    "reply"
                } else {
                    "contract"
                }
            }
        };
        let response_ref_opt = match &candidate {
            SettleCandidate::Reply {
                text, response_ref, ..
            } if resolved_output.as_str() == Some(text.as_str()) => Some(response_ref.as_str()),
            _ => None,
        };
        self.complete_turn(
            turn_id,
            request_id,
            resolved_output,
            output_kind,
            response_ref_opt,
        )?;
        Ok(GateOutcome::SettledOrPaused)
    }

    async fn resume_recovered_interactions(
        self: &Arc<Self>,
        turn_id: &str,
        request_id: &str,
        pending_calls: Vec<RecoveredPendingCall>,
        sched_turn: &Arc<SchedulingTurn>,
        pinned_core: &Arc<HostSurfaceSnapshot>,
    ) -> Result<()> {
        let profile = self.session.with_state(|st| -> Result<Option<ProfileDefinition>> {
            let Some(conv) = st.get_conversation(&self.cid) else {
                return Ok(None);
            };
            let pk = conv["profileKey"].as_str().unwrap_or_default();
            Ok(Some(
                pinned_core
                    .profiles
                    .get(pk)
                    .cloned()
                    .ok_or_else(|| Error::new("unknown-profile", 404).with_details(json!({"profileId": pk})))?,
            ))
        })?;
        let Some(profile) = profile else {
            return Ok(());
        };
        let limits = self
            .session
            .with_state(|st| Ok(st.effective_limits(&profile)))?;
        let serial_set: HashSet<String> = profile
            .tool_scheduling
            .as_ref()
            .map(|s| s.serial_tools.iter().cloned().collect())
            .unwrap_or_default();

        let _susp = self.enter_suspend_phase();
        let _hitl = self.quota_tracker.enter_hitl_wait();

        let mut handles = Vec::with_capacity(pending_calls.len());
        for item in pending_calls {
            let drv = Arc::clone(self);
            let prof = profile.clone();
            let sset = serial_set.clone();
            let st_ref = Arc::clone(sched_turn);
            let tid = turn_id.to_owned();
            let tool_timeout_ms = limits.tool_execution_timeout_ms;
            let pinned_core_r = Arc::clone(pinned_core);

            handles.push(tokio::spawn(async move {
                let (_, dummy_abort_rx) = watch::channel(false);
                let kind = item.interaction["kind"].as_str().unwrap_or_default();
                let iid = item.interaction["interactionId"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                let mut outcome = if kind == "ask_user" {
                    // R2-P2-1: Recovered ask_user also wakes on steer(message) / non-cancelling interrupt!
                    let state_notify = drv.session.state_notifier();
                    await_ask_user_or_interrupt(
                        item.settled_rx,
                        &drv.cancel_rx,
                        &dummy_abort_rx,
                        &drv.cancel_rx,
                        &drv.interrupt_rx,
                        &state_notify,
                        || drv.has_interruptive_boundary(),
                    )
                    .await
                } else {
                    await_interaction_or_abort(
                        item.settled_rx,
                        &drv.cancel_rx,
                        &dummy_abort_rx,
                        &drv.cancel_rx,
                    )
                    .await
                };
                if kind == "ask_user" {
                    if outcome.is_none() {
                        // R2-P1-6: Preserve any concurrent `200 OK` resolve committed before cancel_one!
                        outcome = drv
                            .session
                            .interactions()
                            .cancel_one(&iid, "interrupted")
                            .ok()
                            .flatten();
                    }
                    let tb = prof
                        .human_interaction
                        .as_ref()
                        .and_then(|h| h.on_ask_timeout.as_deref())
                        .unwrap_or("return_timeout_notice");
                    match outcome {
                        None => {
                            drv.commit_recovered_call_terminal(
                                &item.call,
                                "failed",
                                error_content("cancelled", Some("ask_user cancelled.")),
                                true,
                                Some(json!({"code": "cancelled"})),
                                None,
                                None,
                            );
                        }
                        Some(rec) if rec["status"].as_str() == Some("cancelled") => {
                            drv.commit_recovered_call_terminal(
                                &item.call,
                                "failed",
                                error_content("cancelled", Some("ask_user cancelled.")),
                                true,
                                Some(json!({"code": "cancelled"})),
                                None,
                                None,
                            );
                        }
                        Some(rec) if rec["status"].as_str() == Some("expired") => {
                            let (content, is_err, val) = if tb == "fail_tool" {
                                ask_user_fail_timeout_receipt()
                            } else {
                                ask_user_timeout_receipt()
                            };
                            drv.commit_recovered_call_terminal(
                                &item.call,
                                if is_err { "failed" } else { "succeeded" },
                                content,
                                is_err,
                                if is_err {
                                    Some(json!({"code": "ask-user-timed-out"}))
                                } else {
                                    None
                                },
                                if is_err { None } else { Some(json!({"value": val})) },
                                None,
                            );
                        }
                        Some(rec) => {
                            let mut payload = json!({
                                "status": "answered",
                                "interactionId": item.interaction["interactionId"],
                            });
                            if let Some(obj) = rec["resolution"].as_object() {
                                for (k, v) in obj {
                                    payload[k] = v.clone();
                                }
                            }
                            drv.commit_recovered_call_terminal(
                                &item.call,
                                "succeeded",
                                payload.to_string(),
                                false,
                                None,
                                Some(json!({"value": payload})),
                                None,
                            );
                        }
                    }
                    return;
                }

                // kind == "tool_approval"
                match outcome {
                    None => {
                        drv.commit_recovered_call_terminal(
                            &item.call,
                            "failed",
                            error_content("cancelled", Some("Tool approval cancelled.")),
                            true,
                            Some(json!({"code": "cancelled"})),
                            None,
                            None,
                        );
                        return;
                    }
                    Some(rec) if rec["status"].as_str() == Some("cancelled") => {
                        drv.commit_recovered_call_terminal(
                            &item.call,
                            "failed",
                            error_content("cancelled", Some("Tool approval cancelled.")),
                            true,
                            Some(json!({"code": "cancelled"})),
                            None,
                            None,
                        );
                        return;
                    }
                    Some(rec) if rec["status"].as_str() == Some("expired") => {
                        drv.commit_recovered_call_terminal(
                            &item.call,
                            "failed",
                            approval_timeout_receipt(),
                            true,
                            Some(json!({"code": "approval-timed-out"})),
                            None,
                            None,
                        );
                        return;
                    }
                    Some(rec) if rec["resolution"]["approved"].as_bool() != Some(true) => {
                        let reason = rec["resolution"]["reason"].as_str();
                        let mut err_obj = json!({"code": "approval-denied"});
                        if let Some(r) = reason {
                            err_obj["message"] = json!(r);
                        }
                        drv.commit_recovered_call_terminal(
                            &item.call,
                            "failed",
                            approval_denied_receipt(reason),
                            true,
                            Some(err_obj),
                            None,
                            None,
                        );
                        return;
                    }
                    Some(_) => {}
                }

                // Approved after recovery! Run through TurnScheduler with Point 3 atomic pre-dispatch
                // re-check (`tool-disabled` / `tool-changed`) inside commit lock before `dispatchStarted = true`!
                let tname = item.call["name"].as_str().unwrap_or_default().to_owned();
                let pargs = resolve_prepared_reference(
                    &item.call["prepared"],
                    drv.session.artifacts_dir(),
                )
                .unwrap_or(Value::Null);

                let (exec_tx, mut exec_rx) = watch::channel(false);
                let call_run = item.call.clone();
                let drv_run = Arc::clone(&drv);
                let tid_run = tid.clone();
                let exec_tx_run = exec_tx.clone();
                let pinned_core_run = Arc::clone(&pinned_core_r);
                let tname_run = tname.clone();

                let start_rec = Box::new(move |call_cancel: watch::Receiver<bool>| {
                    Box::pin(async move {
                        let _done = CallDoneGuard::new(
                            call_run["callRef"].as_str().unwrap_or_default().to_owned(),
                            Arc::new(Mutex::new(HashSet::new())),
                            exec_tx_run,
                        );
                        if *call_cancel.borrow() || *drv_run.cancel_rx.borrow() {
                            if !*drv_run.cancel_rx.borrow() {
                                drv_run.commit_recovered_call_terminal(
                                    &call_run,
                                    "not-executed",
                                    error_content("cancelled", Some("Cancelled before execution.")),
                                    true,
                                    Some(json!({"code": "cancelled"})),
                                    None,
                                    Some(false),
                                );
                            }
                            return;
                        }
                        // Point 3 atomic pre-dispatch re-check + `dispatchStarted = true` + `InFlightCallGuard`!
                        let expected_fp = call_run
                            .get("toolFingerprint")
                            .and_then(Value::as_str)
                            .map(str::to_owned);
                        let rec_dispatch = drv_run.session.with_state(|st| {
                            match drv_run.check_tool_dispatch_allowed_locked(
                                st,
                                &pinned_core_run,
                                &tname_run,
                                expected_fp.as_deref(),
                            ) {
                                DispatchCheckResult::Disabled => Ok(Err((
                                    "tool-disabled",
                                    format!(
                                        "Tool '{tname_run}' was disabled or removed before recovered dispatch."
                                    ),
                                ))),
                                DispatchCheckResult::Changed => Ok(Err((
                                    "tool-changed",
                                    format!(
                                        "Tool '{tname_run}' definition changed before recovered dispatch."
                                    ),
                                ))),
                                DispatchCheckResult::Allowed(live_tdef) => {
                                    let mut upd = call_run.clone();
                                    upd["dispatchStarted"] = json!(true);
                                    st.commit_changes(&[call_change(upd)])?;
                                    let inflight = drv_run
                                        .session
                                        .in_flight_tools()
                                        .register(&live_tdef.name, tool_exec_addr(&live_tdef));
                                    let live_c = st.get_conversation(&drv_run.cid);
                                    Ok(Ok((live_tdef, inflight, live_c)))
                                }
                            }
                        });
                        let (tdef_run, _in_flight_guard, live_c) = match rec_dispatch {
                            Ok(Ok(triple)) => triple,
                            Ok(Err((code, msg))) => {
                                drv_run.commit_recovered_call_terminal(
                                    &call_run,
                                    "not-executed",
                                    error_content(code, Some(&msg)),
                                    true,
                                    Some(json!({"code": code, "message": msg})),
                                    None,
                                    Some(false),
                                );
                                return;
                            }
                            Err(_) => return,
                        };
                        let rec_call_id = call_run["callId"]
                            .as_str()
                            .or_else(|| call_run["schedule"]["callId"].as_str())
                            .unwrap_or_default()
                            .to_owned();
                        let mut watchdog = ToolWatchdog::new(tool_timeout_ms, &call_cancel);
                        let wd_rx = watchdog.cancel_rx();
                        let rec_cref = call_run["callRef"].as_str().unwrap_or_default().to_owned();
                        let sess_rec_p = Arc::clone(&drv_run.session);
                        let cid_rec_p = drv_run.cid.clone();
                        let tid_rec_p = tid_run.clone();
                        let cref_rec_p = rec_cref.clone();
                        let name_rec_p = tdef_run.name.clone();
                        let rec_progress: Arc<dyn Fn(String) + Send + Sync> =
                            Arc::new(move |s: String| {
                                let truncated: String = s.chars().take(512).collect();
                                sess_rec_p.emit_watch(json!({
                                    "type": "tool_progress",
                                    "conversationId": cid_rec_p,
                                    "turnId": tid_rec_p,
                                    "callRef": cref_rec_p,
                                    "name": name_rec_p,
                                    "progress": truncated,
                                }));
                            });
                        let ctx = ToolContext {
                            session_id: drv_run.session.session_id().to_owned(),
                            conversation_id: drv_run.cid.clone(),
                            parent_conversation_id: live_c
                                .as_ref()
                                .and_then(|c| c["parentId"].as_str().map(str::to_owned)),
                            depth: live_c
                                .as_ref()
                                .and_then(|c| c["depth"].as_u64())
                                .unwrap_or(0) as u32,
                            profile_key: live_c
                                .as_ref()
                                .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                                .unwrap_or_default(),
                            conversation_metadata: live_c
                                .as_ref()
                                .and_then(|c| c.get("metadata"))
                                .filter(|v| v.is_object())
                                .cloned(),
                            turn_id: tid_run,
                            call_id: rec_call_id,
                            call_ref: rec_cref,
                            name: tdef_run.name.clone(),
                            cancel: wd_rx.clone(),
                            expires_at: None,
                            heartbeat: Some(watchdog.heartbeat_fn()),
                            report_progress: Some(rec_progress),
                            ready: None,
                        };
                        let fut = (tdef_run.execute)(pargs, ctx);
                        let mut w_rx = wd_rx;
                        let mut s_rx = drv_run.cancel_rx.clone();
                        let res = tokio::select! {
                            biased;
                            r = fut => r,
                            _ = wait_true(&mut w_rx) => {
                                if watchdog.timed_out() {
                                    Err(Error::new("tool-timeout", 408))
                                } else {
                                    Err(Error::new("cancelled", 499))
                                }
                            }
                            _ = wait_true(&mut s_rx) => Err(Error::new("cancelled", 499)),
                        };
                        let timed_out = watchdog.timed_out();
                        watchdog.dispose();

                        if *drv_run.cancel_rx.borrow() {
                            return;
                        }
                        match res {
                            Ok(val) => {
                                match store_evidence(&val, drv_run.session.artifacts_dir()) {
                                    Ok(ev) => {
                                        // P0-1: Pass raw `&val` and preserve `proj.continuation`!
                                        match projected_content(
                                            &tdef_run,
                                            &val,
                                            call_run["callRef"].as_str().unwrap_or_default(),
                                            drv_run.session.artifacts_dir(),
                                        ) {
                                            Ok(proj) => drv_run.commit_recovered_call_terminal_full(
                                                &call_run,
                                                "succeeded",
                                                proj.content,
                                                proj.parts,
                                                false,
                                                None,
                                                Some(ev),
                                                proj.continuation,
                                                Some(true),
                                            ),
                                            Err(err) => drv_run.commit_recovered_call_terminal(
                                                &call_run,
                                                "failed",
                                                error_content(&err.code, Some(&err.to_string())),
                                                true,
                                                Some(json!({"code": err.code, "message": err.to_string()})),
                                                Some(ev),
                                                Some(true),
                                            ),
                                        }
                                    }
                                    Err(err) => {
                                        // P1-5: Never leave recovered call stuck in "running" on storage error!
                                        drv_run.commit_recovered_call_terminal(
                                            &call_run,
                                            "failed",
                                            error_content(&err.code, Some("Failed to store evidence.")),
                                            true,
                                            Some(json!({"code": err.code})),
                                            None,
                                            Some(true),
                                        );
                                    }
                                }
                            }
                            Err(err) => {
                                let code = if timed_out {
                                    "tool-timeout".to_owned()
                                } else {
                                    err.code.clone()
                                };
                                drv_run.commit_recovered_call_terminal(
                                    &call_run,
                                    "failed",
                                    error_content(&code, Some(&err.to_string())),
                                    true,
                                    Some(json!({"code": code, "message": err.to_string()})),
                                    None,
                                    Some(true),
                                );
                            }
                        }
                    }) as BoxFuture<()>
                });

                let call_cq = item.call.clone();
                let drv_cq = Arc::clone(&drv);
                let cancel_rec_q = Box::new(move || {
                    if !*drv_cq.cancel_rx.borrow() {
                        drv_cq.commit_recovered_call_terminal(
                            &call_cq,
                            "not-executed",
                            error_content("cancelled", Some("Recovered tool call cancelled while queued.")),
                            true,
                            Some(json!({"code": "cancelled"})),
                            None,
                            Some(false),
                        );
                    }
                    let _ = exec_tx.send(true);
                });

                let mode = if sset.contains(&tname) {
                    LaneMode::Serial
                } else {
                    LaneMode::Parallel
                };
                st_ref.scheduler.admit(vec![ScheduledCall {
                    call_ref: item.call["callRef"].as_str().unwrap_or_default().to_owned(),
                    mode,
                    start: start_rec,
                    cancel_queued: Some(cancel_rec_q),
                }]);
                wait_true(&mut exec_rx).await;
            }));
        }

        for h in handles {
            let _ = h.await;
        }

        if !*self.cancel_rx.borrow() {
            self.session.with_state(|st| {
                st.pair_unpaired_calls_locked(&self.cid, turn_id, request_id)
            })?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_recovered_call_terminal(
        &self,
        call_rec: &Value,
        status: &str,
        content: String,
        is_error: bool,
        error: Option<Value>,
        evidence: Option<Value>,
        dispatch_started: Option<bool>,
    ) {
        self.commit_recovered_call_terminal_full(
            call_rec,
            status,
            content,
            None,
            is_error,
            error,
            evidence,
            None,
            dispatch_started,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_recovered_call_terminal_full(
        &self,
        call_rec: &Value,
        status: &str,
        content: String,
        receipt_parts: Option<Vec<Value>>,
        is_error: bool,
        error: Option<Value>,
        evidence: Option<Value>,
        continuation: Option<Value>,
        dispatch_started: Option<bool>,
    ) {
        let cref = call_rec["callRef"].as_str().unwrap_or_default();
        let _ = self.session.with_state(|st| -> Result<()> {
            let mut upd = st
                .journal
                .records()
                .get(&format!("call:{cref}"))
                .filter(|v| v.is_object())
                .cloned()
                .unwrap_or_else(|| call_rec.clone());
            upd["status"] = json!(status);
            upd["receiptContent"] = json!(content);
            upd["receiptIsError"] = json!(is_error);
            upd["finishedAt"] = json!(now());
            if let Some(rp) = receipt_parts
                && !is_error
            {
                upd["receiptParts"] = Value::Array(rp);
            }
            if let Some(ds) = dispatch_started {
                upd["dispatchStarted"] = json!(ds);
            }
            if let Some(err) = error {
                upd["error"] = err;
            }
            if let Some(ev) = evidence {
                upd["evidence"] = ev;
            }
            if let Some(cont) = continuation {
                upd["continuation"] = cont;
            }
            st.commit_changes(&[call_change(upd)])?;
            Ok(())
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn record_attempt_terminal(
        &self,
        req_ref: &str,
        turn_id: &str,
        model_key: &str,
        started_at: &str,
        status: &str,
        code: &str,
        usage: Option<&Value>,
    ) {
        let _ = self.session.with_state(|st| -> Result<()> {
            let mut rec = json!({
                "requestRef": req_ref,
                "number": 1,
                "status": status,
                "conversationId": self.cid,
                "turnId": turn_id,
                "purpose": "turn",
                "model": model_key,
                "error": {"code": code},
                "createdAt": started_at,
                "finishedAt": now(),
            });
            if let Some(u) = usage
                && u.as_object().is_some_and(|m| !m.is_empty())
            {
                rec["usage"] = u.clone();
            }
            st.commit_accounting_changes(&[attempt_change(rec)])?;
            Ok(())
        });
    }

    fn complete_turn(
        &self,
        turn_id: &str,
        request_id: &str,
        output: Value,
        output_kind: &str,
        response_ref: Option<&str>,
    ) -> Result<()> {
        self.set_phase("Idle");
        self.session.with_state(|st| -> Result<()> {
            let Some(conv) = st.get_conversation(&self.cid) else {
                return Ok(());
            };
            let stamp = now();
            let turns = load_conversation_turns(st.journal.records(), &self.cid);
            let existing = turns
                .into_iter()
                .find(|t| t["turnId"].as_str() == Some(turn_id));
            let mut turn_rec = existing.unwrap_or_else(|| {
                json!({
                    "turnId": turn_id,
                    "conversationId": self.cid,
                    "requestId": request_id,
                    "createdAt": stamp,
                })
            });
            turn_rec["status"] = json!("completed");
            turn_rec["output"] = output.clone();
            turn_rec["outputKind"] = json!(output_kind);
            turn_rec["finishedAt"] = json!(stamp);
            if let Some(rref) = response_ref {
                turn_rec["responseRef"] = json!(rref);
            } else if let Some(obj) = turn_rec.as_object_mut() {
                obj.remove("responseRef");
            }

            let mut upd_conv = conv;
            if let Some(obj) = upd_conv.as_object_mut() {
                obj.remove("pauseReason");
                obj.remove("pauseNote");
            }
            if upd_conv["retention"].as_str() == Some("ephemeral") {
                upd_conv["lifecycle"] = json!("closed");
                upd_conv["closedAt"] = json!(stamp);
            } else {
                upd_conv["lifecycle"] = json!("idle");
            }
            upd_conv["updatedAt"] = json!(stamp);

            st.commit_with_timeline_point(
                &[turn_change(turn_rec), conversation_change(upd_conv)],
                "conversation-turn",
            )?;
            Ok(())
        })?;
        self.session.notify_state_change();
        Ok(())
    }

    fn fail_turn(&self, turn_id: &str, request_id: &str, code: &str, message: &str) {
        self.set_phase("Idle");
        let mut cancelled_interactions: Vec<Value> = Vec::new();
        let _ = self.session.with_state(|st| -> Result<()> {
            let Some(conv) = st.get_conversation(&self.cid) else {
                return Ok(());
            };
            let stamp = now();
            let mut changes: Vec<Value> = Vec::new();
            let mut cursor = conv["messageCount"].as_u64().unwrap_or(0);

            // P0-3: Cancel all pending HITL interactions for this conversation atomically.
            for mut inter in crate::records::interaction::load_interactions(
                st.journal.records(),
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
            for (k, v) in st.journal.records() {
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
            let msgs = load_conversation_messages(st.journal.records(), &self.cid);
            let mut paired_refs: HashSet<String> = msgs
                .iter()
                .filter(|m| m["role"].as_str() == Some("tool"))
                .filter_map(|m| m["callRef"].as_str().map(str::to_owned))
                .collect();
            for m in &msgs {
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
                            .records()
                            .get(&format!("call:{cref}"))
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

            let turns = load_conversation_turns(st.journal.records(), &self.cid);
            let existing = turns
                .into_iter()
                .find(|t| t["turnId"].as_str() == Some(turn_id));
            let mut turn_rec = existing.unwrap_or_else(|| {
                json!({
                    "turnId": turn_id,
                    "conversationId": self.cid,
                    "requestId": request_id,
                    "createdAt": stamp,
                })
            });
            turn_rec["status"] = json!("failed");
            turn_rec["code"] = json!(code);
            turn_rec["error"] = json!({"code": code, "message": message});
            turn_rec["finishedAt"] = json!(stamp);

            let mut upd_conv = conv;
            upd_conv["messageCount"] = json!(cursor);
            if let Some(obj) = upd_conv.as_object_mut() {
                obj.remove("pauseReason");
                obj.remove("pauseNote");
            }
            if upd_conv["retention"].as_str() == Some("ephemeral") {
                upd_conv["lifecycle"] = json!("closed");
                upd_conv["closedAt"] = json!(stamp);
            } else {
                upd_conv["lifecycle"] = json!("idle");
            }
            upd_conv["updatedAt"] = json!(stamp);

            changes.push(turn_change(turn_rec));
            changes.push(conversation_change(upd_conv));
            st.commit_with_timeline_point(&changes, "conversation-turn")?;
            Ok(())
        });
        if !cancelled_interactions.is_empty() {
            self.session
                .interactions()
                .notify_settled_batch(&cancelled_interactions);
        }
    }
}

enum BoundaryAction {
    Continue,
    Pause,
    Cancelled,
}

struct BoundaryResult {
    action: BoundaryAction,
    conv: Value,
}

async fn wait_true(rx: &mut watch::Receiver<bool>) {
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

async fn wait_done(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

async fn await_all_done(rxs: &mut [watch::Receiver<bool>]) {
    for rx in rxs {
        wait_done(rx).await;
    }
}

async fn await_interaction_or_abort(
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
async fn await_ask_user_or_interrupt(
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
