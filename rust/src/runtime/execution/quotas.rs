//! Three-tier orthogonal quota enforcement: Tier 1 turn budgets, Tier 2 watchdogs, Tier 3 session watermark.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use tokio::sync::{Notify, watch};

use crate::definitions::ProfileLimits;
use crate::errors::{Error, Result};

/// Resolve effective `turnDurationMs`: if `activeBinding` explicitly sets `"turnDurationMs"`
/// (including `null` via `timeout(null)`), honor it; otherwise fall back to `limits.turn_duration_ms`.
pub(crate) fn resolve_turn_duration_ms(
    active_binding: &Value,
    limits: &ProfileLimits,
) -> Option<u64> {
    if let Some(obj) = active_binding.as_object()
        && let Some(val) = obj.get("turnDurationMs")
    {
        return val.as_u64();
    }
    limits.turn_duration_ms
}

struct QuotaInner {
    steps: u64,
    model_calls: u64,
    tool_calls: u64,
    active_elapsed: Duration,
    running_since: Option<tokio::time::Instant>,
    hitl_wait_depth: usize,
}

/// Tier 1 per-turn soft budgets with pausable active duration (excludes HITL wait time).
#[derive(Clone)]
pub(crate) struct TurnQuotaTracker {
    inner: Arc<Mutex<QuotaInner>>,
}

pub(crate) struct HitlWaitGuard {
    tracker: TurnQuotaTracker,
}

impl Drop for HitlWaitGuard {
    fn drop(&mut self) {
        let mut g = self.tracker.inner.lock().unwrap();
        g.hitl_wait_depth = g.hitl_wait_depth.saturating_sub(1);
        if g.hitl_wait_depth == 0 {
            g.running_since = Some(tokio::time::Instant::now());
        }
    }
}

impl TurnQuotaTracker {
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(QuotaInner {
                steps: 0,
                model_calls: 0,
                tool_calls: 0,
                active_elapsed: Duration::ZERO,
                running_since: None,
                hitl_wait_depth: 0,
            })),
        }
    }

    /// Reset Tier 1 counters ONLY when opening a fresh Turn from Idle (NEVER on Paused resume!).
    pub(crate) fn reset_for_fresh_turn(&self) {
        let mut g = self.inner.lock().unwrap();
        g.steps = 0;
        g.model_calls = 0;
        g.tool_calls = 0;
        g.active_elapsed = Duration::ZERO;
        g.running_since = Some(tokio::time::Instant::now());
        g.hitl_wait_depth = 0;
    }

    /// Resume active duration clock without resetting Tier 1 counters (P1-4).
    pub(crate) fn resume_clock(&self) {
        let mut g = self.inner.lock().unwrap();
        if g.hitl_wait_depth == 0 && g.running_since.is_none() {
            g.running_since = Some(tokio::time::Instant::now());
        }
    }

    pub(crate) fn pause_clock(&self) {
        let mut g = self.inner.lock().unwrap();
        if let Some(since) = g.running_since.take() {
            g.active_elapsed += since.elapsed();
        }
    }

    pub(crate) fn steps(&self) -> u64 {
        self.inner.lock().unwrap().steps
    }

    pub(crate) fn model_calls(&self) -> u64 {
        self.inner.lock().unwrap().model_calls
    }

    pub(crate) fn enter_hitl_wait(&self) -> HitlWaitGuard {
        let mut g = self.inner.lock().unwrap();
        if g.hitl_wait_depth == 0
            && let Some(since) = g.running_since.take()
        {
            g.active_elapsed += since.elapsed();
        }
        g.hitl_wait_depth += 1;
        HitlWaitGuard {
            tracker: self.clone(),
        }
    }

    pub(crate) fn inc_steps(&self) {
        self.inner.lock().unwrap().steps += 1;
    }

    pub(crate) fn inc_model_calls(&self) {
        self.inner.lock().unwrap().model_calls += 1;
    }

    pub(crate) fn add_tool_calls(&self, count: u64) {
        self.inner.lock().unwrap().tool_calls += count;
    }

    pub(crate) fn remaining_duration(&self, turn_duration_ms: Option<u64>) -> Option<Duration> {
        let limit_ms = turn_duration_ms?;
        let g = self.inner.lock().unwrap();
        if g.hitl_wait_depth > 0 {
            return None;
        }
        let mut elapsed = g.active_elapsed;
        if let Some(since) = g.running_since {
            elapsed += since.elapsed();
        }
        let limit = Duration::from_millis(limit_ms);
        Some(limit.saturating_sub(elapsed))
    }

    pub(crate) fn check_before_step(
        &self,
        limits: &ProfileLimits,
        active_binding: &Value,
    ) -> Result<()> {
        let (steps, model_calls) = {
            let g = self.inner.lock().unwrap();
            (g.steps, g.model_calls)
        };
        if let Some(max_steps) = limits.max_turn_steps
            && steps >= max_steps
        {
            return Err(Error::new("turn-step-limit", 429));
        }
        if let Some(max_models) = limits.max_turn_model_calls
            && model_calls >= max_models
        {
            return Err(Error::new("turn-model-limit", 429));
        }
        let turn_dur = resolve_turn_duration_ms(active_binding, limits);
        if let Some(rem) = self.remaining_duration(turn_dur)
            && rem.is_zero()
        {
            return Err(Error::new("turn-duration-exceeded", 408));
        }
        Ok(())
    }

    pub(crate) fn check_tool_budget(&self, limits: &ProfileLimits, count: u64) -> Result<()> {
        if let Some(max_tools) = limits.max_turn_tool_calls {
            let cur = self.inner.lock().unwrap().tool_calls;
            if cur + count > max_tools {
                return Err(Error::new("turn-tool-limit", 429));
            }
        }
        Ok(())
    }

    /// Await `fut` while honoring live pausable `turnDurationMs` and optional interrupt/cancel (P1-2 / P1-4).
    pub(crate) async fn race_with_turn_duration<T, Fut>(
        &self,
        fut: Fut,
        get_turn_duration_ms: impl Fn() -> Option<u64>,
        cancel_rx: &watch::Receiver<bool>,
        interrupt_rx: Option<&watch::Receiver<bool>>,
    ) -> Result<T>
    where
        Fut: Future<Output = T>,
    {
        tokio::pin!(fut);
        let mut c_rx = cancel_rx.clone();
        let mut i_rx = interrupt_rx.cloned();
        loop {
            if *c_rx.borrow() {
                return Err(Error::new("cancelled", 499));
            }
            if i_rx.as_ref().is_some_and(|r| *r.borrow()) {
                return Err(Error::new("interrupted", 499));
            }
            let rem = self.remaining_duration(get_turn_duration_ms());
            if rem.is_some_and(|d| d.is_zero()) {
                return Err(Error::new("turn-duration-exceeded", 408));
            }
            let poll = match rem {
                Some(r) => r.min(Duration::from_millis(50)).max(Duration::from_millis(5)),
                None => Duration::from_millis(50),
            };
            let wait_int = async {
                match i_rx.as_mut() {
                    Some(rx) => loop {
                        if *rx.borrow() {
                            return;
                        }
                        if rx.changed().await.is_err() {
                            std::future::pending::<()>().await;
                        }
                    },
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                biased;
                res = &mut fut => return Ok(res),
                _ = async {
                    loop {
                        if *c_rx.borrow() {
                            return;
                        }
                        if c_rx.changed().await.is_err() {
                            std::future::pending::<()>().await;
                        }
                    }
                } => return Err(Error::new("cancelled", 499)),
                _ = wait_int => return Err(Error::new("interrupted", 499)),
                _ = tokio::time::sleep(poll) => {}
            }
        }
    }
}

/// Tier 2 isolated single-tool timeout with `heartbeat()` liveness reset.
pub(crate) struct ToolWatchdog {
    timed_out: Arc<AtomicBool>,
    cancel_tx: watch::Sender<bool>,
    cancel_rx: watch::Receiver<bool>,
    deadline_ms: Arc<AtomicU64>,
    timeout_ms: Option<u64>,
    notify: Arc<Notify>,
    task: Option<tokio::task::JoinHandle<()>>,
    origin: tokio::time::Instant,
}

impl ToolWatchdog {
    pub(crate) fn new(timeout_ms: Option<u64>, parent_cancel: &watch::Receiver<bool>) -> Self {
        let origin = tokio::time::Instant::now();
        let (cancel_tx, cancel_rx) = watch::channel(*parent_cancel.borrow());
        let timed_out = Arc::new(AtomicBool::new(false));
        let deadline_ms = Arc::new(AtomicU64::new(timeout_ms.unwrap_or(0)));
        let notify = Arc::new(Notify::new());

        let task = {
            let mut p_rx = parent_cancel.clone();
            let c_tx = cancel_tx.clone();
            let to_flag = Arc::clone(&timed_out);
            let dl = Arc::clone(&deadline_ms);
            let n = Arc::clone(&notify);
            Some(tokio::spawn(async move {
                loop {
                    let notified = n.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if *p_rx.borrow() {
                        let _ = c_tx.send(true);
                        return;
                    }
                    if let Some(_tms) = timeout_ms {
                        let target_ms = dl.load(Ordering::SeqCst);
                        let target = origin + Duration::from_millis(target_ms);
                        let now_i = tokio::time::Instant::now();
                        if now_i >= target {
                            to_flag.store(true, Ordering::SeqCst);
                            let _ = c_tx.send(true);
                            return;
                        }
                        let rem = target - now_i;
                        tokio::select! {
                            _ = tokio::time::sleep(rem) => {}
                            _ = &mut notified => {}
                            res = p_rx.changed() => {
                                if res.is_err() {
                                    // Parent channel dropped without cancel: keep monitoring timeout.
                                } else if *p_rx.borrow() {
                                    let _ = c_tx.send(true);
                                    return;
                                }
                            }
                        }
                    } else {
                        match p_rx.changed().await {
                            Ok(()) if *p_rx.borrow() => {
                                let _ = c_tx.send(true);
                                return;
                            }
                            Ok(()) => {}
                            Err(_) => return,
                        }
                    }
                }
            }))
        };

        Self {
            timed_out,
            cancel_tx,
            cancel_rx,
            deadline_ms,
            timeout_ms,
            notify,
            task,
            origin,
        }
    }

    pub(crate) fn cancel_rx(&self) -> watch::Receiver<bool> {
        self.cancel_rx.clone()
    }

    pub(crate) fn timed_out(&self) -> bool {
        self.timed_out.load(Ordering::SeqCst)
    }

    pub(crate) fn heartbeat_fn(&self) -> Arc<dyn Fn() + Send + Sync> {
        let dl = Arc::clone(&self.deadline_ms);
        let to = Arc::clone(&self.timed_out);
        let n = Arc::clone(&self.notify);
        let origin = self.origin;
        let tms = self.timeout_ms;
        Arc::new(move || {
            if let Some(ms) = tms
                && !to.load(Ordering::SeqCst)
            {
                let elapsed = origin.elapsed().as_millis() as u64;
                dl.store(elapsed.saturating_add(ms), Ordering::SeqCst);
                n.notify_waiters();
            }
        })
    }

    pub(crate) fn dispose(&mut self) {
        if let Some(h) = self.task.take() {
            h.abort();
        }
        let _ = self.cancel_tx.send(false);
    }
}

impl Drop for ToolWatchdog {
    fn drop(&mut self) {
        if let Some(h) = self.task.take() {
            h.abort();
        }
    }
}
