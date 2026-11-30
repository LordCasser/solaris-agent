//! Per-Turn adaptive coalescing & CompletionGate coordinator (Layer 2).

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{Notify, watch};

use crate::errors::{Error, Result};

use super::turn_scheduler::TurnScheduler;

const QUIET_WIN: Duration = Duration::from_millis(250);
const MAX_WIN: Duration = Duration::from_millis(750);
const ERROR_WIN: Duration = Duration::from_millis(100);

pub(crate) struct SchedulingTurn {
    pub scheduler: TurnScheduler,
    notify: Arc<Notify>,
}

impl SchedulingTurn {
    pub(crate) fn new(max_concurrent_tools: usize) -> Self {
        let scheduler = TurnScheduler::new(max_concurrent_tools);
        let notify = scheduler.notifier();
        Self { scheduler, notify }
    }

    pub(crate) fn notify(&self) {
        self.notify.notify_waiters();
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn wait_for_round(
        &self,
        batch_refs: &[String],
        non_ack_refs: &Arc<Mutex<HashSet<String>>>,
        is_terminal: impl Fn(&str) -> bool,
        is_error: impl Fn(&str) -> bool,
        get_remaining_duration: impl Fn() -> Option<Duration>,
        cancel_rx: &watch::Receiver<bool>,
        batch_abort_rx: &watch::Receiver<bool>,
        has_boundary: impl Fn() -> bool,
    ) -> Result<()> {
        let mut first_terminal_at: Option<tokio::time::Instant> = None;
        let mut last_terminal_at: Option<tokio::time::Instant> = None;
        let mut saw_error_at: Option<tokio::time::Instant> = None;
        let mut prev_terminal_count = 0usize;
        let mut was_blocking_non_ack = false;
        // Clone watch receivers ONCE before checking state so no edge is ever missed!
        let mut c_rx = cancel_rx.clone();
        let mut b_rx = batch_abort_rx.clone();

        loop {
            // Register Notify waiter BEFORE evaluating predicates (Tokio enable() prevents lost wakeups!).
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if *c_rx.borrow() || *b_rx.borrow() {
                return Ok(());
            }
            let rem_budget = get_remaining_duration();
            if rem_budget.is_some_and(|d| d.is_zero()) {
                return Err(Error::new("turn-duration-exceeded", 408));
            }

            let now_t = tokio::time::Instant::now();
            let terminal_refs: Vec<&String> =
                batch_refs.iter().filter(|r| is_terminal(r)).collect();
            let non_terminal: Vec<&String> =
                batch_refs.iter().filter(|r| !is_terminal(r)).collect();

            if non_terminal.is_empty() {
                return Ok(());
            }

            if terminal_refs.len() > prev_terminal_count {
                prev_terminal_count = terminal_refs.len();
                if first_terminal_at.is_none() {
                    first_terminal_at = Some(now_t);
                }
                last_terminal_at = Some(now_t);
                if saw_error_at.is_none() && terminal_refs.iter().any(|r| is_error(r)) {
                    saw_error_at = Some(now_t);
                }
            }

            let blocking_non_ack = {
                let guard = non_ack_refs.lock().unwrap();
                non_terminal.iter().any(|r| guard.contains(*r))
            };

            if blocking_non_ack {
                was_blocking_non_ack = true;
            } else {
                if was_blocking_non_ack {
                    was_blocking_non_ack = false;
                    if first_terminal_at.is_some() {
                        first_terminal_at = Some(now_t);
                        last_terminal_at = Some(now_t);
                    }
                    if saw_error_at.is_some() {
                        saw_error_at = Some(now_t);
                    }
                }
                if has_boundary() {
                    return Ok(());
                }
                if let Some(et) = saw_error_at
                    && now_t.saturating_duration_since(et) >= ERROR_WIN
                {
                    return Ok(());
                }
                if let (Some(ft), Some(lt)) = (first_terminal_at, last_terminal_at)
                    && (now_t.saturating_duration_since(lt) >= QUIET_WIN
                        || now_t.saturating_duration_since(ft) >= MAX_WIN)
                {
                    return Ok(());
                }
            }

            let mut wait_dur: Option<Duration> = None;
            if !blocking_non_ack {
                if let Some(et) = saw_error_at {
                    wait_dur = Some(
                        ERROR_WIN
                            .saturating_sub(now_t.saturating_duration_since(et))
                            .max(Duration::from_millis(5)),
                    );
                } else if let (Some(ft), Some(lt)) = (first_terminal_at, last_terminal_at) {
                    let q_rem = QUIET_WIN.saturating_sub(now_t.saturating_duration_since(lt));
                    let m_rem = MAX_WIN.saturating_sub(now_t.saturating_duration_since(ft));
                    wait_dur = Some(q_rem.min(m_rem).max(Duration::from_millis(5)));
                }
            }
            if let Some(rb) = rem_budget {
                let clamped = rb.max(Duration::from_millis(5));
                wait_dur = Some(match wait_dur {
                    Some(w) => w.min(clamped),
                    None => clamped,
                });
            }

            match wait_dur {
                Some(d) => {
                    tokio::select! {
                        _ = &mut notified => {}
                        _ = tokio::time::sleep(d) => {}
                        _ = wait_watch_true(&mut c_rx) => {}
                        _ = wait_watch_true(&mut b_rx) => {}
                    }
                }
                None => {
                    tokio::select! {
                        _ = &mut notified => {}
                        _ = wait_watch_true(&mut c_rx) => {}
                        _ = wait_watch_true(&mut b_rx) => {}
                    }
                }
            }
        }
    }

    pub(crate) async fn drain_for_completion_gate(
        &self,
        running_refs_fn: impl Fn() -> Vec<String>,
        mut has_new_failure_fn: impl FnMut() -> bool,
        get_remaining_duration: impl Fn() -> Option<Duration>,
        cancel_rx: &watch::Receiver<bool>,
        has_boundary: impl Fn() -> bool,
    ) -> Result<&'static str> {
        let mut c_rx = cancel_rx.clone();
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if *c_rx.borrow() {
                return Ok("cancelled");
            }
            if has_boundary() {
                return Ok("boundary-preempted");
            }
            if has_new_failure_fn() {
                return Ok("failure-preempted");
            }
            if running_refs_fn().is_empty() {
                return Ok("drained");
            }
            let rem = get_remaining_duration();
            if rem.is_some_and(|d| d.is_zero()) {
                return Err(Error::new("turn-duration-exceeded", 408));
            }
            match rem {
                Some(d) => {
                    tokio::select! {
                        _ = &mut notified => {}
                        _ = tokio::time::sleep(d.max(Duration::from_millis(5))) => {}
                        _ = wait_watch_true(&mut c_rx) => {}
                    }
                }
                None => {
                    tokio::select! {
                        _ = &mut notified => {}
                        _ = wait_watch_true(&mut c_rx) => {}
                    }
                }
            }
        }
    }

    pub(crate) async fn close(&self) {
        self.scheduler.stop().await;
    }
}

async fn wait_watch_true(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
