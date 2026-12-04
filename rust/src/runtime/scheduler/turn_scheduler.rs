//! Five-lane Tokio TurnScheduler (control / suspend / parallel / serial + HITL slot release).

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use tokio::sync::{Notify, watch};

use crate::definitions::BoxFuture;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LaneMode {
    Control,
    Suspend,
    Parallel,
    Serial,
}

pub(crate) type StartFn = Box<dyn FnOnce(watch::Receiver<bool>) -> BoxFuture<()> + Send>;
pub(crate) type CancelQueuedFn = Box<dyn FnOnce() + Send>;

pub(crate) struct ScheduledCall {
    pub call_ref: String,
    pub mode: LaneMode,
    pub start: StartFn,
    pub cancel_queued: Option<CancelQueuedFn>,
}

struct ActiveSlot {
    call_ref: String,
    cancel_tx: watch::Sender<bool>,
    handle: Option<tokio::task::JoinHandle<()>>,
    slot_released: bool,
}

struct SchedulerInner {
    limit: usize,
    closed: bool,
    queue: VecDeque<ScheduledCall>,
    running_pool: HashMap<String, ActiveSlot>,
    running_serial: Option<ActiveSlot>,
    running_nonpool: HashMap<String, ActiveSlot>,
    awaiting_approval: HashMap<String, (LaneMode, watch::Sender<bool>)>,
    approval_monitors: HashMap<String, tokio::task::JoinHandle<()>>,
}

#[derive(Clone)]
pub(crate) struct TurnScheduler {
    inner: Arc<Mutex<SchedulerInner>>,
    notify: Arc<Notify>,
}

impl TurnScheduler {
    pub(crate) fn new(max_concurrent_tools: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(SchedulerInner {
                limit: max_concurrent_tools.max(1),
                closed: false,
                queue: VecDeque::new(),
                running_pool: HashMap::new(),
                running_serial: None,
                running_nonpool: HashMap::new(),
                awaiting_approval: HashMap::new(),
                approval_monitors: HashMap::new(),
            })),
            notify: Arc::new(Notify::new()),
        }
    }

    pub(crate) fn notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.notify)
    }

    pub(crate) fn admit(&self, calls: Vec<ScheduledCall>) {
        let mut cancel_callbacks: Vec<CancelQueuedFn> = Vec::new();
        {
            let mut g = self.inner.lock().unwrap();
            if g.closed {
                for c in calls {
                    if let Some(cb) = c.cancel_queued {
                        cancel_callbacks.push(cb);
                    }
                }
            } else {
                for c in calls {
                    if matches!(c.mode, LaneMode::Control | LaneMode::Suspend) {
                        self.launch_nonpool_locked(&mut g, c);
                    } else {
                        g.queue.push_back(c);
                    }
                }
                self.pump_locked(&mut g);
            }
        }
        for cb in cancel_callbacks {
            cb();
        }
        self.notify.notify_waiters();
    }

    fn launch_nonpool_locked(&self, g: &mut SchedulerInner, entry: ScheduledCall) {
        let (tx, rx) = watch::channel(false);
        let cref = entry.call_ref.clone();
        let sched = self.clone();
        let cref_task = cref.clone();
        let start = entry.start;
        let handle = tokio::spawn(async move {
            (start)(rx).await;
            {
                let mut lg = sched.inner.lock().unwrap();
                lg.running_nonpool.remove(&cref_task);
                sched.pump_locked(&mut lg);
            }
            sched.notify.notify_waiters();
        });
        g.running_nonpool.insert(
            cref.clone(),
            ActiveSlot {
                call_ref: cref,
                cancel_tx: tx,
                handle: Some(handle),
                slot_released: false,
            },
        );
    }

    fn pump_locked(&self, g: &mut SchedulerInner) {
        if g.closed {
            return;
        }
        while let Some(head) = g.queue.front() {
            match head.mode {
                LaneMode::Serial => {
                    if g.running_serial.is_some() || !g.running_pool.is_empty() {
                        break;
                    }
                    let entry = g.queue.pop_front().unwrap();
                    self.launch_serial_locked(g, entry);
                    break;
                }
                LaneMode::Parallel => {
                    if g.running_serial.is_some() || g.running_pool.len() >= g.limit {
                        break;
                    }
                    let entry = g.queue.pop_front().unwrap();
                    self.launch_parallel_locked(g, entry);
                }
                LaneMode::Control | LaneMode::Suspend => {
                    let entry = g.queue.pop_front().unwrap();
                    self.launch_nonpool_locked(g, entry);
                }
            }
        }
    }

    fn launch_parallel_locked(&self, g: &mut SchedulerInner, entry: ScheduledCall) {
        let (tx, rx) = watch::channel(false);
        let cref = entry.call_ref.clone();
        let sched = self.clone();
        let cref_task = cref.clone();
        let start = entry.start;
        let handle = tokio::spawn(async move {
            (start)(rx).await;
            {
                let mut lg = sched.inner.lock().unwrap();
                if let Some(slot) = lg.running_pool.get(&cref_task)
                    && !slot.slot_released
                {
                    lg.running_pool.remove(&cref_task);
                    sched.pump_locked(&mut lg);
                }
            }
            sched.notify.notify_waiters();
        });
        g.running_pool.insert(
            cref.clone(),
            ActiveSlot {
                call_ref: cref,
                cancel_tx: tx,
                handle: Some(handle),
                slot_released: false,
            },
        );
    }

    fn launch_serial_locked(&self, g: &mut SchedulerInner, entry: ScheduledCall) {
        let (tx, rx) = watch::channel(false);
        let cref = entry.call_ref.clone();
        let sched = self.clone();
        let cref_task = cref.clone();
        let start = entry.start;
        let handle = tokio::spawn(async move {
            (start)(rx).await;
            {
                let mut lg = sched.inner.lock().unwrap();
                if let Some(ref slot) = lg.running_serial
                    && slot.call_ref == cref_task
                    && !slot.slot_released
                {
                    lg.running_serial = None;
                    sched.pump_locked(&mut lg);
                }
            }
            sched.notify.notify_waiters();
        });
        g.running_serial = Some(ActiveSlot {
            call_ref: cref,
            cancel_tx: tx,
            handle: Some(handle),
            slot_released: false,
        });
    }

    /// Release pool/serial slot IMMEDIATELY while call waits for human approval (Layer 5).
    pub(crate) fn suspend_for_approval(&self, call_ref: &str) {
        {
            let mut g = self.inner.lock().unwrap();
            if let Some(mut slot) = g.running_pool.remove(call_ref) {
                slot.slot_released = true;
                g.awaiting_approval
                    .insert(call_ref.to_owned(), (LaneMode::Parallel, slot.cancel_tx));
                self.pump_locked(&mut g);
            } else if g
                .running_serial
                .as_ref()
                .is_some_and(|s| s.call_ref == call_ref)
            {
                if let Some(mut slot) = g.running_serial.take() {
                    slot.slot_released = true;
                    g.awaiting_approval
                        .insert(call_ref.to_owned(), (LaneMode::Serial, slot.cancel_tx));
                }
                self.pump_locked(&mut g);
            }
        }
        self.notify.notify_waiters();
    }

    /// Track a spawned approval-wait monitor task so `TurnScheduler::stop()` drains and aborts it.
    pub(crate) fn track_approval_monitor(
        &self,
        call_ref: &str,
        handle: tokio::task::JoinHandle<()>,
    ) {
        let mut g = self.inner.lock().unwrap();
        if g.closed {
            handle.abort();
            return;
        }
        if let Some(old) = g.approval_monitors.insert(call_ref.to_owned(), handle) {
            old.abort();
        }
    }

    /// Re-enqueue an approved tool call at the FRONT of the queue (high-priority slot reclaim).
    pub(crate) fn resume_approved(
        &self,
        call_ref: &str,
        start: StartFn,
        cancel_queued: Option<CancelQueuedFn>,
    ) -> bool {
        let ok = {
            let mut g = self.inner.lock().unwrap();
            g.approval_monitors.remove(call_ref);
            let Some((mode, _prev_tx)) = g.awaiting_approval.remove(call_ref) else {
                return false;
            };
            if g.closed {
                return false;
            }
            g.queue.push_front(ScheduledCall {
                call_ref: call_ref.to_owned(),
                mode,
                start,
                cancel_queued,
            });
            self.pump_locked(&mut g);
            true
        };
        self.notify.notify_waiters();
        ok
    }

    pub(crate) fn finish_without_slot(&self, call_ref: &str) {
        {
            let mut g = self.inner.lock().unwrap();
            g.approval_monitors.remove(call_ref);
            g.awaiting_approval.remove(call_ref);
            self.pump_locked(&mut g);
        }
        self.notify.notify_waiters();
    }

    /// P1-A: Cancel every currently queued & running call WITHOUT closing the scheduler!
    pub(crate) fn cancel_all_live(&self) {
        let mut cancel_callbacks: Vec<CancelQueuedFn> = Vec::new();
        {
            let mut g = self.inner.lock().unwrap();
            while let Some(item) = g.queue.pop_front() {
                if let Some(cb) = item.cancel_queued {
                    cancel_callbacks.push(cb);
                }
            }
            for (_, tx) in g.awaiting_approval.values() {
                let _ = tx.send(true);
            }
            for slot in g.running_pool.values() {
                let _ = slot.cancel_tx.send(true);
            }
            if let Some(ref slot) = g.running_serial {
                let _ = slot.cancel_tx.send(true);
            }
            for slot in g.running_nonpool.values() {
                let _ = slot.cancel_tx.send(true);
            }
        }
        for cb in cancel_callbacks {
            cb();
        }
        self.notify.notify_waiters();
    }

    /// Permanently close scheduler, cancel queued & running work, and drain within a bounded window.
    pub(crate) async fn stop(&self) {
        let mut cancel_callbacks: Vec<CancelQueuedFn> = Vec::new();
        let mut handles: Vec<tokio::task::JoinHandle<()>> = Vec::new();
        {
            let mut g = self.inner.lock().unwrap();
            g.closed = true;
            while let Some(item) = g.queue.pop_front() {
                if let Some(cb) = item.cancel_queued {
                    cancel_callbacks.push(cb);
                }
            }
            for (_, (_, tx)) in g.awaiting_approval.drain() {
                let _ = tx.send(true);
            }
            for (_, h) in g.approval_monitors.drain() {
                handles.push(h);
            }
            for slot in g.running_pool.values_mut() {
                let _ = slot.cancel_tx.send(true);
                if let Some(h) = slot.handle.take() {
                    handles.push(h);
                }
            }
            if let Some(ref mut slot) = g.running_serial {
                let _ = slot.cancel_tx.send(true);
                if let Some(h) = slot.handle.take() {
                    handles.push(h);
                }
            }
            for slot in g.running_nonpool.values_mut() {
                let _ = slot.cancel_tx.send(true);
                if let Some(h) = slot.handle.take() {
                    handles.push(h);
                }
            }
        }
        for cb in cancel_callbacks {
            cb();
        }
        self.notify.notify_waiters();
        // P0-4: Bounded graceful drain window (250ms), then abort any uncooperative tasks!
        let drain_deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(250);
        for mut h in handles {
            let now_i = tokio::time::Instant::now();
            if now_i >= drain_deadline {
                h.abort();
                let _ = h.await;
            } else if tokio::time::timeout_at(drain_deadline, &mut h)
                .await
                .is_err()
            {
                h.abort();
                let _ = h.await;
            }
        }
    }
}
