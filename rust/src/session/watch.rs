//! Bounded per-subscriber WatchStream with initial `snapshot`, full lifecycle events,
//! and explicit `503 slow-observer(lastCommitSeq)` overflow termination.

use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use futures_util::Stream;
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::errors::{Error, Result};

pub const MAX_WATCH_QUEUE_ITEMS: usize = 128;
pub const MAX_WATCH_QUEUE_BYTES: usize = 1024 * 1024;

struct ObserverMutable {
    queue: VecDeque<(Value, usize)>,
    queued_bytes: usize,
    last_delivered_seq: u64,
    terminal_error: Option<Error>,
    closed: bool,
}

struct ObserverEntry {
    conversation_id: Option<String>,
    state: Mutex<ObserverMutable>,
    notify: Notify,
}

struct HubInner {
    closed: bool,
    observers: HashMap<u64, Arc<ObserverEntry>>,
}

#[derive(Clone)]
pub(crate) struct WatchHub {
    next_id: Arc<AtomicU64>,
    inner: Arc<Mutex<HubInner>>,
}

impl WatchHub {
    pub(crate) fn new(_legacy_hint: usize) -> Self {
        Self {
            next_id: Arc::new(AtomicU64::new(1)),
            inner: Arc::new(Mutex::new(HubInner {
                closed: false,
                observers: HashMap::new(),
            })),
        }
    }

    pub(crate) fn subscribe(
        &self,
        conversation_id: Option<String>,
        initial_snapshot: Value,
    ) -> WatchStream {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let snap_bytes = initial_snapshot.to_string().len();
        let mut g = self.inner.lock().unwrap();
        let is_closed = g.closed;
        let mut queue = VecDeque::new();
        let mut queued_bytes = 0usize;
        if !is_closed {
            queue.push_back((initial_snapshot, snap_bytes));
            queued_bytes = snap_bytes;
        }
        let entry = Arc::new(ObserverEntry {
            conversation_id,
            state: Mutex::new(ObserverMutable {
                queue,
                queued_bytes,
                last_delivered_seq: 0,
                terminal_error: None,
                closed: is_closed,
            }),
            notify: Notify::new(),
        });
        if !is_closed {
            g.observers.insert(id, Arc::clone(&entry));
        }
        drop(g);
        WatchStream {
            id,
            hub: Arc::downgrade(&self.inner),
            entry,
        }
    }

    pub(crate) fn emit(&self, event: Value) {
        let ev_cid = event.get("conversationId").and_then(Value::as_str);
        let mut overflowed_ids: Vec<u64> = Vec::new();
        let mut to_wake: Vec<Arc<ObserverEntry>> = Vec::new();

        let mut ev_bytes_cached: Option<usize> = None;
        {
            let mut g = self.inner.lock().unwrap();
            if g.closed || g.observers.is_empty() {
                return;
            }
            for (&id, obs) in &g.observers {
                if let Some(ref filter_cid) = obs.conversation_id
                    && ev_cid != Some(filter_cid.as_str())
                {
                    continue;
                }
                let ev_bytes = *ev_bytes_cached.get_or_insert_with(|| event.to_string().len());
                let mut st = obs.state.lock().unwrap();
                if st.closed {
                    continue;
                }
                if st.queue.len() >= MAX_WATCH_QUEUE_ITEMS
                    || st.queued_bytes.saturating_add(ev_bytes) > MAX_WATCH_QUEUE_BYTES
                {
                    let last_seq = st.last_delivered_seq;
                    st.queue.clear();
                    st.queued_bytes = 0;
                    st.terminal_error = Some(Error::new("slow-observer", 503).with_details(
                        json!({
                            "constraint": "observation",
                            "lastCommitSeq": last_seq,
                        }),
                    ));
                    st.closed = true;
                    overflowed_ids.push(id);
                    to_wake.push(Arc::clone(obs));
                } else {
                    st.queue.push_back((event.clone(), ev_bytes));
                    st.queued_bytes += ev_bytes;
                    to_wake.push(Arc::clone(obs));
                }
            }
            for id in overflowed_ids {
                g.observers.remove(&id);
            }
        }

        for obs in to_wake {
            obs.notify.notify_waiters();
        }
    }

    pub(crate) fn emit_many(&self, events: Vec<Value>) {
        for ev in events {
            self.emit(ev);
        }
    }

    pub(crate) fn close(&self) {
        let drained: Vec<Arc<ObserverEntry>> = {
            let mut g = self.inner.lock().unwrap();
            g.closed = true;
            g.observers.drain().map(|(_, v)| v).collect()
        };
        for obs in drained {
            {
                let mut st = obs.state.lock().unwrap();
                st.queue.clear();
                st.queued_bytes = 0;
                st.terminal_error = None;
                st.closed = true;
            }
            obs.notify.notify_waiters();
        }
    }
}

pub struct WatchStream {
    id: u64,
    hub: Weak<Mutex<HubInner>>,
    entry: Arc<ObserverEntry>,
}

impl WatchStream {
    /// Receive the next matching event (`Ok(event)`), `Some(Err(slow-observer))` on bounded buffer
    /// overflow, or `None` once the session closes cleanly (or after the terminal error was delivered).
    pub async fn next(&mut self) -> Option<Result<Value>> {
        loop {
            let notified = self.entry.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            {
                let mut st = self.entry.state.lock().unwrap();
                if let Some((ev, bytes)) = st.queue.pop_front() {
                    st.queued_bytes = st.queued_bytes.saturating_sub(bytes);
                    if let Some(seq) = ev.get("commitSeq").and_then(Value::as_u64)
                        && seq > st.last_delivered_seq
                    {
                        st.last_delivered_seq = seq;
                    }
                    return Some(Ok(ev));
                }
                if let Some(err) = st.terminal_error.take() {
                    return Some(Err(err));
                }
                if st.closed {
                    return None;
                }
            }

            notified.await;
        }
    }

    /// Convert this `WatchStream` into a standard `futures_util::Stream<Item = Result<Value>>`.
    pub fn into_stream(mut self) -> Pin<Box<dyn Stream<Item = Result<Value>> + Send>> {
        Box::pin(async_stream::stream! {
            while let Some(item) = self.next().await {
                yield item;
            }
        })
    }
}

impl Drop for WatchStream {
    fn drop(&mut self) {
        if let Some(hub) = self.hub.upgrade() {
            hub.lock().unwrap().observers.remove(&self.id);
        }
    }
}
