//! Bounded per-subscriber WatchStream with initial `snapshot`, canonical 19-type event
//! filtering, opt-in lossless per-conversation causal-barrier `delta` coalescing, lock-free
//! `AtomicU32` type-mask fast-path, and explicit `503 slow-observer(lastCommitSeq)` overflow
//! termination.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use futures_util::Stream;
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::definitions::ProfileDefinition;
use crate::errors::{Error, Result};
use crate::observation::indexed::{
    build_tool_schedule_view, extract_call_id, inspect_call_arguments_meta,
};
use crate::records::conversation::{conversation_key, parse_turn_key};
use crate::records::task_board::parse_task_board_key;
use crate::runtime::context::selection::effective_binding_values;
use crate::runtime::host::WatchEventSink;

/// Canonical 19 `WatchStream` event type discriminants (`session-service@1.2.0`).
pub const WATCH_EVENT_TYPES: [&str; 19] = [
    "snapshot",
    "activity",
    "delta",
    "turn_started",
    "turn_completed",
    "turn_failed",
    "turn_cancelled",
    "conversation_state",
    "conversation_binding",
    "tool",
    "usage",
    "attempt_retry",
    "tool_progress",
    "interaction",
    "task_board",
    "compaction_started",
    "compaction_settled",
    "tools_changed",
    "skills_changed",
];

pub const DEFAULT_WATCH_QUEUE_ITEMS: usize = 128;
pub const MIN_WATCH_QUEUE_ITEMS: usize = 1;
pub const MAX_CONFIGURED_WATCH_QUEUE_ITEMS: usize = 16_384;

pub const DEFAULT_WATCH_QUEUE_BYTES: usize = 1_048_576;
pub const MIN_WATCH_QUEUE_BYTES: usize = 1_024;
pub const MAX_CONFIGURED_WATCH_QUEUE_BYTES: usize = 67_108_864;

pub const MAX_WATCH_QUEUE_ITEMS: usize = DEFAULT_WATCH_QUEUE_ITEMS;
pub const MAX_WATCH_QUEUE_BYTES: usize = DEFAULT_WATCH_QUEUE_BYTES;

const ALL_WATCH_TYPES_MASK: u32 = (1u32 << WATCH_EVENT_TYPES.len()) - 1;
const SNAPSHOT_TYPE_BIT: u32 = 1u32 << 0;
const DELTA_TYPE_BIT: u32 = 1u32 << 2;

const MAX_WATCH_INLINE_RAW_ARGUMENTS_BYTES: usize = 4096;
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
const USAGE_KEYS: [&str; 5] = ["input", "output", "cacheRead", "cacheWrite", "reasoning"];

fn watch_event_type_index(event_type: &str) -> Option<usize> {
    match event_type {
        "snapshot" => Some(0),
        "activity" => Some(1),
        "delta" => Some(2),
        "turn_started" => Some(3),
        "turn_completed" => Some(4),
        "turn_failed" => Some(5),
        "turn_cancelled" => Some(6),
        "conversation_state" => Some(7),
        "conversation_binding" => Some(8),
        "tool" => Some(9),
        "usage" => Some(10),
        "attempt_retry" => Some(11),
        "tool_progress" => Some(12),
        "interaction" => Some(13),
        "task_board" => Some(14),
        "compaction_started" => Some(15),
        "compaction_settled" => Some(16),
        "tools_changed" => Some(17),
        "skills_changed" => Some(18),
        _ => None,
    }
}

/// Process-level default transport and backpressure settings for [`WatchStream`] subscriptions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatchServerOptions {
    pub max_queue_items: usize,
    pub max_queue_bytes: usize,
    pub coalesce_deltas: bool,
}

impl Default for WatchServerOptions {
    fn default() -> Self {
        Self {
            max_queue_items: DEFAULT_WATCH_QUEUE_ITEMS,
            max_queue_bytes: DEFAULT_WATCH_QUEUE_BYTES,
            coalesce_deltas: false,
        }
    }
}

impl WatchServerOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_queue_items(mut self, max_queue_items: usize) -> Self {
        self.max_queue_items = max_queue_items;
        self
    }

    pub fn with_max_queue_bytes(mut self, max_queue_bytes: usize) -> Self {
        self.max_queue_bytes = max_queue_bytes;
        self
    }

    pub fn with_coalesce_deltas(mut self, coalesce_deltas: bool) -> Self {
        self.coalesce_deltas = coalesce_deltas;
        self
    }
}

/// Per-subscription filter, coalescing, and bounded-queue overrides for
/// [`crate::Session::watch_with`] and [`crate::ConversationHandle::watch_with`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WatchOptions {
    pub conversation_id: Option<String>,
    pub include_types: Option<Vec<String>>,
    pub exclude_types: Option<Vec<String>>,
    pub max_queue_items: Option<usize>,
    pub max_queue_bytes: Option<usize>,
    pub coalesce_deltas: Option<bool>,
}

impl WatchOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_conversation_id(mut self, conversation_id: impl Into<String>) -> Self {
        self.conversation_id = Some(conversation_id.into());
        self
    }

    pub fn with_include_types<I, S>(mut self, types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.include_types = Some(types.into_iter().map(Into::into).collect());
        self
    }

    pub fn with_exclude_types<I, S>(mut self, types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.exclude_types = Some(types.into_iter().map(Into::into).collect());
        self
    }

    pub fn with_max_queue_items(mut self, max_queue_items: usize) -> Self {
        self.max_queue_items = Some(max_queue_items);
        self
    }

    pub fn with_max_queue_bytes(mut self, max_queue_bytes: usize) -> Self {
        self.max_queue_bytes = Some(max_queue_bytes);
        self
    }

    pub fn with_coalesce_deltas(mut self, coalesce_deltas: bool) -> Self {
        self.coalesce_deltas = Some(coalesce_deltas);
        self
    }
}

pub(crate) fn validate_watch_server_options(
    options: &WatchServerOptions,
) -> Result<WatchServerOptions> {
    if !(MIN_WATCH_QUEUE_ITEMS..=MAX_CONFIGURED_WATCH_QUEUE_ITEMS)
        .contains(&options.max_queue_items)
    {
        return Err(Error::new("invalid-server-config", 400).with_details(json!({
            "field": "watch.maxQueueItems",
            "min": MIN_WATCH_QUEUE_ITEMS,
            "max": MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
        })));
    }
    if !(MIN_WATCH_QUEUE_BYTES..=MAX_CONFIGURED_WATCH_QUEUE_BYTES)
        .contains(&options.max_queue_bytes)
    {
        return Err(Error::new("invalid-server-config", 400).with_details(json!({
            "field": "watch.maxQueueBytes",
            "min": MIN_WATCH_QUEUE_BYTES,
            "max": MAX_CONFIGURED_WATCH_QUEUE_BYTES,
        })));
    }
    Ok(options.clone())
}

pub(crate) struct ResolvedWatchOptions {
    pub conversation_id: Option<String>,
    pub type_mask: u32,
    pub max_queue_items: usize,
    pub max_queue_bytes: usize,
    pub coalesce_deltas: bool,
}

impl ResolvedWatchOptions {
    pub(crate) fn allows_snapshot(&self) -> bool {
        (self.type_mask & SNAPSHOT_TYPE_BIT) != 0
    }
}

pub(crate) fn resolve_watch_options(
    options: &WatchOptions,
    defaults: &WatchServerOptions,
) -> Result<ResolvedWatchOptions> {
    let max_queue_items = match options.max_queue_items {
        Some(v) => {
            if !(MIN_WATCH_QUEUE_ITEMS..=MAX_CONFIGURED_WATCH_QUEUE_ITEMS).contains(&v) {
                return Err(Error::new("invalid-input", 400).with_details(json!({
                    "field": "maxQueueItems",
                    "min": MIN_WATCH_QUEUE_ITEMS,
                    "max": MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
                })));
            }
            v
        }
        None => defaults.max_queue_items,
    };

    let max_queue_bytes = match options.max_queue_bytes {
        Some(v) => {
            if !(MIN_WATCH_QUEUE_BYTES..=MAX_CONFIGURED_WATCH_QUEUE_BYTES).contains(&v) {
                return Err(Error::new("invalid-input", 400).with_details(json!({
                    "field": "maxQueueBytes",
                    "min": MIN_WATCH_QUEUE_BYTES,
                    "max": MAX_CONFIGURED_WATCH_QUEUE_BYTES,
                })));
            }
            v
        }
        None => defaults.max_queue_bytes,
    };

    if options.include_types.is_some() && options.exclude_types.is_some() {
        return Err(Error::new("invalid-input", 400).with_details(json!({
            "field": "includeTypes",
            "reason": "mutually-exclusive-with-excludeTypes",
        })));
    }

    let type_mask = if let Some(ref inc) = options.include_types {
        if inc.is_empty() {
            return Err(Error::new("invalid-input", 400).with_details(json!({
                "field": "includeTypes",
                "reason": "empty",
            })));
        }
        let mut mask = 0u32;
        for raw in inc {
            let Some(idx) = watch_event_type_index(raw) else {
                return Err(Error::new("invalid-input", 400).with_details(json!({
                    "field": "includeTypes",
                    "eventType": raw,
                })));
            };
            mask |= 1u32 << idx;
        }
        mask
    } else if let Some(ref exc) = options.exclude_types {
        let mut excluded_mask = 0u32;
        for raw in exc {
            let Some(idx) = watch_event_type_index(raw) else {
                return Err(Error::new("invalid-input", 400).with_details(json!({
                    "field": "excludeTypes",
                    "eventType": raw,
                })));
            };
            excluded_mask |= 1u32 << idx;
        }
        let mask = ALL_WATCH_TYPES_MASK & !excluded_mask;
        if mask == 0 {
            return Err(Error::new("invalid-input", 400).with_details(json!({
                "field": "excludeTypes",
                "reason": "excludes-all-types",
            })));
        }
        mask
    } else {
        ALL_WATCH_TYPES_MASK
    };

    let coalesce_deltas = options.coalesce_deltas.unwrap_or(defaults.coalesce_deltas);

    Ok(ResolvedWatchOptions {
        conversation_id: options.conversation_id.clone(),
        type_mask,
        max_queue_items,
        max_queue_bytes,
        coalesce_deltas,
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum DeltaTurnId {
    Absent,
    Null,
    String(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct DeltaCoalesceKey {
    conversation_id: String,
    turn_id: DeltaTurnId,
    request_ref: String,
    attempt: u64,
    kind: &'static str,
    block_index: u64,
}

struct DeltaSlotMeta {
    key: DeltaCoalesceKey,
    sequence: u64,
}

struct QueuedWatchItem {
    event: Value,
    bytes: usize,
    delta_meta: Option<DeltaSlotMeta>,
}

fn decimal_digits(mut n: u64) -> usize {
    let mut digits = 1usize;
    while n >= 10 {
        n /= 10;
        digits += 1;
    }
    digits
}

fn extract_coalesceable_delta(event: &Value) -> Option<(DeltaCoalesceKey, &str, u64)> {
    if event.get("commitSeq").is_some() {
        return None;
    }
    let cid = event
        .get("conversationId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())?;
    let turn_id = match event.get("turnId") {
        None => DeltaTurnId::Absent,
        Some(Value::Null) => DeltaTurnId::Null,
        Some(Value::String(s)) => DeltaTurnId::String(s.clone()),
        Some(_) => return None,
    };
    let request_ref = event
        .get("requestRef")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())?;
    let attempt = event.get("attempt").and_then(Value::as_u64).filter(|&a| a >= 1)?;
    let kind = match event.get("kind").and_then(Value::as_str) {
        Some("text") => "text",
        Some("reasoning") => "reasoning",
        _ => return None,
    };
    let block_index = event.get("blockIndex").and_then(Value::as_u64)?;
    let text = event.get("text").and_then(Value::as_str)?;
    let sequence = event.get("sequence").and_then(Value::as_u64)?;

    Some((
        DeltaCoalesceKey {
            conversation_id: cid.to_owned(),
            turn_id,
            request_ref: request_ref.to_owned(),
            attempt,
            kind,
            block_index,
        },
        text,
        sequence,
    ))
}

struct ObserverMutable {
    queue: VecDeque<QueuedWatchItem>,
    head_seq: u64,
    pending_delta_by_conv: HashMap<String, u64>,
    queued_bytes: usize,
    last_delivered_seq: u64,
    terminal_error: Option<Error>,
    closed: bool,
}

impl ObserverMutable {
    fn latch_slow_observer(&mut self) {
        let last_seq = self.last_delivered_seq;
        self.queue.clear();
        self.pending_delta_by_conv.clear();
        self.queued_bytes = 0;
        self.terminal_error = Some(Error::new("slow-observer", 503).with_details(json!({
            "constraint": "observation",
            "lastCommitSeq": last_seq,
        })));
        self.closed = true;
    }
}

struct ObserverEntry {
    conversation_id: Option<String>,
    type_mask: u32,
    max_queue_items: usize,
    max_queue_bytes: usize,
    coalesce_deltas: bool,
    state: Mutex<ObserverMutable>,
    notify: Notify,
}

struct HubInner {
    closed: bool,
    observers: HashMap<u64, Arc<ObserverEntry>>,
    type_refcounts: [u32; WATCH_EVENT_TYPES.len()],
}

struct HubShared {
    inner: Mutex<HubInner>,
    active_type_mask: AtomicU32,
}

impl HubShared {
    fn publish_mask(&self, refcounts: &[u32; WATCH_EVENT_TYPES.len()]) {
        let mut mask = 0u32;
        for (i, &cnt) in refcounts.iter().enumerate() {
            if cnt > 0 {
                mask |= 1u32 << i;
            }
        }
        self.active_type_mask.store(mask, Ordering::Release);
    }

    fn add_observer_mask_locked(&self, g: &mut HubInner, type_mask: u32) {
        for (i, slot) in g.type_refcounts.iter_mut().enumerate() {
            if (type_mask & (1u32 << i)) != 0 {
                *slot += 1;
            }
        }
        self.publish_mask(&g.type_refcounts);
    }

    fn dec_observer_refcounts_locked(g: &mut HubInner, type_mask: u32) {
        for (i, slot) in g.type_refcounts.iter_mut().enumerate() {
            if (type_mask & (1u32 << i)) != 0 {
                *slot = slot.saturating_sub(1);
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct WatchHub {
    next_id: Arc<AtomicU64>,
    defaults: WatchServerOptions,
    shared: Arc<HubShared>,
}

impl WatchHub {
    #[allow(dead_code)]
    pub(crate) fn new(_legacy_hint: usize) -> Self {
        Self::with_defaults(WatchServerOptions::default())
    }

    pub(crate) fn with_defaults(defaults: WatchServerOptions) -> Self {
        Self {
            next_id: Arc::new(AtomicU64::new(1)),
            defaults,
            shared: Arc::new(HubShared {
                inner: Mutex::new(HubInner {
                    closed: false,
                    observers: HashMap::new(),
                    type_refcounts: [0u32; WATCH_EVENT_TYPES.len()],
                }),
                active_type_mask: AtomicU32::new(0),
            }),
        }
    }

    pub(crate) fn resolve_options(&self, options: &WatchOptions) -> Result<ResolvedWatchOptions> {
        resolve_watch_options(options, &self.defaults)
    }

    pub(crate) fn has_subscribers(&self) -> bool {
        self.shared.active_type_mask.load(Ordering::Acquire) != 0
    }

    pub(crate) fn has_subscribers_for(&self, event_type: &str) -> bool {
        let Some(idx) = watch_event_type_index(event_type) else {
            return false;
        };
        (self.shared.active_type_mask.load(Ordering::Acquire) & (1u32 << idx)) != 0
    }

    pub(crate) fn subscribe(
        &self,
        resolved: ResolvedWatchOptions,
        initial_snapshot: Option<Value>,
    ) -> WatchStream {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let snap_pair = initial_snapshot.map(|snap| {
            let bytes = snap.to_string().len();
            (snap, bytes)
        });
        let mut g = self.shared.inner.lock().unwrap();
        let is_closed = g.closed;
        let mut queue = VecDeque::new();
        let mut queued_bytes = 0usize;
        if !is_closed
            && let Some((snap, snap_bytes)) = snap_pair
        {
            // Frame-0 `snapshot` is enqueued unconditionally even if its size exceeds `max_queue_bytes`.
            queue.push_back(QueuedWatchItem {
                event: snap,
                bytes: snap_bytes,
                delta_meta: None,
            });
            queued_bytes = snap_bytes;
        }
        let type_mask = resolved.type_mask;
        let entry = Arc::new(ObserverEntry {
            conversation_id: resolved.conversation_id,
            type_mask,
            max_queue_items: resolved.max_queue_items,
            max_queue_bytes: resolved.max_queue_bytes,
            coalesce_deltas: resolved.coalesce_deltas,
            state: Mutex::new(ObserverMutable {
                queue,
                head_seq: 0,
                pending_delta_by_conv: HashMap::new(),
                queued_bytes,
                last_delivered_seq: 0,
                terminal_error: None,
                closed: is_closed,
            }),
            notify: Notify::new(),
        });
        if !is_closed {
            g.observers.insert(id, Arc::clone(&entry));
            self.shared.add_observer_mask_locked(&mut g, type_mask);
        }
        drop(g);
        WatchStream {
            id,
            hub: Arc::downgrade(&self.shared),
            entry,
        }
    }

    pub(crate) fn emit(&self, event: Value) {
        let Some(type_idx) = event
            .get("type")
            .and_then(Value::as_str)
            .and_then(watch_event_type_index)
        else {
            return;
        };
        let type_bit = 1u32 << type_idx;
        if (self.shared.active_type_mask.load(Ordering::Acquire) & type_bit) == 0 {
            return;
        }

        let ev_cid = event.get("conversationId").and_then(Value::as_str);
        let incoming_delta = if type_bit == DELTA_TYPE_BIT {
            extract_coalesceable_delta(&event)
        } else {
            None
        };
        let mut overflowed_ids: Vec<u64> = Vec::new();
        let mut to_wake: Vec<Arc<ObserverEntry>> = Vec::new();
        let mut ev_bytes_cached: Option<usize> = None;
        let mut delta_text_json_delta_cached: Option<usize> = None;

        {
            let mut g = self.shared.inner.lock().unwrap();
            if g.closed || g.observers.is_empty() {
                return;
            }
            for (&id, obs) in &g.observers {
                if (obs.type_mask & type_bit) == 0 {
                    continue;
                }
                if let Some(ref filter_cid) = obs.conversation_id
                    && ev_cid != Some(filter_cid.as_str())
                {
                    continue;
                }

                let mut st = obs.state.lock().unwrap();
                if st.closed {
                    continue;
                }

                // Opt-in lossless per-conversation-stream causal-barrier `delta` coalescing:
                // check eligibility BEFORE `queue.len() >= max_queue_items` (adds 0 slots),
                // and check `queued_bytes + added_bytes <= max_queue_bytes` BEFORE mutating!
                if obs.coalesce_deltas
                    && let Some((ref key, new_text, new_seq)) = incoming_delta
                    && let Some(slot_seq) = st.pending_delta_by_conv.get(&key.conversation_id).copied()
                {
                    let offset = slot_seq.wrapping_sub(st.head_seq) as usize;
                    let matches = st
                        .queue
                        .get(offset)
                        .and_then(|item| item.delta_meta.as_ref())
                        .is_some_and(|meta| meta.key == *key);
                    if matches {
                        let prev_seq = st.queue[offset]
                            .delta_meta
                            .as_ref()
                            .expect("checked above")
                            .sequence;
                        let target_seq = prev_seq.max(new_seq);
                        let text_delta = *delta_text_json_delta_cached.get_or_insert_with(|| {
                            serde_json::to_string(new_text)
                                .expect("JSON string serialization cannot fail")
                                .len()
                                .saturating_sub(2)
                        });
                        let seq_delta =
                            decimal_digits(target_seq).saturating_sub(decimal_digits(prev_seq));
                        let added_bytes = text_delta.saturating_add(seq_delta);
                        if st.queued_bytes.saturating_add(added_bytes) > obs.max_queue_bytes {
                            st.latch_slow_observer();
                            overflowed_ids.push(id);
                            to_wake.push(Arc::clone(obs));
                        } else {
                            let item = &mut st.queue[offset];
                            if let Some(Value::String(existing)) = item.event.get_mut("text") {
                                existing.push_str(new_text);
                            }
                            if target_seq != prev_seq {
                                item.event["sequence"] = json!(target_seq);
                                if let Some(ref mut meta) = item.delta_meta {
                                    meta.sequence = target_seq;
                                }
                            }
                            item.bytes = item.bytes.saturating_add(added_bytes);
                            st.queued_bytes = st.queued_bytes.saturating_add(added_bytes);
                            to_wake.push(Arc::clone(obs));
                        }
                        continue;
                    }
                }

                let ev_bytes = *ev_bytes_cached.get_or_insert_with(|| event.to_string().len());
                if st.queue.len() >= obs.max_queue_items
                    || st.queued_bytes.saturating_add(ev_bytes) > obs.max_queue_bytes
                {
                    st.latch_slow_observer();
                    overflowed_ids.push(id);
                    to_wake.push(Arc::clone(obs));
                } else {
                    let slot_seq = st.head_seq.wrapping_add(st.queue.len() as u64);
                    let delta_meta = if obs.coalesce_deltas {
                        if let Some((ref key, _, seq)) = incoming_delta {
                            st.pending_delta_by_conv
                                .insert(key.conversation_id.clone(), slot_seq);
                            Some(DeltaSlotMeta {
                                key: key.clone(),
                                sequence: seq,
                            })
                        } else {
                            match ev_cid.filter(|s| !s.is_empty()) {
                                Some(cid) => {
                                    st.pending_delta_by_conv.remove(cid);
                                }
                                None => {
                                    st.pending_delta_by_conv.clear();
                                }
                            }
                            None
                        }
                    } else {
                        None
                    };
                    st.queue.push_back(QueuedWatchItem {
                        event: event.clone(),
                        bytes: ev_bytes,
                        delta_meta,
                    });
                    st.queued_bytes = st.queued_bytes.saturating_add(ev_bytes);
                    to_wake.push(Arc::clone(obs));
                }
            }
            if !overflowed_ids.is_empty() {
                for id in overflowed_ids {
                    if let Some(removed) = g.observers.remove(&id) {
                        HubShared::dec_observer_refcounts_locked(&mut g, removed.type_mask);
                    }
                }
                self.shared.publish_mask(&g.type_refcounts);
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
            let mut g = self.shared.inner.lock().unwrap();
            g.closed = true;
            let entries = g.observers.drain().map(|(_, v)| v).collect();
            g.type_refcounts = [0u32; WATCH_EVENT_TYPES.len()];
            self.shared.active_type_mask.store(0, Ordering::Release);
            entries
        };
        for obs in drained {
            {
                let mut st = obs.state.lock().unwrap();
                st.queue.clear();
                st.pending_delta_by_conv.clear();
                st.queued_bytes = 0;
                st.terminal_error = None;
                st.closed = true;
            }
            obs.notify.notify_waiters();
        }
    }
}

fn extract_valid_usage(val: &Value) -> Option<Value> {
    let uobj = val.get("usage")?.as_object()?;
    let mut out = serde_json::Map::new();
    for key in USAGE_KEYS {
        let Some(raw) = uobj.get(key) else {
            continue;
        };
        // Accept strict non-negative safe integers only (accepts 0; rejects null, bool, negatives, floats).
        if let Some(n) = raw.as_u64()
            && n <= MAX_SAFE_INTEGER
        {
            out.insert(key.to_owned(), json!(n));
        }
    }
    if out.is_empty() {
        None
    } else {
        Some(Value::Object(out))
    }
}

fn extract_valid_final_fields(val: &Value) -> Option<Vec<Value>> {
    let arr = val.get("finalFields")?.as_array()?;
    let mut out: Vec<Value> = Vec::new();
    for item in arr {
        if let Some(s) = item.as_str()
            && USAGE_KEYS.contains(&s)
            && !out.iter().any(|x| x.as_str() == Some(s))
        {
            out.push(json!(s));
        }
    }
    if out.is_empty() { None } else { Some(out) }
}

pub(crate) fn derive_commit_watch_events(
    prev_records: &BTreeMap<String, Value>,
    prev_attempt_statuses: &HashMap<String, String>,
    profiles: Option<&BTreeMap<String, ProfileDefinition>>,
    fallback_reasons: &HashMap<String, &'static str>,
    changes: &[Value],
    commit_seq: u64,
) -> Vec<Value> {
    let mut early_events: Vec<Value> = Vec::new();
    let mut terminal_turn_events: Vec<Value> = Vec::new();
    let mut conv_state_events: Vec<Value> = Vec::new();
    let mut seen_attempt_statuses: HashMap<String, String> = prev_attempt_statuses.clone();

    for ch in changes {
        let Some(id) = ch.get("id").and_then(Value::as_str) else {
            continue;
        };
        let Some(val) = ch.get("value").filter(|v| v.is_object()) else {
            continue;
        };

        if parse_turn_key(id).is_some() {
            let prev_status = prev_records.get(id).and_then(|v| v["status"].as_str());
            let new_status = val["status"].as_str();
            if prev_status != new_status {
                match new_status {
                    Some("running") => {
                        early_events.push(json!({
                            "type": "turn_started",
                            "conversationId": val["conversationId"],
                            "turnId": val["turnId"],
                            "requestId": val["requestId"],
                            "commitSeq": commit_seq,
                        }));
                    }
                    Some("completed") => {
                        let mut ev = json!({
                            "type": "turn_completed",
                            "conversationId": val["conversationId"],
                            "turnId": val["turnId"],
                            "requestId": val["requestId"],
                            "output": val["output"],
                            "commitSeq": commit_seq,
                        });
                        if let Some(ok) = val.get("outputKind").filter(|v| !v.is_null()) {
                            ev["outputKind"] = ok.clone();
                        }
                        if let Some(rref) = val.get("responseRef").filter(|v| !v.is_null()) {
                            ev["responseRef"] = rref.clone();
                        }
                        terminal_turn_events.push(ev);
                    }
                    Some("failed") => {
                        let code = val["code"]
                            .as_str()
                            .or_else(|| val["error"]["code"].as_str())
                            .unwrap_or("internal-error");
                        let mut ev = json!({
                            "type": "turn_failed",
                            "conversationId": val["conversationId"],
                            "turnId": val["turnId"],
                            "requestId": val["requestId"],
                            "code": code,
                            "commitSeq": commit_seq,
                        });
                        if let Some(err) = val.get("error").filter(|v| !v.is_null()) {
                            ev["error"] = err.clone();
                            if let Some(details) = err.get("details").filter(|v| v.is_object()) {
                                ev["details"] = details.clone();
                            }
                        }
                        terminal_turn_events.push(ev);
                    }
                    Some("cancelled") => {
                        terminal_turn_events.push(json!({
                            "type": "turn_cancelled",
                            "conversationId": val["conversationId"],
                            "turnId": val["turnId"],
                            "requestId": val["requestId"],
                            "commitSeq": commit_seq,
                        }));
                    }
                    _ => {}
                }
            }
        } else if let Some(cid) = val.get("conversationId").and_then(Value::as_str)
            && id == conversation_key(cid)
        {
            let prev = prev_records.get(id);
            let changed = match prev {
                None => true,
                Some(p) => {
                    p.get("lifecycle") != val.get("lifecycle")
                        || p.get("pauseReason") != val.get("pauseReason")
                        || p.get("pauseNote") != val.get("pauseNote")
                }
            };
            if changed {
                let lc = val["lifecycle"].as_str().unwrap_or("idle");
                let phase = match lc {
                    "idle" => "Idle",
                    "paused" => "Paused",
                    "closed" => "Closed",
                    _ => "BoundaryCommit",
                };
                let mut ev = json!({
                    "type": "conversation_state",
                    "conversationId": cid,
                    "lifecycle": lc,
                    "phase": phase,
                    "commitSeq": commit_seq,
                });
                if let Some(pr) = val.get("pauseReason").filter(|v| !v.is_null()) {
                    ev["pauseReason"] = pr.clone();
                }
                if let Some(pn) = val.get("pauseNote").filter(|v| !v.is_null()) {
                    ev["pauseNote"] = pn.clone();
                }
                conv_state_events.push(ev);
            }
            if let Some(p) = prev {
                let prof = profiles.and_then(|pm| {
                    val["profileKey"]
                        .as_str()
                        .and_then(|pk| pm.get(pk))
                });
                let (prev_model, prev_effort, prev_max_out) = effective_binding_values(p, prof);
                let (next_model, next_effort, next_max_out) = effective_binding_values(val, prof);
                let mut changed_fields: Vec<&'static str> = Vec::new();
                if prev_effort != next_effort {
                    changed_fields.push("effort");
                }
                if prev_max_out != next_max_out {
                    changed_fields.push("maxOutputTokens");
                }
                if prev_model != next_model {
                    changed_fields.push("model");
                }
                if !changed_fields.is_empty() {
                    let mut bev = json!({
                        "type": "conversation_binding",
                        "commitSeq": commit_seq,
                        "conversationId": cid,
                        "model": next_model,
                        "changedFields": changed_fields,
                    });
                    if let Some(ref eff) = next_effort {
                        bev["effort"] = json!(eff);
                    }
                    if let Some(mo) = next_max_out {
                        bev["maxOutputTokens"] = json!(mo);
                    }
                    if let Some(&reason) = fallback_reasons.get(cid) {
                        bev["fallbackReason"] = json!(reason);
                    }
                    conv_state_events.push(bev);
                }
            }
        } else if id.starts_with("call:") {
            let mut ev = json!({
                "type": "tool",
                "conversationId": val["conversationId"],
                "turnId": val["turnId"],
                "requestId": val["requestId"],
                "callRef": val["callRef"],
                "name": val["name"],
                "status": val["status"],
                "dispatchStarted": val["dispatchStarted"].as_bool().unwrap_or(false),
                "commitSeq": commit_seq,
            });
            if let Some(call_id) = extract_call_id(val) {
                ev["callId"] = json!(call_id);
            }
            if let Some(iid) = val.get("interactionId").filter(|v| !v.is_null()) {
                ev["interactionId"] = iid.clone();
            }
            if let Some(err) = val.get("error").filter(|v| !v.is_null()) {
                if let Some(code) = err
                    .get("code")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    ev["errorCode"] = json!(code);
                }
                ev["error"] = err.clone();
            }
            if let Some(eu) = val.get("effectUncertain").filter(|v| !v.is_null()) {
                ev["effectUncertain"] = eu.clone();
            }
            let arg_meta = inspect_call_arguments_meta(val);
            if let Some(bytes) = arg_meta.arguments_bytes {
                ev["argumentsBytes"] = json!(bytes);
            }
            if !arg_meta.arguments_oversized
                && let Some(raw) = arg_meta.inline_raw
                && raw.len() <= MAX_WATCH_INLINE_RAW_ARGUMENTS_BYTES
            {
                ev["rawArguments"] = json!(raw);
            }
            if arg_meta.arguments_oversized {
                ev["argumentsOversized"] = json!(true);
            }
            if let Some(sched) = build_tool_schedule_view(val) {
                ev["schedule"] = sched;
            }
            early_events.push(ev);
        } else if id.starts_with("attempt:") {
            if let Some(status) = val.get("status").and_then(Value::as_str) {
                let prev_status = seen_attempt_statuses
                    .get(id)
                    .map(String::as_str)
                    .or_else(|| prev_records.get(id).and_then(|v| v["status"].as_str()));
                let transitioned = prev_status != Some(status);
                seen_attempt_statuses.insert(id.to_owned(), status.to_owned());
                if transitioned
                    && matches!(status, "succeeded" | "failed" | "cancelled")
                    && let Some(valid_usage) = extract_valid_usage(val)
                    && let Some(cid) = val
                        .get("conversationId")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                {
                    let suffix = id.strip_prefix("attempt:").unwrap_or_default();
                    let (parsed_req, parsed_num) = match suffix.rsplit_once(':') {
                        Some((h, t)) => (h, t.parse::<u64>().ok()),
                        None => (suffix, None),
                    };
                    let request_ref = val
                        .get("requestRef")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(parsed_req);
                    let attempt_num = val
                        .get("number")
                        .and_then(Value::as_u64)
                        .or(parsed_num)
                        .unwrap_or(1);
                    let purpose = val
                        .get("purpose")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .unwrap_or("turn");
                    let model = val.get("model").and_then(Value::as_str).unwrap_or("");
                    let mut ev = json!({
                        "type": "usage",
                        "commitSeq": commit_seq,
                        "conversationId": cid,
                        "requestRef": request_ref,
                        "attempt": attempt_num,
                        "purpose": purpose,
                        "model": model,
                        "status": status,
                        "usage": valid_usage,
                    });
                    if let Some(tid) = val
                        .get("turnId")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        ev["turnId"] = json!(tid);
                    }
                    if let Some(ff) = extract_valid_final_fields(val) {
                        ev["finalFields"] = Value::Array(ff);
                    }
                    early_events.push(ev);
                }
            }
        } else if id.starts_with("interaction:") {
            let mut ev = json!({
                "type": "interaction",
                "conversationId": val["conversationId"],
                "turnId": val["turnId"],
                "callRef": val["callRef"],
                "interactionId": val["interactionId"],
                "kind": val["kind"],
                "status": val["status"],
                "commitSeq": commit_seq,
            });
            if let Some(exp) = val.get("expiresAt").filter(|v| !v.is_null()) {
                ev["expiresAt"] = exp.clone();
            }
            early_events.push(ev);
        } else if let Some(cid) = parse_task_board_key(id) {
            early_events.push(json!({
                "type": "task_board",
                "conversationId": cid,
                "commitSeq": commit_seq,
                "rev": val["rev"],
                "activeHeadline": val["activeHeadline"],
                "summary": val["summary"],
                "items": val["items"],
            }));
        }
    }

    early_events.extend(terminal_turn_events);
    early_events.extend(conv_state_events);
    early_events
}

impl WatchEventSink for WatchHub {
    fn has_subscribers(&self) -> bool {
        WatchHub::has_subscribers(self)
    }

    fn has_subscribers_for(&self, event_type: &str) -> bool {
        WatchHub::has_subscribers_for(self, event_type)
    }

    fn derive_commit_events(
        &self,
        prev_records: &BTreeMap<String, Value>,
        prev_attempt_statuses: &HashMap<String, String>,
        profiles: Option<&BTreeMap<String, ProfileDefinition>>,
        fallback_reasons: &HashMap<String, &'static str>,
        changes: &[Value],
        commit_seq: u64,
    ) -> Vec<Value> {
        derive_commit_watch_events(
            prev_records,
            prev_attempt_statuses,
            profiles,
            fallback_reasons,
            changes,
            commit_seq,
        )
    }

    fn emit(&self, event: Value) {
        WatchHub::emit(self, event);
    }

    fn emit_many(&self, events: Vec<Value>) {
        WatchHub::emit_many(self, events);
    }
}

pub struct WatchStream {
    id: u64,
    hub: Weak<HubShared>,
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
                if let Some(item) = st.queue.pop_front() {
                    let popped_seq = st.head_seq;
                    st.head_seq = st.head_seq.wrapping_add(1);
                    if let Some(ref meta) = item.delta_meta
                        && st
                            .pending_delta_by_conv
                            .get(&meta.key.conversation_id)
                            .copied()
                            == Some(popped_seq)
                    {
                        st.pending_delta_by_conv.remove(&meta.key.conversation_id);
                    }
                    st.queued_bytes = st.queued_bytes.saturating_sub(item.bytes);
                    if let Some(seq) = item.event.get("commitSeq").and_then(Value::as_u64)
                        && seq > st.last_delivered_seq
                    {
                        st.last_delivered_seq = seq;
                    }
                    return Some(Ok(item.event));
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
        if let Some(shared) = self.hub.upgrade() {
            let mut g = shared.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(removed) = g.observers.remove(&self.id) {
                HubShared::dec_observer_refcounts_locked(&mut g, removed.type_mask);
                shared.publish_mask(&g.type_refcounts);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta_ev(
        cid: &str,
        turn_id: Option<Value>,
        req_ref: &str,
        attempt: u64,
        kind: &str,
        block_index: u64,
        text: &str,
        seq: u64,
    ) -> Value {
        let mut obj = json!({
            "type": "delta",
            "conversationId": cid,
            "requestRef": req_ref,
            "attempt": attempt,
            "kind": kind,
            "blockIndex": block_index,
            "text": text,
            "sequence": seq,
        });
        if let Some(tid) = turn_id {
            obj["turnId"] = tid;
        }
        obj
    }

    #[test]
    fn canonical_19_event_types_bijection_and_decimal_digits() {
        assert_eq!(WATCH_EVENT_TYPES.len(), 19);
        assert_eq!(ALL_WATCH_TYPES_MASK, (1u32 << 19) - 1);
        for (idx, &name) in WATCH_EVENT_TYPES.iter().enumerate() {
            assert_eq!(watch_event_type_index(name), Some(idx), "index mismatch for {name}");
        }
        assert_eq!(watch_event_type_index("unknown"), None);
        assert_eq!(watch_event_type_index(""), None);
        assert_eq!(watch_event_type_index("DELTA"), None);

        assert_eq!(decimal_digits(0), 1);
        assert_eq!(decimal_digits(9), 1);
        assert_eq!(decimal_digits(10), 2);
        assert_eq!(decimal_digits(99), 2);
        assert_eq!(decimal_digits(100), 3);
        assert_eq!(decimal_digits(999), 3);
        assert_eq!(decimal_digits(1000), 4);
        assert_eq!(decimal_digits(u64::MAX), 20);
    }

    #[tokio::test]
    async fn active_type_mask_refcounts_stay_exact_across_subscribe_overflow_drop_and_close() {
        let hub = WatchHub::with_defaults(WatchServerOptions::default());
        assert!(!hub.has_subscribers());
        assert!(!hub.has_subscribers_for("delta"));

        // Sub A excludes delta
        let res_a = hub
            .resolve_options(&WatchOptions::new().with_exclude_types(["delta"]))
            .unwrap();
        let sub_a = hub.subscribe(res_a, Some(json!({"type": "snapshot", "commitSeq": 1})));
        assert!(hub.has_subscribers());
        assert!(!hub.has_subscribers_for("delta"));
        assert!(hub.has_subscribers_for("turn_completed"));
        assert!(hub.has_subscribers_for("activity"));

        // Sub B includes only delta with max_queue_items = 1
        let res_b = hub
            .resolve_options(
                &WatchOptions::new()
                    .with_include_types(["delta"])
                    .with_max_queue_items(1)
                    .with_coalesce_deltas(false),
            )
            .unwrap();
        let mut sub_b = hub.subscribe(res_b, None);
        assert!(hub.has_subscribers_for("delta"));

        // Sub C also includes delta with plenty of room
        let res_c = hub
            .resolve_options(&WatchOptions::new().with_include_types(["delta"]))
            .unwrap();
        let sub_c = hub.subscribe(res_c, None);
        assert!(hub.has_subscribers_for("delta"));

        // Trigger overflow on Sub B (2 uncoalesced deltas with max_queue_items = 1)
        hub.emit(delta_ev("c1", Some(json!("t1")), "r1", 1, "text", 0, "a", 1));
        hub.emit(delta_ev("c1", Some(json!("t1")), "r1", 1, "text", 0, "b", 2));
        // Sub B overflowed and was removed; Sub C still wants delta
        assert!(hub.has_subscribers_for("delta"));
        let err = sub_b.next().await.unwrap().unwrap_err();
        assert_eq!(err.code, "slow-observer");
        assert_eq!(err.status, 503);
        assert_eq!(err.details.unwrap()["lastCommitSeq"], json!(0));
        assert!(sub_b.next().await.is_none());

        // Dropping already-overflowed Sub B MUST NOT double-decrement Sub C's refcount!
        drop(sub_b);
        assert!(hub.has_subscribers_for("delta"));

        // Dropping Sub C clears the delta bit while Sub A stays subscribed to non-delta types
        drop(sub_c);
        assert!(!hub.has_subscribers_for("delta"));
        assert!(hub.has_subscribers_for("turn_completed"));

        // Closing hub zeroes mask & closes Sub A cleanly
        hub.close();
        assert!(!hub.has_subscribers());
        assert!(!hub.has_subscribers_for("turn_completed"));
        drop(sub_a);
    }

    #[tokio::test]
    async fn coalesced_delta_byte_accounting_matches_serialized_json_to_exact_byte() {
        let hub = WatchHub::with_defaults(WatchServerOptions::default());
        let res = hub
            .resolve_options(
                &WatchOptions::new()
                    .with_include_types(["delta"])
                    .with_max_queue_items(1)
                    .with_max_queue_bytes(1_048_576)
                    .with_coalesce_deltas(true),
            )
            .unwrap();
        let mut sub = hub.subscribe(res, None);

        let chunks = [
            "hello",
            "\"quoted\"",
            "\\backslash\\",
            "\n\r\t\u{0000}\u{001f}",
            "中文测试🎉🚀",
            "",
            "tail",
        ];
        let mut expected_text = String::new();
        for seq in 1u64..=125 {
            let ch = chunks[(seq as usize) % chunks.len()];
            expected_text.push_str(ch);
            hub.emit(delta_ev("c1", Some(json!("t1")), "r1", 1, "text", 0, ch, seq));
            // Verify internal byte counter matches exact serialized JSON length after every single chunk!
            let st = sub.entry.state.lock().unwrap();
            assert_eq!(st.queue.len(), 1);
            let actual_len = st.queue[0].event.to_string().len();
            assert_eq!(st.queue[0].bytes, actual_len, "item bytes mismatch at seq={seq}");
            assert_eq!(st.queued_bytes, actual_len, "queued_bytes mismatch at seq={seq}");
        }

        let delivered = sub.next().await.unwrap().unwrap();
        assert_eq!(delivered["text"], json!(expected_text));
        assert_eq!(delivered["sequence"], json!(125));
        {
            let st = sub.entry.state.lock().unwrap();
            assert_eq!(st.queued_bytes, 0);
            assert!(st.pending_delta_by_conv.is_empty());
        }
    }

    #[tokio::test]
    async fn causal_barriers_session_wide_events_pop_and_strict_turn_id_equality() {
        let hub = WatchHub::with_defaults(WatchServerOptions::default());
        let res = hub
            .resolve_options(
                &WatchOptions::new()
                    .with_exclude_types(["snapshot"])
                    .with_max_queue_items(64)
                    .with_coalesce_deltas(true),
            )
            .unwrap();
        let mut sub = hub.subscribe(res, None);

        // 1. Strict turnId equality: null vs "" vs "t1" vs absent MUST NOT coalesce across each other.
        hub.emit(delta_ev("c1", Some(Value::Null), "r1", 1, "text", 0, "n1", 1));
        hub.emit(delta_ev("c1", Some(Value::Null), "r1", 1, "text", 0, "n2", 2));
        hub.emit(delta_ev("c1", Some(json!("")), "r1", 1, "text", 0, "e1", 3));
        hub.emit(delta_ev("c1", Some(json!("t1")), "r1", 1, "text", 0, "s1", 4));
        hub.emit(delta_ev("c1", None, "r1", 1, "text", 0, "a1", 5));
        hub.emit(delta_ev("c1", None, "r1", 1, "text", 0, "a2", 6));

        let d1 = sub.next().await.unwrap().unwrap();
        assert_eq!(d1["turnId"], Value::Null);
        assert_eq!(d1["text"], json!("n1n2"));
        assert_eq!(d1["sequence"], json!(2));
        let d2 = sub.next().await.unwrap().unwrap();
        assert_eq!(d2["turnId"], json!(""));
        assert_eq!(d2["text"], json!("e1"));
        let d3 = sub.next().await.unwrap().unwrap();
        assert_eq!(d3["turnId"], json!("t1"));
        assert_eq!(d3["text"], json!("s1"));
        let d4 = sub.next().await.unwrap().unwrap();
        assert!(d4.get("turnId").is_none());
        assert_eq!(d4["text"], json!("a1a2"));
        assert_eq!(d4["sequence"], json!(6));

        // 2. Popped event MUST NOT be mutated when another matching delta arrives after pop.
        hub.emit(delta_ev("c1", Some(json!("t2")), "r2", 1, "text", 0, "first", 1));
        let popped = sub.next().await.unwrap().unwrap();
        assert_eq!(popped["text"], json!("first"));
        hub.emit(delta_ev("c1", Some(json!("t2")), "r2", 1, "text", 0, "second", 2));
        assert_eq!(popped["text"], json!("first"));
        let second = sub.next().await.unwrap().unwrap();
        assert_eq!(second["text"], json!("second"));
        assert_eq!(second["sequence"], json!(2));

        // 3. Session-wide event (no conversationId) clears ALL per-conversation barriers.
        hub.emit(delta_ev("c1", Some(json!("t3")), "r3", 1, "text", 0, "x1", 1));
        hub.emit(delta_ev("c2", Some(json!("t4")), "r4", 1, "text", 0, "y1", 1));
        hub.emit(json!({"type": "activity", "sessionId": "s1", "conversations": []}));
        hub.emit(delta_ev("c1", Some(json!("t3")), "r3", 1, "text", 0, "x2", 2));
        hub.emit(delta_ev("c2", Some(json!("t4")), "r4", 1, "text", 0, "y2", 2));

        let e1 = sub.next().await.unwrap().unwrap();
        let e2 = sub.next().await.unwrap().unwrap();
        let e3 = sub.next().await.unwrap().unwrap();
        let e4 = sub.next().await.unwrap().unwrap();
        let e5 = sub.next().await.unwrap().unwrap();
        assert_eq!(e1["text"], json!("x1"));
        assert_eq!(e2["text"], json!("y1"));
        assert_eq!(e3["type"], json!("activity"));
        assert_eq!(e4["text"], json!("x2"));
        assert_eq!(e5["text"], json!("y2"));

        // 4. Non-coalesceable delta (with commitSeq or attempt=0) invalidates barrier and is pushed as-is.
        hub.emit(delta_ev("c1", Some(json!("t5")), "r5", 1, "text", 0, "p1", 1));
        let mut with_cseq = delta_ev("c1", Some(json!("t5")), "r5", 1, "text", 0, "p2", 2);
        with_cseq["commitSeq"] = json!(99);
        hub.emit(with_cseq);
        hub.emit(delta_ev("c1", Some(json!("t5")), "r5", 1, "text", 0, "p3", 3));

        assert_eq!(sub.next().await.unwrap().unwrap()["text"], json!("p1"));
        let mid = sub.next().await.unwrap().unwrap();
        assert_eq!(mid["text"], json!("p2"));
        assert_eq!(mid["commitSeq"], json!(99));
        assert_eq!(sub.next().await.unwrap().unwrap()["text"], json!("p3"));
    }

    #[tokio::test]
    async fn coalescing_byte_overflow_checks_before_mutation_and_reports_last_delivered_seq() {
        let hub = WatchHub::with_defaults(WatchServerOptions::default());
        let res = hub
            .resolve_options(
                &WatchOptions::new()
                    .with_max_queue_items(64)
                    .with_max_queue_bytes(MIN_WATCH_QUEUE_BYTES)
                    .with_coalesce_deltas(true),
            )
            .unwrap();
        let mut sub = hub.subscribe(res, Some(json!({"type": "snapshot", "commitSeq": 42})));
        // Read snapshot -> advances last_delivered_seq to 42 and empties queue.
        let snap = sub.next().await.unwrap().unwrap();
        assert_eq!(snap["commitSeq"], json!(42));

        // Emit one 400-byte delta, then coalesce 400-byte deltas until > 1024 bytes.
        let chunk = "a".repeat(400);
        hub.emit(delta_ev("c1", Some(json!("t1")), "r1", 1, "text", 0, &chunk, 1));
        hub.emit(delta_ev("c1", Some(json!("t1")), "r1", 1, "text", 0, &chunk, 2));
        // Still <= 1024 bytes (envelope ~120B + 800B = ~920B)
        assert!(!sub.entry.state.lock().unwrap().closed);
        assert_eq!(sub.entry.state.lock().unwrap().queue.len(), 1);

        // Next 400-byte chunk pushes total > 1024 -> overflows!
        hub.emit(delta_ev("c1", Some(json!("t1")), "r1", 1, "text", 0, &chunk, 3));
        assert!(sub.entry.state.lock().unwrap().closed);
        assert!(sub.entry.state.lock().unwrap().queue.is_empty());
        assert!(sub.entry.state.lock().unwrap().pending_delta_by_conv.is_empty());

        let err = sub.next().await.unwrap().unwrap_err();
        assert_eq!(err.code, "slow-observer");
        assert_eq!(err.status, 503);
        assert_eq!(err.details.unwrap()["lastCommitSeq"], json!(42));
        assert!(sub.next().await.is_none());
    }
}
