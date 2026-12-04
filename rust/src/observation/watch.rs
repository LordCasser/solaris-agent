//! Bounded per-subscriber WatchStream with initial `snapshot`, full lifecycle events,
//! and explicit `503 slow-observer(lastCommitSeq)` overflow termination.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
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

pub const MAX_WATCH_QUEUE_ITEMS: usize = 128;
pub const MAX_WATCH_QUEUE_BYTES: usize = 1024 * 1024;
const MAX_WATCH_INLINE_RAW_ARGUMENTS_BYTES: usize = 4096;
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
const USAGE_KEYS: [&str; 5] = ["input", "output", "cacheRead", "cacheWrite", "reasoning"];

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
