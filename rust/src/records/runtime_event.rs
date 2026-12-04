//! Native runtime event (`role: "event"`) canonical 12-kind catalog, validation,
//! materialization, and builders (Schema v7, Layer 1).
//!
//! All model-visible information MUST be encoded in `content` (and optional `parts`);
//! `meta` is strictly for indexing/audit and is never serialized onto the LLM wire.
//! `role: "event"` records MUST NEVER carry `synthetic`, `toolCalls`, `callId`, `callRef`,
//! `name`, or `isError`.

use serde_json::{Map, Value, json};

use crate::errors::{Error, Result};
use crate::records::conversation::message_change;
use crate::util::time::now;

/// Event kinds permitted for durable persistence (both runtime-generated and `SidebandCommit::record_event`).
pub const PERSISTENT_RUNTIME_EVENT_KINDS: [&str; 9] = [
    "conversation_consulted",
    "conversation_inbox_delivery",
    "delegation_assigned",
    "delegation_settled",
    "route_handoff",
    "tool_scheduling_results",
    "strict_mode_nudge",
    "task_board_settle_reminder",
    "completion_settle_feedback",
];

/// Event kinds restricted strictly to transient outbound `ModelPayload` projection.
pub const TRANSIENT_RUNTIME_EVENT_KINDS: [&str; 3] = [
    "compacted_context_anchor",
    "task_board_notice",
    "tool_changes_notice",
];

/// Closed 12-kind canonical runtime event table (9 durable + 3 transient-only).
pub const RUNTIME_EVENT_KINDS: [&str; 12] = [
    "conversation_consulted",
    "conversation_inbox_delivery",
    "delegation_assigned",
    "delegation_settled",
    "route_handoff",
    "tool_scheduling_results",
    "strict_mode_nudge",
    "task_board_settle_reminder",
    "completion_settle_feedback",
    "compacted_context_anchor",
    "task_board_notice",
    "tool_changes_notice",
];

pub const EVENT_CONVERSATION_CONSULTED: &str = "conversation_consulted";
pub const EVENT_CONVERSATION_INBOX_DELIVERY: &str = "conversation_inbox_delivery";
pub const EVENT_DELEGATION_ASSIGNED: &str = "delegation_assigned";
pub const EVENT_DELEGATION_SETTLED: &str = "delegation_settled";
pub const EVENT_ROUTE_HANDOFF: &str = "route_handoff";
pub const EVENT_TOOL_SCHEDULING_RESULTS: &str = "tool_scheduling_results";
pub const EVENT_STRICT_MODE_NUDGE: &str = "strict_mode_nudge";
pub const EVENT_TASK_BOARD_SETTLE_REMINDER: &str = "task_board_settle_reminder";
pub const EVENT_COMPLETION_SETTLE_FEEDBACK: &str = "completion_settle_feedback";
pub const EVENT_COMPACTED_CONTEXT_ANCHOR: &str = "compacted_context_anchor";
pub const EVENT_TASK_BOARD_NOTICE: &str = "task_board_notice";
pub const EVENT_TOOL_CHANGES_NOTICE: &str = "tool_changes_notice";

/// Neutral English guidance persisted once on a cross-model/cross-binding switch during an active
/// tool-calling phase so the target model continues cleanly without prior reasoning traces.
pub(crate) const ROUTE_HANDOFF_MESSAGE: &str = "Model route changed during an active tool-calling step. Previous reasoning traces are omitted; review the tool calls and results above and continue the task directly.";

pub(crate) fn is_durable_runtime_event(kind: &str) -> bool {
    PERSISTENT_RUNTIME_EVENT_KINDS.contains(&kind)
}

#[cfg(test)]
pub(crate) fn is_runtime_event_kind(kind: &str) -> bool {
    RUNTIME_EVENT_KINDS.contains(&kind)
}

/// Validated specification accepted by `SidebandCommit::record_event(spec)`.
#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeEventSpec {
    pub event: String,
    pub content: String,
    pub meta: Option<Value>,
    pub parts: Option<Vec<Value>>,
}

impl RuntimeEventSpec {
    pub fn new(event: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            event: event.into(),
            content: content.into(),
            meta: None,
            parts: None,
        }
    }

    pub fn with_meta(mut self, meta: Value) -> Self {
        self.meta = Some(meta);
        self
    }

    pub fn with_parts(mut self, parts: Vec<Value>) -> Self {
        self.parts = Some(parts);
        self
    }

    pub fn to_json(&self) -> Value {
        let mut obj = Map::new();
        obj.insert("event".into(), Value::String(self.event.clone()));
        obj.insert("content".into(), Value::String(self.content.clone()));
        if let Some(ref m) = self.meta
            && m.as_object().is_some_and(|o| !o.is_empty())
        {
            obj.insert("meta".into(), m.clone());
        }
        if let Some(ref p) = self.parts
            && !p.is_empty()
        {
            obj.insert("parts".into(), Value::Array(p.clone()));
        }
        Value::Object(obj)
    }
}

impl From<RuntimeEventSpec> for Value {
    fn from(spec: RuntimeEventSpec) -> Self {
        spec.to_json()
    }
}

/// Strictly validate a durable runtime event spec against the 9-kind durable whitelist.
pub(crate) fn validate_durable_runtime_event_spec(spec: &Value) -> Result<Value> {
    let Some(obj) = spec.as_object() else {
        return Err(Error::new("invalid-input", 400).with_details(json!({"field": "event"})));
    };
    let Some(ev) = obj.get("event").and_then(Value::as_str) else {
        return Err(Error::new("invalid-input", 400).with_details(json!({"field": "event"})));
    };
    if !is_durable_runtime_event(ev) {
        return Err(Error::new("invalid-input", 400).with_details(json!({
            "field": "event",
            "event": ev,
        })));
    }
    let Some(content) = obj.get("content").and_then(Value::as_str) else {
        return Err(Error::new("invalid-input", 400).with_details(json!({"field": "content"})));
    };
    let meta = match obj.get("meta") {
        None | Some(Value::Null) => None,
        Some(v) if v.is_object() => {
            if v.as_object().is_some_and(|m| !m.is_empty()) {
                Some(v.clone())
            } else {
                None
            }
        }
        Some(_) => {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "meta"})));
        }
    };
    let parts = match obj.get("parts") {
        None | Some(Value::Null) => None,
        Some(Value::Array(arr)) => {
            if arr.is_empty() {
                None
            } else {
                Some(Value::Array(arr.clone()))
            }
        }
        Some(_) => {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "parts"})));
        }
    };

    let mut clean = Map::new();
    clean.insert("event".into(), Value::String(ev.to_owned()));
    clean.insert("content".into(), Value::String(content.to_owned()));
    if let Some(m) = meta {
        clean.insert("meta".into(), m);
    }
    if let Some(p) = parts {
        clean.insert("parts".into(), p);
    }
    Ok(Value::Object(clean))
}

/// Construct a canonical `role: "event"` message record (either durable when `index` is `Some`
/// or transient when `index` is `None`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_runtime_event_message(
    index: Option<u64>,
    event: &str,
    content: impl Into<String>,
    meta: Option<Value>,
    parts: Option<Vec<Value>>,
    turn_id: Option<&str>,
    request_id: Option<&str>,
    created_at: Option<&str>,
) -> Value {
    let mut obj = Map::new();
    if let Some(idx) = index {
        obj.insert("index".into(), json!(idx));
    }
    obj.insert("role".into(), json!("event"));
    obj.insert("event".into(), json!(event));
    obj.insert("content".into(), json!(content.into()));
    if let Some(m) = meta
        && m.as_object().is_some_and(|o| !o.is_empty())
    {
        obj.insert("meta".into(), m);
    }
    if let Some(p) = parts
        && !p.is_empty()
    {
        obj.insert("parts".into(), Value::Array(p));
    }
    if let Some(tid) = turn_id.filter(|s| !s.is_empty()) {
        obj.insert("turnId".into(), json!(tid));
    }
    if let Some(rid) = request_id.filter(|s| !s.is_empty()) {
        obj.insert("requestId".into(), json!(rid));
    }
    if let Some(ts) = created_at.filter(|s| !s.is_empty()) {
        obj.insert("createdAt".into(), json!(ts));
    }
    Value::Object(obj)
}

/// Materialize one staged event entry into a durable `role: "event"` message record at `index`.
pub(crate) fn materialize_staged_event(
    staged: &Value,
    index: u64,
    turn_id: Option<&str>,
    request_id: Option<&str>,
    created_at: &str,
) -> Value {
    let ev = staged["event"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or("runtime_event");
    let content = staged["content"].as_str().unwrap_or_default().to_owned();
    let meta = staged.get("meta").filter(|v| v.is_object()).cloned();
    let parts = staged
        .get("parts")
        .and_then(Value::as_array)
        .filter(|a| !a.is_empty())
        .cloned();
    build_runtime_event_message(
        Some(index),
        ev,
        content,
        meta,
        parts,
        turn_id,
        request_id,
        Some(created_at),
    )
}

/// Project one staged event entry into a transient outbound `role: "event"` message (used by `units.rs`).
pub(crate) fn staged_event_to_transient_message(staged: &Value) -> Value {
    let ev = staged["event"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or("runtime_event");
    let content = staged["content"].as_str().unwrap_or_default().to_owned();
    let meta = staged.get("meta").filter(|v| v.is_object()).cloned();
    let parts = staged
        .get("parts")
        .and_then(Value::as_array)
        .filter(|a| !a.is_empty())
        .cloned();
    build_runtime_event_message(None, ev, content, meta, parts, None, None, None)
}

/// Drain all `conv["stagedEvents"]` into durable `conv:<cid>:msg:<cursor>` changes in-place,
/// advancing `conv["messageCount"]` and clearing `conv["stagedEvents"] = []`.
/// Enforces the global Schema v7 invariant `lifecycle == "idle" => stagedEvents.is_empty()`.
pub(crate) fn materialize_staged_events_into_changes(
    cid: &str,
    conv: &mut Value,
    turn_id: Option<&str>,
    request_id: Option<&str>,
    stamp: &str,
    changes: &mut Vec<Value>,
) -> usize {
    let staged: Vec<Value> = conv
        .get("stagedEvents")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if staged.is_empty() {
        if conv.get("stagedEvents").is_none() {
            conv["stagedEvents"] = json!([]);
        }
        return 0;
    }
    let mut cursor = conv["messageCount"].as_u64().unwrap_or(0);
    let mut count = 0usize;
    for ev in &staged {
        if !ev.is_object() {
            continue;
        }
        let msg = materialize_staged_event(ev, cursor, turn_id, request_id, stamp);
        changes.push(message_change(cid, msg));
        cursor += 1;
        count += 1;
    }
    conv["messageCount"] = json!(cursor);
    conv["stagedEvents"] = json!([]);
    count
}

/// Build the single transient `role: "event"` (`event: "compacted_context_anchor"`) message.
pub(crate) fn build_compacted_context_anchor_event(
    summary_id: &str,
    start_unit_id: &str,
    end_unit_id: &str,
    summary: &str,
    preserved_refs: &[String],
    covered_unit_ids: &[String],
) -> Value {
    let content = json!({
        "scope": "replaced_history_only",
        "summaryId": summary_id,
        "coveredRange": {
            "startUnitId": start_unit_id,
            "endUnitId": end_unit_id,
            "coveredUnits": covered_unit_ids,
        },
        "preservedRefs": preserved_refs,
        "summary": summary,
        "continuationNote": "Continue from this compacted summary. Call recall_context with summaryId/unitId if exact verbatim historical details are needed.",
        "recallHint": {
            "tool": "recall_context",
            "summaryId": summary_id,
            "coveredUnits": covered_unit_ids,
        },
    })
    .to_string();
    let meta = json!({
        "scope": "replaced_history_only",
        "summaryId": summary_id,
        "startUnitId": start_unit_id,
        "endUnitId": end_unit_id,
        "coveredUnits": covered_unit_ids,
        "preservedRefs": preserved_refs,
    });
    build_runtime_event_message(
        None,
        EVENT_COMPACTED_CONTEXT_ANCHOR,
        content,
        Some(meta),
        None,
        None,
        None,
        None,
    )
}

/// Build a durable `route_handoff` `role: "event"` message.
pub(crate) fn build_route_handoff_event_message(
    index: u64,
    from_model: &str,
    to_model: &str,
    turn_id: Option<&str>,
    request_id: Option<&str>,
    created_at: &str,
) -> Value {
    build_runtime_event_message(
        Some(index),
        EVENT_ROUTE_HANDOFF,
        ROUTE_HANDOFF_MESSAGE,
        Some(json!({
            "fromModel": from_model,
            "toModel": to_model,
        })),
        None,
        turn_id,
        request_id,
        Some(created_at),
    )
}

/// Build a durable `strict_mode_nudge` `role: "event"` message.
pub(crate) fn build_strict_mode_nudge_event_message(
    index: u64,
    turn_id: Option<&str>,
    request_id: Option<&str>,
    created_at: &str,
) -> Value {
    let content = json!({
        "error": {
            "code": "completion-output-required",
            "message": "Output contract mode is strict: you MUST call submit_turn_output with valid structured JSON to complete this turn.",
        }
    })
    .to_string();
    build_runtime_event_message(
        Some(index),
        EVENT_STRICT_MODE_NUDGE,
        content,
        Some(json!({
            "mode": "strict",
            "requiredTool": "submit_turn_output",
        })),
        None,
        turn_id,
        request_id,
        Some(created_at),
    )
}

/// Build a durable `task_board_settle_reminder` `role: "event"` message.
pub(crate) fn build_task_board_settle_reminder_event_message(
    index: u64,
    rev: u64,
    in_progress_ids: &[String],
    turn_id: Option<&str>,
    request_id: Option<&str>,
    created_at: &str,
) -> Value {
    let content = json!({
        "error": {
            "code": "task-board-in-progress",
            "inProgressIds": in_progress_ids,
            "message": "One or more task_board items are still in_progress. Update their status to completed or cancelled via task_board before concluding this turn.",
        }
    })
    .to_string();
    build_runtime_event_message(
        Some(index),
        EVENT_TASK_BOARD_SETTLE_REMINDER,
        content,
        Some(json!({ "rev": rev })),
        None,
        turn_id,
        request_id,
        Some(created_at),
    )
}

/// Build a durable `completion_settle_feedback` `role: "event"` message (unified JSON format).
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_completion_settle_feedback_event_message(
    index: u64,
    feedback: &str,
    bounce_count: u64,
    max_bounces: u64,
    preset: Option<&str>,
    source: Option<&str>,
    turn_id: Option<&str>,
    request_id: Option<&str>,
    created_at: &str,
) -> Value {
    let mut body = json!({
        "action": "continue",
        "feedback": feedback,
        "bounceCount": bounce_count,
        "maxBounces": max_bounces,
    });
    let mut meta = json!({
        "action": "continue",
        "bounceCount": bounce_count,
        "maxBounces": max_bounces,
    });
    if let Some(p) = preset.filter(|s| !s.is_empty()) {
        body["preset"] = json!(p);
        meta["preset"] = json!(p);
    }
    if let Some(src) = source.filter(|s| !s.is_empty()) {
        meta["source"] = json!(src);
    }
    build_runtime_event_message(
        Some(index),
        EVENT_COMPLETION_SETTLE_FEEDBACK,
        body.to_string(),
        Some(meta),
        None,
        turn_id,
        request_id,
        Some(created_at),
    )
}

/// Build a durable `conversation_consulted` spec for `SidebandCommit::record_event`.
pub(crate) fn build_conversation_consulted_spec(
    from_conversation_id: &str,
    question: &str,
    answer: &str,
    answered_by: &str,
) -> Value {
    let content = json!({
        "fromConversationId": from_conversation_id,
        "question": question,
        "answer": answer,
        "answeredBy": answered_by,
    })
    .to_string();
    json!({
        "event": EVENT_CONVERSATION_CONSULTED,
        "content": content,
        "meta": {
            "fromConversationId": from_conversation_id,
            "answeredBy": answered_by,
        },
    })
}

/// Build a durable `delegation_assigned` `role: "event"` message with deterministic JSON `content`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_delegation_assigned_event_message(
    index: u64,
    delegation_ref: &str,
    from_conversation_id: &str,
    from_turn_id: &str,
    prompt: &str,
    artifact_refs: Option<&[String]>,
    turn_id: &str,
    request_id: &str,
    created_at: &str,
) -> Value {
    let mut body = Map::new();
    body.insert("delegationRef".into(), json!(delegation_ref));
    body.insert("fromConversationId".into(), json!(from_conversation_id));
    body.insert("prompt".into(), json!(prompt));
    let mut meta = Map::new();
    meta.insert("delegationRef".into(), json!(delegation_ref));
    meta.insert("fromConversationId".into(), json!(from_conversation_id));
    meta.insert("fromTurnId".into(), json!(from_turn_id));
    if let Some(refs) = artifact_refs.filter(|r| !r.is_empty()) {
        body.insert("artifactRefs".into(), json!(refs));
        meta.insert("artifactRefs".into(), json!(refs));
    }
    build_runtime_event_message(
        Some(index),
        EVENT_DELEGATION_ASSIGNED,
        Value::Object(body).to_string(),
        Some(Value::Object(meta)),
        None,
        Some(turn_id),
        Some(request_id),
        Some(created_at),
    )
}

/// Build a durable `delegation_settled` `role: "event"` message from a settled `delegation:<callRef>` record.
pub(crate) fn build_delegation_settled_event_message(
    index: u64,
    delegation: &Value,
    turn_id: &str,
    request_id: &str,
    created_at: &str,
) -> Value {
    let dref = delegation["delegationRef"].as_str().unwrap_or_default();
    let target_cid = delegation["targetConversationId"]
        .as_str()
        .unwrap_or_default();
    let status = delegation["status"].as_str().unwrap_or_default();
    let target_tid = delegation
        .get("targetTurnId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());

    let mut body = Map::new();
    body.insert("delegationRef".into(), json!(dref));
    body.insert("targetConversationId".into(), json!(target_cid));
    body.insert(
        "targetTurnId".into(),
        target_tid.map_or(Value::Null, |t| json!(t)),
    );
    body.insert("status".into(), json!(status));

    let mut meta = Map::new();
    meta.insert("delegationRef".into(), json!(dref));
    meta.insert("targetConversationId".into(), json!(target_cid));
    if let Some(tid) = target_tid {
        meta.insert("targetTurnId".into(), json!(tid));
    }
    meta.insert("status".into(), json!(status));

    if let Some(outcome) = delegation.get("outcome").and_then(Value::as_object) {
        if let Some(summary) = outcome.get("summary").filter(|v| !v.is_null()) {
            body.insert("summary".into(), summary.clone());
        }
        if let Some(output) = outcome.get("output").filter(|v| !v.is_null()) {
            body.insert("output".into(), output.clone());
        }
        if let Some(err) = outcome.get("error").filter(|v| !v.is_null()) {
            body.insert("error".into(), err.clone());
        }
        if let Some(pr) = outcome.get("pauseReason").filter(|v| !v.is_null()) {
            body.insert("pauseReason".into(), pr.clone());
        }
    }
    if let Some(pr) = delegation
        .get("pauseReason")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        body.entry("pauseReason".to_owned())
            .or_insert_with(|| json!(pr));
        meta.insert("pauseReason".into(), json!(pr));
    }

    build_runtime_event_message(
        Some(index),
        EVENT_DELEGATION_SETTLED,
        Value::Object(body).to_string(),
        Some(Value::Object(meta)),
        None,
        Some(turn_id),
        Some(request_id),
        Some(created_at),
    )
}

/// Convenience helper returning current ISO timestamp if caller did not pass one.
#[allow(dead_code)]
pub(crate) fn default_event_timestamp() -> String {
    now()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closed_12_event_catalog_partitioned_into_9_persistent_and_3_transient() {
        assert_eq!(PERSISTENT_RUNTIME_EVENT_KINDS.len(), 9);
        assert_eq!(TRANSIENT_RUNTIME_EVENT_KINDS.len(), 3);
        assert_eq!(RUNTIME_EVENT_KINDS.len(), 12);
        for k in PERSISTENT_RUNTIME_EVENT_KINDS {
            assert!(is_durable_runtime_event(k));
            assert!(is_runtime_event_kind(k));
        }
        for k in TRANSIENT_RUNTIME_EVENT_KINDS {
            assert!(!is_durable_runtime_event(k));
            assert!(is_runtime_event_kind(k));
        }
    }

    #[test]
    fn durable_event_spec_rejects_transient_only_and_unknown_kinds() {
        for bad in [
            "compacted_context_anchor",
            "task_board_notice",
            "tool_changes_notice",
            "unknown_event",
            "",
        ] {
            let err = validate_durable_runtime_event_spec(&json!({
                "event": bad,
                "content": "hello",
            }))
            .unwrap_err();
            assert_eq!(err.code, "invalid-input");
            assert_eq!(err.status, 400);
        }
        let ok = validate_durable_runtime_event_spec(&json!({
            "event": "conversation_consulted",
            "content": "{\"ok\":true}",
            "meta": {"fromConversationId": "main"},
        }))
        .unwrap();
        assert_eq!(ok["event"], "conversation_consulted");
    }

    #[test]
    fn event_message_never_writes_legacy_tool_or_synthetic_fields() {
        let msg = build_route_handoff_event_message(
            5,
            "p/a",
            "p/b",
            Some("t1"),
            Some("r1"),
            "2026-01-01T00:00:00.000Z",
        );
        assert_eq!(msg["role"], "event");
        assert_eq!(msg["event"], "route_handoff");
        assert_eq!(msg["index"], 5);
        for forbidden in ["synthetic", "toolCalls", "callId", "callRef", "name", "isError"] {
            assert!(msg.get(forbidden).is_none(), "forbidden key {forbidden} present");
        }
    }
}
