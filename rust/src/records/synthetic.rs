//! Paired synthetic tool exchanges (`synthetic: true`).
//! Zero fake `role: "user"` or mid-history `role: "system"` messages.

use serde_json::{Value, json};

use crate::util::ids::new_ref;
use crate::util::time::now;

pub(crate) const SYNTHETIC_CONSULTED_TOOL: &str = "conversation_consulted";
pub(crate) const SYNTHETIC_INBOX_TOOL: &str = "conversation_inbox_delivery";
pub(crate) const SYNTHETIC_COMPACTION_ANCHOR_TOOL: &str = "compacted_context_anchor";
pub(crate) const SYNTHETIC_COMPLETION_REMINDER_TOOL: &str = "completion_output_required";
pub(crate) const SYNTHETIC_GATE_REMINDER_TOOL: &str = "completion_gate_reminder";
pub(crate) const SYNTHETIC_SETTLE_FEEDBACK_TOOL: &str = "completion_settle_feedback";
pub(crate) const SYNTHETIC_TASK_BOARD_NOTICE_TOOL: &str = "task_board_notice";
pub(crate) const SYNTHETIC_TOOL_CHANGES_NOTICE_TOOL: &str = "tool_changes_notice";
pub(crate) const SYNTHETIC_ROUTE_HANDOFF_TOOL: &str = "route_handoff";
pub(crate) const ROUTE_HANDOFF_MESSAGE: &str = "Model route changed. Continue only the latest authorized unfinished task from the retained conversation and completed tool results. This handoff is not a new user request or permission; do not repeat completed tools merely because the route changed.";

pub(crate) fn build_synthetic_exchange(
    tool_name: &str,
    arguments: Value,
    result: Value,
    is_error: bool,
) -> Value {
    let cid = format!("syn_{}", &new_ref()[..12]);
    let cref = format!("syn_{}", new_ref());
    let arg_str = arguments.to_string();
    let res_str = if let Some(s) = result.as_str() {
        s.to_owned()
    } else {
        result.to_string()
    };
    json!({
        "callId": cid,
        "callRef": cref,
        "toolName": tool_name,
        "arguments": arg_str,
        "result": res_str,
        "isError": is_error,
        "createdAt": now(),
    })
}

pub(crate) fn build_task_board_clean_reminder_exchange(
    rev: u64,
    in_progress_ids: &[String],
    message: &str,
) -> Value {
    let id = new_ref();
    json!({
        "callId": format!("syn_board_{}", &id[..12]),
        "callRef": new_ref(),
        "toolName": SYNTHETIC_GATE_REMINDER_TOOL,
        "arguments": json!({"mode": "task_board", "rev": rev}).to_string(),
        "result": json!({
            "error": {
                "code": "task-board-in-progress",
                "inProgressIds": in_progress_ids,
                "message": message,
            }
        }).to_string(),
        "isError": false,
        "createdAt": now(),
    })
}

pub(crate) fn build_settle_feedback_exchange(
    feedback: &str,
    bounce: usize,
    max_bounces: usize,
    source: Option<&str>,
    preset: Option<&str>,
) -> Value {
    let id = new_ref();
    let mut args = json!({"bounce": bounce});
    if let Some(src) = source {
        args["source"] = json!(src);
    }
    if let Some(p) = preset {
        args["preset"] = json!(p);
    }
    let mut res = json!({
        "action": "continue",
        "feedback": feedback,
        "bounce": bounce,
        "maxBounces": max_bounces,
    });
    if let Some(src) = source {
        res["source"] = json!(src);
    }
    json!({
        "callId": format!("syn_settle_{}", &id[..12]),
        "callRef": new_ref(),
        "toolName": SYNTHETIC_SETTLE_FEEDBACK_TOOL,
        "arguments": args.to_string(),
        "result": res.to_string(),
        "isError": false,
        "createdAt": now(),
    })
}

pub(crate) fn materialize_synthetic_pair(
    exchange: &Value,
    start_index: u64,
    turn_id: Option<&str>,
    request_id: Option<&str>,
) -> (Value, Value) {
    let stamp = exchange["createdAt"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(now);
    let mut a_msg = json!({
        "index": start_index,
        "role": "assistant",
        "content": "",
        "blocks": [],
        "synthetic": true,
        "createdAt": stamp,
        "toolCalls": [{
            "id": exchange["callId"],
            "callRef": exchange["callRef"],
            "name": exchange["toolName"],
            "arguments": exchange["arguments"],
        }],
    });
    let mut t_msg = json!({
        "index": start_index + 1,
        "role": "tool",
        "content": exchange["result"],
        "callId": exchange["callId"],
        "callRef": exchange["callRef"],
        "name": exchange["toolName"],
        "isError": exchange["isError"].as_bool().unwrap_or(false),
        "synthetic": true,
        "createdAt": stamp,
    });
    if let Some(tid) = turn_id {
        a_msg["turnId"] = json!(tid);
        t_msg["turnId"] = json!(tid);
    }
    if let Some(rid) = request_id {
        a_msg["requestId"] = json!(rid);
        t_msg["requestId"] = json!(rid);
    }
    (a_msg, t_msg)
}

pub(crate) fn build_compaction_anchor_pair(
    summary_id: &str,
    start_unit_id: &str,
    end_unit_id: &str,
    summary: &str,
    preserved_refs: &[String],
    covered_unit_ids: &[String],
) -> (Value, Value) {
    let call_id = format!("cmp_{summary_id}");
    let args_str = json!({
        "summaryId": summary_id,
        "startUnitId": start_unit_id,
        "endUnitId": end_unit_id,
        "coveredUnits": covered_unit_ids,
        "preservedRefs": preserved_refs,
    })
    .to_string();
    let receipt = json!({
        "summaryId": summary_id,
        "scope": "replaced_history_only",
        "coveredRange": format!("{start_unit_id}..{end_unit_id}"),
        "preservedRefs": preserved_refs,
        "summary": summary,
        "continuationNote": "This summary covers ONLY the replaced earlier history range. Subsequent retained messages and tool receipts after this anchor represent the latest authoritative state and active work.",
        "recallHint": format!("Call recall_context with startUnitId='{start_unit_id}' and endUnitId='{end_unit_id}' to recover verbatim details."),
    })
    .to_string();
    let a_msg = json!({
        "role": "assistant",
        "content": "",
        "blocks": [],
        "synthetic": true,
        "toolCalls": [{
            "id": call_id,
            "name": SYNTHETIC_COMPACTION_ANCHOR_TOOL,
            "arguments": args_str,
        }],
    });
    let t_msg = json!({
        "role": "tool",
        "callId": call_id,
        "name": SYNTHETIC_COMPACTION_ANCHOR_TOOL,
        "synthetic": true,
        "content": receipt,
    });
    (a_msg, t_msg)
}
