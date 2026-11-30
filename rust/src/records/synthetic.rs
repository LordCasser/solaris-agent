//! Paired synthetic tool exchanges (`synthetic: true`).
//! Zero fake `role: "user"` or mid-history `role: "system"` messages.

use serde_json::{Value, json};

use crate::util::ids::new_ref;
use crate::util::time::now;

pub(crate) const SYNTHETIC_CONSULTED_TOOL: &str = "conversation_consulted";
pub(crate) const SYNTHETIC_INBOX_TOOL: &str = "conversation_inbox_delivery";
pub(crate) const SYNTHETIC_COMPACTION_ANCHOR_TOOL: &str = "compacted_context_anchor";
pub(crate) const SYNTHETIC_COMPLETION_REMINDER_TOOL: &str = "completion_output_required";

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
