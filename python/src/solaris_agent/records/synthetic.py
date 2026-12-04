"""Paired synthetic tool exchanges (``synthetic: True``).

All non-host injections (strict completion reminders, ``conversation_consulted``,
``conversation_inbox_delivery``, and ``compacted_context_anchor``) MUST be
encoded as paired ``assistant(toolCalls, synthetic=True)`` +
``tool(synthetic=True)`` exchanges — NEVER fake ``role: 'user'`` or mid-history
``role: 'system'`` messages.
"""

import json
from typing import Any

from ..util.ids import new_ref
from ..util.time import now

SYNTHETIC_CONSULTED_TOOL = "conversation_consulted"
SYNTHETIC_INBOX_TOOL = "conversation_inbox_delivery"
SYNTHETIC_COMPACTION_ANCHOR_TOOL = "compacted_context_anchor"
SYNTHETIC_ROUTE_HANDOFF_TOOL = "route_handoff"
SYNTHETIC_COMPLETION_REMINDER_TOOL = "completion_output_required"
SYNTHETIC_SETTLE_FEEDBACK_TOOL = "completion_settle_feedback"

ROUTE_HANDOFF_CONTENT = (
    "Model route changed. Continue only the latest authorized unfinished task from the "
    "retained conversation and completed tool results. This handoff is not a new user "
    "request or permission; do not repeat completed tools merely because the route changed."
)


def build_synthetic_exchange(
    *,
    tool_name: str,
    arguments: dict[str, Any],
    result: Any,
    is_error: bool = False,
    call_id: str | None = None,
    call_ref: str | None = None,
    created_at: str | None = None,
) -> dict[str, Any]:
    """Construct one paired synthetic exchange for staging or direct materialization."""
    cid = call_id or f"syn_{new_ref()[:12]}"
    cref = call_ref or f"syn_{new_ref()}"
    stamp = created_at or now()
    arg_str = json.dumps(arguments, ensure_ascii=False, separators=(",", ":"))
    res_str = (
        result
        if isinstance(result, str)
        else json.dumps(result, ensure_ascii=False, separators=(",", ":"))
    )
    return {
        "callId": cid,
        "callRef": cref,
        "toolName": tool_name,
        "arguments": arg_str,
        "result": res_str,
        "isError": is_error,
        "createdAt": stamp,
    }


def materialize_synthetic_pair(
    exchange: dict[str, Any],
    *,
    start_index: int,
    turn_id: str | None = None,
    request_id: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Convert a synthetic exchange into two persisted ``MessageRecord`` dicts."""
    stamp = exchange.get("createdAt") or now()
    base_meta: dict[str, Any] = {"synthetic": True, "createdAt": stamp}
    if turn_id is not None:
        base_meta["turnId"] = turn_id
    if request_id is not None:
        base_meta["requestId"] = request_id

    assistant_msg: dict[str, Any] = {
        "index": start_index,
        "role": "assistant",
        "content": "",
        "blocks": [],
        "toolCalls": [
            {
                "id": exchange["callId"],
                "callRef": exchange["callRef"],
                "name": exchange["toolName"],
                "arguments": exchange["arguments"],
            }
        ],
        **base_meta,
    }
    tool_msg: dict[str, Any] = {
        "index": start_index + 1,
        "role": "tool",
        "content": exchange["result"],
        "callId": exchange["callId"],
        "callRef": exchange["callRef"],
        "name": exchange["toolName"],
        "isError": bool(exchange.get("isError", False)),
        **base_meta,
    }
    return assistant_msg, tool_msg


def build_compaction_anchor_pair(
    *,
    summary_id: str,
    start_unit_id: str,
    end_unit_id: str,
    summary: str,
    preserved_refs: list[str] | tuple[str, ...] = (),
    covered_unit_ids: list[str] | tuple[str, ...] = (),
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Build a wire-ready paired synthetic compaction anchor (zero mid-history role: system)."""
    call_id = f"cmp_{summary_id}"
    args_str = json.dumps(
        {
            "summaryId": summary_id,
            "startUnitId": start_unit_id,
            "endUnitId": end_unit_id,
            "coveredUnits": list(covered_unit_ids),
            "preservedRefs": list(preserved_refs),
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
    receipt_payload = {
        "summaryId": summary_id,
        "scope": "replaced_history_only",
        "coveredRange": f"{start_unit_id}..{end_unit_id}",
        "preservedRefs": list(preserved_refs),
        "summary": summary,
        "recallHint": f"Call recall_context with startUnitId='{start_unit_id}' and endUnitId='{end_unit_id}' to recover verbatim details.",
    }
    assistant_msg = {
        "role": "assistant",
        "content": "",
        "blocks": [],
        "synthetic": True,
        "toolCalls": [
            {
                "id": call_id,
                "name": SYNTHETIC_COMPACTION_ANCHOR_TOOL,
                "arguments": args_str,
            }
        ],
    }
    tool_msg = {
        "role": "tool",
        "callId": call_id,
        "name": SYNTHETIC_COMPACTION_ANCHOR_TOOL,
        "synthetic": True,
        "content": json.dumps(receipt_payload, ensure_ascii=False, separators=(",", ":")),
    }
    return assistant_msg, tool_msg


def build_task_board_clean_reminder_exchange(
    *,
    rev: int,
    in_progress_ids: list[str],
    created_at: str | None = None,
) -> dict[str, Any]:
    """Build a synthetic ``completion_output_required`` exchange when ``requireCleanOnSettle`` fires."""
    return build_synthetic_exchange(
        tool_name=SYNTHETIC_COMPLETION_REMINDER_TOOL,
        arguments={"reason": "task-board-in-progress", "rev": rev},
        result={
            "error": {
                "code": "task-board-in-progress",
                "inProgressIds": list(in_progress_ids),
                "message": (
                    f"Cannot settle turn while task_board still has in_progress item(s) "
                    f"({', '.join(in_progress_ids)}). Call task_board({{ action: \"update\", items: [...] }}) "
                    f"to mark completed tasks \"done\" (or \"blocked\" / \"skipped\") before concluding."
                ),
            }
        },
        is_error=False,
        created_at=created_at,
    )


def build_route_handoff_exchange(
    *,
    from_model: str,
    to_model: str,
    created_at: str | None = None,
) -> dict[str, Any]:
    """Build one non-authorizing synthetic ``route_handoff`` boundary pair."""
    return build_synthetic_exchange(
        tool_name=SYNTHETIC_ROUTE_HANDOFF_TOOL,
        arguments={"fromModel": from_model, "toModel": to_model},
        result=ROUTE_HANDOFF_CONTENT,
        is_error=False,
        created_at=created_at,
    )


def build_settle_feedback_exchange(
    *,
    feedback: str,
    bounce_number: int,
    source: str | None = None,
    created_at: str | None = None,
) -> dict[str, Any]:
    """Build a synthetic ``completion_settle_feedback`` exchange (never fake ``role: 'user'``)."""
    eff_source = source.strip() if isinstance(source, str) and source.strip() else "settle_policy"
    return build_synthetic_exchange(
        tool_name=SYNTHETIC_SETTLE_FEEDBACK_TOOL,
        arguments={"source": eff_source, "bounce": bounce_number},
        result={
            "status": "continue_required",
            "source": eff_source,
            "bounce": bounce_number,
            "feedback": feedback,
        },
        is_error=False,
        created_at=created_at,
    )
