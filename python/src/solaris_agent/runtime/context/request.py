"""Frozen model request builder with shared Layer 7 notice projection and KV-identical wire payload."""

import json
from typing import Any

from ...llm.chat_completions import estimate_input_tokens
from ...surface.tool_pool import compute_tool_changes_notice, find_last_announced_tool_pool
from ..taskboard import build_task_board_layer7_notice


def collect_layer7_notices(
    *,
    records: dict[str, Any],
    conversation_id: str,
    profile: Any,
    raw_messages: list[dict[str, Any]],
    active_compaction_view: dict[str, Any] | None,
    announced_tool_pool: dict[str, Any],
    has_search_tools: bool,
) -> list[dict[str, Any]]:
    """Compute unified ordered Layer 7 notices: ``[task_board_notice, tool_changes_notice]``."""
    notices: list[dict[str, Any]] = []
    tb_notice = build_task_board_layer7_notice(
        records=records,
        conversation_id=conversation_id,
        profile=profile,
        raw_messages=raw_messages,
        active_compaction_view=active_compaction_view,
    )
    if tb_notice is not None:
        notices.append(tb_notice)

    prev_announced = find_last_announced_tool_pool(records, conversation_id)
    tc_notice = compute_tool_changes_notice(
        prev_announced=prev_announced,
        curr_announced=announced_tool_pool,
        has_search_tools=has_search_tools,
    )
    if tc_notice is not None:
        raw_args = tc_notice.get("arguments")
        args_str = raw_args if isinstance(raw_args, str) else json.dumps(raw_args or {}, separators=(",", ":"))
        notices.append({
            "name": tc_notice["name"],
            "callId": tc_notice["callId"],
            "content": tc_notice["content"],
            "arguments": args_str,
        })
    return notices


def append_layer7_notices(
    wire_messages: list[dict[str, Any]],
    notices: list[dict[str, Any]],
) -> None:
    """Append ordered Layer 7 synthetic pairs onto ``wire_messages`` (shared by budget & TurnDriver)."""
    for notice in notices:
        args_json = notice.get("arguments")
        if not isinstance(args_json, str):
            args_json = "{}"
        wire_messages.append({
            "role": "assistant",
            "content": "",
            "blocks": [],
            "synthetic": True,
            "toolCalls": [{
                "id": notice["callId"],
                "name": notice["name"],
                "arguments": args_json,
            }],
        })
        wire_messages.append({
            "role": "tool",
            "callId": notice["callId"],
            "content": notice["content"],
            "synthetic": True,
        })


def build_wire_payload(
    *,
    model_entry: dict[str, Any],
    messages: list[dict[str, Any]],
    tools: list[dict[str, Any]] | None,
    max_output_tokens: int,
    reasoning_effort: str | None = None,
    tool_choice: str | None = None,
    response_format: dict[str, Any] | None = None,
    active_model_key: str | None = None,
    active_model_binding_hash: str | None = None,
) -> dict[str, Any]:
    """Assemble the exact protocol wire payload."""
    payload: dict[str, Any] = {
        "model": model_entry.get("wireModelId", model_entry["id"]),
        "messages": messages,
        "maxOutputTokens": max_output_tokens,
    }
    if isinstance(active_model_key, str) and active_model_key:
        payload["activeModelKey"] = active_model_key
    if isinstance(active_model_binding_hash, str) and active_model_binding_hash:
        payload["activeModelBindingHash"] = active_model_binding_hash
    if tools is not None:
        payload["tools"] = tools
        # P2-2: Only include toolChoice when tools is non-empty!
        if tool_choice is not None and len(tools) > 0:
            payload["toolChoice"] = tool_choice
    if reasoning_effort is not None:
        payload["reasoningEffort"] = reasoning_effort
    if response_format is not None:
        payload["responseFormat"] = response_format
    return payload


def build_request_record(
    *,
    request_ref: str,
    purpose: str,
    owner: dict[str, Any],
    model_key: str,
    provider_id: str,
    payload: dict[str, Any],
    budget: dict[str, int],
    created_at: str,
    result: dict[str, Any] | None = None,
    layer7_notices: list[dict[str, Any]] | None = None,
    announced_tool_pool: dict[str, Any] | None = None,
    tool_fingerprints: dict[str, str] | None = None,
    raw_estimated_input_tokens: int | None = None,
    model_binding_hash: str | None = None,
) -> dict[str, Any]:
    """Build the persisted ``request:<ref>`` record (``estimatedInputTokens`` is always raw uncalibrated)."""
    est_tokens = (
        raw_estimated_input_tokens
        if type(raw_estimated_input_tokens) is int and raw_estimated_input_tokens >= 0
        else estimate_input_tokens(payload)
    )
    rec: dict[str, Any] = {
        "requestRef": request_ref,
        "purpose": purpose,
        "owner": owner,
        "model": model_key,
        "provider": provider_id,
        "estimatedInputTokens": est_tokens,
        "budget": budget,
        "createdAt": created_at,
    }
    if isinstance(model_binding_hash, str) and model_binding_hash:
        rec["modelBindingHash"] = model_binding_hash
    if result is not None:
        rec["result"] = result
    if layer7_notices:
        rec["layer7Notices"] = [
            {"name": n["name"], "callId": n["callId"], "content": n["content"]}
            for n in layer7_notices
        ]
    if announced_tool_pool is not None:
        rec["announcedToolPool"] = announced_tool_pool
    if tool_fingerprints is not None:
        rec["toolFingerprints"] = dict(tool_fingerprints)
    return rec
