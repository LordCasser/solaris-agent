"""Frozen model request builder with token budget estimation and KV-identical wire payload."""

from typing import Any

from ...llm.chat_completions import estimate_input_tokens


def build_wire_payload(
    *,
    model_entry: dict[str, Any],
    messages: list[dict[str, Any]],
    tools: list[dict[str, Any]] | None,
    max_output_tokens: int,
    reasoning_effort: str | None = None,
    tool_choice: str | None = None,
    response_format: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Assemble the exact protocol wire payload."""
    payload: dict[str, Any] = {
        "model": model_entry.get("wireModelId", model_entry["id"]),
        "messages": messages,
        "maxOutputTokens": max_output_tokens,
    }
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
) -> dict[str, Any]:
    """Build the persisted ``request:<ref>`` record."""
    est_tokens = estimate_input_tokens(payload)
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
    if result is not None:
        rec["result"] = result
    return rec
