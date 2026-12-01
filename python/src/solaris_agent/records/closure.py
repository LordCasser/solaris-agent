"""Derive quiescence and closed message boundaries from one orthogonal record snapshot."""

from typing import Any

from .conversation import (
    CONVERSATION_PREFIX,
    load_conversation_messages,
    load_pending_directives,
    parse_turn_key,
)
from .interaction import load_interactions


def point_ready(records: dict[str, Any]) -> bool:
    """Return True ONLY when the entire session is quiescent with zero open work.

    Checked invariants:
    - Zero active conversations (or paused conversations with running turns).
    - Zero running ``conv:*:turn:*`` records.
    - Zero running ``call:*`` records.
    - Zero pending ``interaction:*`` records.
    - Zero queued ``conv:*:pending-directive:*`` records.
    - Zero unpaired ``assistant.toolCalls`` across all conversations.
    """
    conv_ids: list[str] = []
    for key, val in records.items():
        if not isinstance(val, dict):
            continue
        if key.startswith(CONVERSATION_PREFIX):
            if val.get("lifecycle") == "active":
                return False
            conv_ids.append(val["conversationId"])
        elif ":turn:" in key and parse_turn_key(key) is not None:
            if val.get("status") == "running":
                return False
        elif key.startswith("call:"):
            if val.get("status") == "running":
                return False

    if load_interactions(records, status="pending"):
        return False
    if load_pending_directives(records, cid=None, only_queued=True):
        return False

    for cid in conv_ids:
        msgs = load_conversation_messages(records, cid)
        open_refs: set[str] = set()
        for m in msgs:
            if m.get("role") == "assistant":
                for tc in m.get("toolCalls") or ():
                    ref = tc.get("callRef") or tc.get("id")
                    if ref:
                        open_refs.add(ref)
            elif m.get("role") == "tool":
                ref = m.get("callRef") or m.get("callId")
                if ref:
                    open_refs.discard(ref)
        if open_refs:
            return False
    return True


def closed_boundary_index(
    records: dict[str, Any],
    conversation_id: str,
    messages: list[dict[str, Any]],
) -> int:
    """Return the highest exclusive physical message index with zero open tool calls."""
    if not messages:
        return 0
    open_calls: dict[str, int] = {}
    last_closed = 0
    for message in messages:
        idx = message["index"]
        role = message.get("role")
        if role == "assistant":
            tool_calls = message.get("toolCalls") or ()
            for tc in tool_calls:
                cref = tc.get("callRef") or tc.get("id")
                if cref:
                    open_calls[cref] = idx
            if not open_calls:
                last_closed = idx + 1
        elif role == "tool":
            cref = message.get("callRef") or message.get("callId")
            if cref in open_calls:
                open_calls.pop(cref, None)
            if not open_calls:
                last_closed = idx + 1
        else:
            if not open_calls:
                last_closed = idx + 1
    return last_closed
