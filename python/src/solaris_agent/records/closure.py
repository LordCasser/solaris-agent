"""Derive quiescence and closed message boundaries from one orthogonal record snapshot."""

from collections.abc import Mapping
from typing import Any

from .conversation import (
    CONVERSATION_PREFIX,
    SUBTREE_CLOSE_PREFIX,
    SUBTREE_REPARENT_PREFIX,
    load_conversation_messages,
    load_pending_directives,
    parse_message_key,
    parse_pending_directive_key,
    parse_turn_key,
)
from .delegation import DELEGATION_PREFIX, OPEN_DELEGATION_STATUSES
from .interaction import INTERACTION_PREFIX, load_interactions


def point_ready(
    records: Mapping[str, Any],
    *,
    journal: Any = None,
    pending_changes: list[dict[str, Any]] | None = None,
) -> bool:
    """Return True ONLY when the entire session is quiescent with zero open work.

    When backed by a ``Journal`` with ``SecondaryMetaIndex``, evaluates in
    O(working_set + len(pending_changes)) with ZERO historical message/call/turn ``pread``s.

    Checked invariants:
    - Zero active conversations (or paused conversations with running turns).
    - Zero non-empty ``stagedEvents`` on any conversation.
    - Zero running ``conv:*:turn:*`` records.
    - Zero running ``call:*`` records.
    - Zero pending ``interaction:*`` records.
    - Zero queued ``conv:*:pending-directive:*`` records.
    - Zero open (``queued`` or ``running``) ``delegation:*`` records.
    - Zero unpaired ``assistant.toolCalls`` across all conversations.
    """
    eff_journal = journal if journal is not None else getattr(records, "_journal", None)
    if eff_journal is not None and hasattr(eff_journal, "point_ready_fast"):
        return eff_journal.point_ready_fast(pending_changes=pending_changes)

    overlay: dict[str, Any] = {}
    if pending_changes:
        for ch in pending_changes:
            if isinstance(ch, dict) and isinstance(ch.get("id"), str):
                overlay[ch["id"]] = ch.get("value")

    def _get(k: str) -> Any:
        if k in overlay:
            return overlay[k]
        return records.get(k)

    all_keys = set(records.keys())
    all_keys.update(overlay.keys())

    conv_ids: list[str] = []
    for key in all_keys:
        if key.startswith(CONVERSATION_PREFIX):
            val = _get(key)
            if not isinstance(val, dict):
                continue
            if val.get("lifecycle") == "active":
                return False
            if val.get("stagedEvents"):
                return False
            conv_ids.append(val["conversationId"])
        elif ":turn:" in key and parse_turn_key(key) is not None:
            val = _get(key)
            if isinstance(val, dict) and val.get("status") == "running":
                return False
        elif key.startswith("call:"):
            val = _get(key)
            if isinstance(val, dict) and val.get("status") == "running":
                return False
        elif key.startswith(INTERACTION_PREFIX):
            val = _get(key)
            if isinstance(val, dict) and val.get("status") == "pending":
                return False
        elif ":pending-directive:" in key and parse_pending_directive_key(key) is not None:
            val = _get(key)
            if isinstance(val, dict) and val.get("status") == "queued":
                return False
        elif key.startswith(DELEGATION_PREFIX):
            val = _get(key)
            if isinstance(val, dict) and val.get("status") in OPEN_DELEGATION_STATUSES:
                return False
        elif key.startswith(SUBTREE_CLOSE_PREFIX):
            val = _get(key)
            if isinstance(val, dict) and val.get("status") == "closing":
                return False
        elif key.startswith(SUBTREE_REPARENT_PREFIX):
            val = _get(key)
            if isinstance(val, dict) and val.get("status") == "reparenting":
                return False

    for cid in conv_ids:
        prefix = f"conv:{cid}:msg:"
        msg_items: list[tuple[int, dict[str, Any]]] = []
        for key in all_keys:
            if not key.startswith(prefix):
                continue
            parsed = parse_message_key(key)
            if parsed is None or parsed[0] != cid:
                continue
            val = _get(key)
            if isinstance(val, dict):
                msg_items.append((parsed[1], val))
        msg_items.sort(key=lambda pair: pair[0])
        open_refs: set[str] = set()
        for _, m in msg_items:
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
    *,
    compaction_view: dict[str, Any] | None = None,
) -> int:
    """Return the highest exclusive physical message index with zero open tool calls."""
    base_closed = (
        int(compaction_view.get("coveredThroughMsgIndex", -1)) + 1
        if isinstance(compaction_view, dict)
        else 0
    )
    if not messages:
        return max(0, base_closed)
    open_calls: dict[str, int] = {}
    last_closed = max(0, base_closed)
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
                last_closed = max(last_closed, idx + 1)
        elif role == "tool":
            cref = message.get("callRef") or message.get("callId")
            if cref in open_calls:
                open_calls.pop(cref, None)
            if not open_calls:
                last_closed = max(last_closed, idx + 1)
        else:
            if not open_calls:
                last_closed = max(last_closed, idx + 1)
    return last_closed
