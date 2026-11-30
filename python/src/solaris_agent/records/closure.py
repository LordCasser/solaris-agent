"""Derive closed answer steps from one fixed, ordered orthogonal record snapshot."""

from typing import Any

from ..errors import ServiceError
from .conversation import (
    CONVERSATION_PREFIX,
    load_conversation_messages,
    load_pending_directives,
    message_key,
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


def closed_step_ends(
    records: dict[str, Any],
    conversation_id: str,
    messages: list[dict[str, Any]],
) -> tuple[int, ...]:
    """Return physical exclusive ends before the first open assistant step."""
    answers, pending = _answer_owners(records, conversation_id, messages)
    ends, unpaired = _receipt_ends(messages)
    closed: list[int] = []
    for message in messages:
        if message["role"] != "assistant":
            continue
        index = message["index"]
        if message.get("synthetic") is True:
            if index in unpaired:
                return tuple(end for end in closed if end <= index)
            closed.append(ends[index])
            continue
        family = answers.get(index)
        if family is None or family in pending or index in unpaired:
            return tuple(end for end in closed if end <= index)
        closed.append(ends[index])
    return tuple(closed)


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


def _answer_owners(
    records: dict[str, Any],
    conversation_id: str,
    messages: list[dict[str, Any]],
) -> tuple[dict[int, str | None], set[str]]:
    assistants = {
        message_key(conversation_id, m["index"]): m
        for m in messages
        if m.get("role") == "assistant" and not m.get("synthetic")
    }
    latest: dict[str, str] = {}
    families: dict[str, str] = {}
    answers: dict[int, str | None] = {}
    pending: set[str] = set()
    for key, value in records.items():
        if not isinstance(value, dict):
            continue
        if key.startswith("request:"):
            if value.get("purpose") not in ("turn", "answer"):
                continue
            owner = value.get("owner")
            if not isinstance(owner, dict) or owner.get("conversationId") != conversation_id:
                continue
            ref = key[len("request:"):]
            family = value.get("replaces", ref)
            families[ref] = family
            turn_id = owner.get("turnId")
            if isinstance(turn_id, str):
                latest[turn_id] = family
        elif key.startswith("attempt:"):
            if value.get("status") == "pending":
                pending.add(key[len("attempt:"):].rsplit(":", 1)[0])
        elif key in assistants:
            msg = assistants[key]
            resp_ref = msg.get("responseRef")
            if isinstance(resp_ref, str) and resp_ref in families:
                answers[msg["index"]] = families[resp_ref]
            else:
                turn_id = msg.get("turnId")
                answers[msg["index"]] = latest.get(turn_id) if isinstance(turn_id, str) else None
    return answers, {families.get(ref, ref) for ref in pending}


def _receipt_ends(messages: list[dict[str, Any]]) -> tuple[dict[int, int], set[int]]:
    ends: dict[int, int] = {}
    calls: dict[str, tuple[str | None, str, int]] = {}
    for message in messages:
        if message["role"] == "assistant":
            index = message["index"]
            ends[index] = index + 1
            for call in message.get("toolCalls") or ():
                ref = call.get("callRef") or call.get("id")
                if not ref or ref in calls:
                    raise ServiceError("corrupt-session", 503)
                calls[ref] = (message.get("turnId"), call["id"], index)
        elif message["role"] == "tool":
            ref = message.get("callRef") or message.get("callId")
            declaration = calls.pop(ref, None) if ref else None
            if declaration is None or declaration[1] != message.get("callId"):
                raise ServiceError("corrupt-session", 503)
            ends[declaration[2]] = message["index"] + 1
    return ends, {decl[2] for decl in calls.values()}
