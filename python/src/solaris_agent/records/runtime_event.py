"""Native runtime event messages (``role: "event"``) with closed 12-kind taxonomy.

Replaces legacy paired ``synthetic: True`` tool exchanges in Schema v7:
- 9 persistent event kinds may be materialized into ``conv:<cid>:msg:<index>`` or
  staged on ``conversation:<cid>.stagedEvents`` while ``lifecycle in ("active", "paused")``.
- 3 transient-only event kinds exist strictly in outbound FrozenRequest projection
  (never persisted in history or staged via ``SidebandCommit.record_event``).
- Every model-visible field is encoded in ``content`` (plus optional multimodal ``parts``);
  ``meta`` is strictly for secondary indexing / audit and is NEVER rendered to the model.
- Forbidden fields on ``role: "event"``: ``synthetic``, ``toolCalls``, ``callId``,
  ``callRef``, ``name``, ``isError``.
"""

import json
from typing import Any

from ..definitions.profile import DEFAULT_RECALL_SPINE_MAX_BYTES
from ..errors import ServiceError
from ..util.json_copy import clone, sanitize_utf8, utf8_codepoint_prefix
from ..util.time import now
from .conversation import message_change

EVENT_CONVERSATION_CONSULTED = "conversation_consulted"
EVENT_CONVERSATION_INBOX_DELIVERY = "conversation_inbox_delivery"
EVENT_DELEGATION_ASSIGNED = "delegation_assigned"
EVENT_DELEGATION_SETTLED = "delegation_settled"
EVENT_ROUTE_HANDOFF = "route_handoff"
EVENT_TOOL_SCHEDULING_RESULTS = "tool_scheduling_results"
EVENT_STRICT_MODE_NUDGE = "strict_mode_nudge"
EVENT_TASK_BOARD_SETTLE_REMINDER = "task_board_settle_reminder"
EVENT_COMPLETION_SETTLE_FEEDBACK = "completion_settle_feedback"

EVENT_COMPACTED_CONTEXT_ANCHOR = "compacted_context_anchor"
EVENT_TASK_BOARD_NOTICE = "task_board_notice"
EVENT_TOOL_CHANGES_NOTICE = "tool_changes_notice"

PERSISTENT_RUNTIME_EVENT_KINDS: frozenset[str] = frozenset({
    EVENT_CONVERSATION_CONSULTED,
    EVENT_CONVERSATION_INBOX_DELIVERY,
    EVENT_DELEGATION_ASSIGNED,
    EVENT_DELEGATION_SETTLED,
    EVENT_ROUTE_HANDOFF,
    EVENT_TOOL_SCHEDULING_RESULTS,
    EVENT_STRICT_MODE_NUDGE,
    EVENT_TASK_BOARD_SETTLE_REMINDER,
    EVENT_COMPLETION_SETTLE_FEEDBACK,
})

TRANSIENT_RUNTIME_EVENT_KINDS: frozenset[str] = frozenset({
    EVENT_COMPACTED_CONTEXT_ANCHOR,
    EVENT_TASK_BOARD_NOTICE,
    EVENT_TOOL_CHANGES_NOTICE,
})

RUNTIME_EVENT_KINDS: frozenset[str] = PERSISTENT_RUNTIME_EVENT_KINDS | TRANSIENT_RUNTIME_EVENT_KINDS

FORBIDDEN_EVENT_FIELDS: frozenset[str] = frozenset({
    "synthetic",
    "toolCalls",
    "callId",
    "callRef",
    "name",
    "isError",
})

ROUTE_HANDOFF_CONTENT = (
    "Model route changed. Continue only the latest authorized unfinished task from the "
    "retained conversation and completed tool results. This handoff is not a new user "
    "request or permission; do not repeat completed tools merely because the route changed."
)


def _compact_json(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


_PUBLIC_RECORD_EVENT_KEYS: frozenset[str] = frozenset({"event", "content", "meta", "parts"})
_STAGED_EVENT_KEYS: frozenset[str] = frozenset({"event", "content", "meta", "parts", "createdAt"})


def validate_persistent_runtime_event(
    spec: Any,
    *,
    allow_created_at: bool = True,
) -> dict[str, Any]:
    """Validate and normalize one persistent ``StagedEvent`` / ``record_event`` spec.

    Rejects unknown or transient-only event kinds, non-string content, invalid
    meta/parts, unknown fields (including host-supplied ``createdAt`` when
    ``allow_created_at=False``), or any forbidden legacy tool/synthetic fields
    with ``400 invalid-input``.
    """
    if not isinstance(spec, dict):
        raise ServiceError("invalid-input", 400, {"field": "event"})
    for bad in FORBIDDEN_EVENT_FIELDS:
        if bad in spec:
            raise ServiceError("invalid-input", 400, {"field": bad, "reason": "forbidden-event-field"})
    allowed_keys = _STAGED_EVENT_KEYS if allow_created_at else _PUBLIC_RECORD_EVENT_KEYS
    extra = sorted(k for k in spec if k not in allowed_keys)
    if extra:
        raise ServiceError(
            "invalid-input",
            400,
            {"field": extra[0], "unknownFields": extra},
        )
    event_name = spec.get("event")
    if not isinstance(event_name, str) or event_name not in PERSISTENT_RUNTIME_EVENT_KINDS:
        raise ServiceError(
            "invalid-input",
            400,
            {"field": "event", "event": event_name, "reason": "unsupported-persistent-event"},
        )
    content = spec.get("content")
    if not isinstance(content, str):
        raise ServiceError("invalid-input", 400, {"field": "content"})

    out: dict[str, Any] = {
        "event": event_name,
        "content": content,
        "createdAt": (
            spec["createdAt"]
            if allow_created_at and isinstance(spec.get("createdAt"), str) and spec["createdAt"]
            else now()
        ),
    }
    parts = spec.get("parts")
    if parts is not None:
        if not isinstance(parts, list):
            raise ServiceError("invalid-input", 400, {"field": "parts"})
        if parts:
            out["parts"] = clone(parts)
    meta = spec.get("meta")
    if meta is not None:
        if not isinstance(meta, dict):
            raise ServiceError("invalid-input", 400, {"field": "meta"})
        if meta:
            out["meta"] = clone(meta)
    return out


def build_staged_event(
    *,
    event: str,
    content: str | dict[str, Any],
    parts: list[dict[str, Any]] | None = None,
    meta: dict[str, Any] | None = None,
    created_at: str | None = None,
) -> dict[str, Any]:
    """Construct one validated persistent runtime event payload for staging or materialization."""
    content_str = content if isinstance(content, str) else _compact_json(content)
    spec: dict[str, Any] = {
        "event": event,
        "content": content_str,
        "createdAt": created_at or now(),
    }
    if parts:
        spec["parts"] = clone(parts)
    if meta:
        spec["meta"] = clone(meta)
    return validate_persistent_runtime_event(spec)


def materialize_runtime_event(
    event_spec: dict[str, Any],
    *,
    index: int,
    turn_id: str | None = None,
    request_id: str | None = None,
) -> dict[str, Any]:
    """Convert one staged/persistent event spec into a durable ``role: 'event'`` MessageRecord."""
    norm = validate_persistent_runtime_event(event_spec)
    msg: dict[str, Any] = {
        "index": index,
        "role": "event",
        "event": norm["event"],
        "content": norm["content"],
        "createdAt": norm["createdAt"],
    }
    if norm.get("parts"):
        msg["parts"] = norm["parts"]
    if norm.get("meta"):
        msg["meta"] = norm["meta"]
    if isinstance(turn_id, str) and turn_id:
        msg["turnId"] = turn_id
    if isinstance(request_id, str) and request_id:
        msg["requestId"] = request_id
    return msg


def materialize_staged_events_locked(
    cid: str,
    staged_events: list[dict[str, Any]],
    *,
    start_index: int,
    turn_id: str | None = None,
    request_id: str | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """Materialize every staged event into durable ``role: 'event'`` messages starting at ``start_index``."""
    if not staged_events:
        return [], start_index
    changes: list[dict[str, Any]] = []
    cursor = start_index
    for ev in staged_events:
        msg = materialize_runtime_event(
            ev,
            index=cursor,
            turn_id=turn_id,
            request_id=request_id,
        )
        changes.append(message_change(cid, msg))
        cursor += 1
    return changes, cursor


def build_transient_event(
    *,
    event: str,
    content: str,
    parts: list[dict[str, Any]] | None = None,
    meta: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Construct one transient wire-ready ``role: 'event'`` message (never persisted)."""
    if event not in RUNTIME_EVENT_KINDS:
        raise ServiceError("invalid-input", 400, {"field": "event", "event": event})
    msg: dict[str, Any] = {
        "role": "event",
        "event": event,
        "content": content,
    }
    if parts:
        msg["parts"] = clone(parts)
    if meta:
        msg["meta"] = clone(meta)
    return msg


def xml_escape_text(s: str) -> str:
    """Escape XML dynamic text nodes (``&``, ``<``, ``>``)."""
    return sanitize_utf8(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def xml_escape_attr(s: str) -> str:
    """Escape XML attribute values (``&``, ``<``, ``>``, ``\"``)."""
    return (
        sanitize_utf8(s)
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def collapse_ascii_ws(s: str) -> str:
    """Collapse runs of ASCII whitespace (space, tab, LF, VT, FF, CR) to single spaces and trim."""
    out: list[str] = []
    in_ws = False
    for ch in s:
        if ch in (" ", "\t", "\n", "\v", "\f", "\r"):
            if out and not in_ws:
                out.append(" ")
                in_ws = True
        else:
            out.append(ch)
            in_ws = False
    if out and out[-1] == " ":
        out.pop()
    return "".join(out)


def truncate_utf8_with_ellipsis(s: str, max_bytes: int) -> str:
    """UTF-8 codepoint-safe prefix truncation with ``...`` suffix (strictly ``<= max_bytes`` bytes)."""
    clean = sanitize_utf8(s)
    if max_bytes <= 0 or not clean:
        return ""
    if len(clean.encode("utf-8")) <= max_bytes:
        return clean
    if max_bytes <= 3:
        return utf8_codepoint_prefix(clean, max_bytes)
    return utf8_codepoint_prefix(clean, max_bytes - 3) + "..."


def _message_display_text(msg: dict[str, Any]) -> str:
    content = msg.get("content")
    if isinstance(content, str) and content:
        return content
    parts = msg.get("parts")
    if isinstance(parts, list) and parts:
        texts = [
            p["text"]
            for p in parts
            if isinstance(p, dict) and p.get("type") == "text" and isinstance(p.get("text"), str) and p["text"]
        ]
        if texts:
            return "\n".join(texts)
        if any(isinstance(p, dict) and p.get("type") == "image" for p in parts):
            return "[image]"
    return ""


def _render_spine_line(uid: str, u_msgs: list[dict[str, Any]]) -> str:
    first = u_msgs[0]
    role = first.get("role")
    esc_uid = xml_escape_text(uid)

    if len(u_msgs) == 1 and role == "user":
        text = truncate_utf8_with_ellipsis(collapse_ascii_ws(_message_display_text(first)), 96)
        return f'{esc_uid} [user] "{xml_escape_text(text)}"'

    if len(u_msgs) == 1 and role == "event":
        ev_name = str(first.get("event") or "runtime_event")
        raw_text = collapse_ascii_ws(_message_display_text(first))
        if raw_text:
            trunc72 = truncate_utf8_with_ellipsis(raw_text, 72)
            return f'{esc_uid} [event:{xml_escape_text(ev_name)}] "{xml_escape_text(trunc72)}"'
        return f"{esc_uid} [event:{xml_escape_text(ev_name)}]"

    if role == "assistant" and first.get("toolCalls"):
        err_by_ref: dict[str, bool] = {}
        err_by_id: dict[str, bool] = {}
        for rm in u_msgs[1:]:
            if rm.get("role") == "tool":
                is_err = bool(rm.get("isError", False))
                cref = rm.get("callRef")
                cid = rm.get("callId")
                if isinstance(cref, str) and cref:
                    err_by_ref[cref] = is_err
                if isinstance(cid, str) and cid:
                    err_by_id[cid] = is_err

        sigs: list[str] = []
        for tc in first["toolCalls"]:
            if not isinstance(tc, dict):
                continue
            tname = str(tc.get("name") or "tool")
            cref = tc.get("callRef")
            cid = tc.get("id")
            failed = False
            if isinstance(cref, str) and cref in err_by_ref:
                failed = err_by_ref[cref]
            elif isinstance(cid, str) and cid in err_by_id:
                failed = err_by_id[cid]
            sigs.append(f"{tname}(err)" if failed else tname)

        collapsed: list[str] = []
        i = 0
        while i < len(sigs):
            sig = sigs[i]
            j = i + 1
            while j < len(sigs) and sigs[j] == sig:
                j += 1
            count = j - i
            collapsed.append(f"{sig}x{count}" if count > 1 else sig)
            i = j

        tools_str = truncate_utf8_with_ellipsis(", ".join(collapsed), 80)
        lead_raw = collapse_ascii_ws(str(first.get("content") or ""))
        if lead_raw:
            lead = truncate_utf8_with_ellipsis(lead_raw, 48)
            return f'{esc_uid} [tools: {xml_escape_text(tools_str)}] "{xml_escape_text(lead)}"'
        return f"{esc_uid} [tools: {xml_escape_text(tools_str)}]"

    if role == "assistant":
        text = truncate_utf8_with_ellipsis(collapse_ascii_ws(_message_display_text(first)), 96)
        return f'{esc_uid} [assistant] "{xml_escape_text(text)}"'

    text = truncate_utf8_with_ellipsis(collapse_ascii_ws(_message_display_text(first)), 96)
    return f'{esc_uid} [{xml_escape_text(str(role or "msg"))}] "{xml_escape_text(text)}"'


def _build_spine_block(lines: list[str], effective_spine_bytes: int) -> str | None:
    if not lines or effective_spine_bytes < 160:
        return None
    n = len(lines)
    open_tag = f'<unit_spine count="{n}">'
    close_tag = "</unit_spine>"

    full_block = f"{open_tag}\n" + "\n".join(lines) + f"\n{close_tag}\n"
    if len(full_block.encode("utf-8")) <= effective_spine_bytes:
        return full_block

    head: list[str] = []
    tail_rev: list[str] = []

    def _omission_line(omitted: int) -> str:
        return f"... ({omitted} units omitted; use recall_context({{ query }}) to search) ..."

    def _candidate_fits(cand_head: list[str], cand_tail_rev: list[str]) -> bool:
        omitted = n - len(cand_head) - len(cand_tail_rev)
        if omitted <= 0:
            return False
        body_lines = [*cand_head, _omission_line(omitted), *reversed(cand_tail_rev)]
        block = f"{open_tag}\n" + "\n".join(body_lines) + f"\n{close_tag}\n"
        return len(block.encode("utf-8")) <= effective_spine_bytes

    while len(head) + len(tail_rev) + 1 < n:
        pick_tail = len(tail_rev) * 2 <= len(head) * 3
        first_side = "tail" if pick_tail else "head"
        second_side = "head" if pick_tail else "tail"
        added = False
        for side in (first_side, second_side):
            if side == "tail":
                next_line = lines[n - 1 - len(tail_rev)]
                cand_tail = [*tail_rev, next_line]
                if _candidate_fits(head, cand_tail):
                    tail_rev = cand_tail
                    added = True
                    break
            else:
                next_line = lines[len(head)]
                cand_head = [*head, next_line]
                if _candidate_fits(cand_head, tail_rev):
                    head = cand_head
                    added = True
                    break
        if not added:
            break

    if not head and not tail_rev:
        return None

    omitted = n - len(head) - len(tail_rev)
    body_lines = [*head, _omission_line(omitted), *reversed(tail_rev)]
    block = f"{open_tag}\n" + "\n".join(body_lines) + f"\n{close_tag}\n"
    if len(block.encode("utf-8")) > effective_spine_bytes:
        return None
    return block


def format_compacted_context_anchor(
    entry: dict[str, Any],
    raw_messages: list[dict[str, Any]] | dict[int, dict[str, Any]] | None = None,
    *,
    spine_max_bytes: int = DEFAULT_RECALL_SPINE_MAX_BYTES,
) -> str:
    """Render deterministic XML-escaped ``<compacted_context>`` anchor with proportionally capped ``<unit_spine>``."""
    summary_id = str(entry["summaryId"])
    start_unit_id = str(entry["startUnitId"])
    end_unit_id = str(entry["endUnitId"])
    start_msg_index = int(entry["startMsgIndex"])
    end_msg_index = int(entry["endMsgIndex"])
    summary = str(entry.get("summary") or "")
    preserved_refs = [str(r) for r in (entry.get("preservedRefs") or ()) if isinstance(r, str) and r]

    header = (
        f'<compacted_context unit="{xml_escape_attr(summary_id)}" '
        f'units="{xml_escape_attr(start_unit_id)}..{xml_escape_attr(end_unit_id)}" '
        f'messages="{start_msg_index}..{end_msg_index}" '
        f'scope="replaced_history_only">'
    )
    summary_block = f"<summary>\n{xml_escape_text(summary)}\n</summary>"
    refs_line = (
        f"<preserved_refs>{xml_escape_text(', '.join(preserved_refs))}</preserved_refs>"
        if preserved_refs
        else None
    )
    footer = (
        "Use recall_context({ query }) to search compacted history, "
        "or recall_context({ startUnitId, endUnitId? }) to inspect specific units.\n"
        "</compacted_context>"
    )

    prefix_parts = [header, summary_block]
    if refs_line is not None:
        prefix_parts.append(refs_line)
    prefix_text = "\n".join(prefix_parts)
    base_anchor = f"{prefix_text}\n{footer}"

    if spine_max_bytes <= 0 or not raw_messages:
        return base_anchor

    if isinstance(raw_messages, dict):
        msg_by_index = raw_messages
    else:
        msg_by_index = {m["index"]: m for m in raw_messages if isinstance(m, dict) and "index" in m}

    raw_slice = [
        msg_by_index[idx]
        for idx in range(start_msg_index, end_msg_index + 1)
        if idx in msg_by_index
    ]
    if not raw_slice:
        return base_anchor

    replaced_raw_bytes = len(
        json.dumps(raw_slice, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    )
    base_anchor_bytes = len(base_anchor.encode("utf-8"))
    effective_spine_bytes = min(
        spine_max_bytes,
        int(max(0, replaced_raw_bytes - base_anchor_bytes) * 30 // 100),
    )
    if effective_spine_bytes < 160:
        return base_anchor

    unit_ranges = entry.get("unitRanges") or ()
    lines: list[str] = []
    if isinstance(unit_ranges, list):
        for ur in unit_ranges:
            if not isinstance(ur, dict):
                continue
            uid = ur.get("unitId")
            s_idx = ur.get("startMsgIndex")
            e_idx = ur.get("endMsgIndex")
            if not isinstance(uid, str) or type(s_idx) is not int or type(e_idx) is not int:
                continue
            u_msgs = [msg_by_index[idx] for idx in range(s_idx, e_idx + 1) if idx in msg_by_index]
            if not u_msgs:
                continue
            lines.append(_render_spine_line(uid, u_msgs))

    spine_block = _build_spine_block(lines, effective_spine_bytes)
    if spine_block is None:
        return base_anchor
    return f"{prefix_text}\n{spine_block}{footer}"


def build_compaction_anchor_event(
    entry: dict[str, Any],
    raw_messages: list[dict[str, Any]] | dict[int, dict[str, Any]] | None = None,
    *,
    spine_max_bytes: int = DEFAULT_RECALL_SPINE_MAX_BYTES,
) -> dict[str, Any]:
    """Build a single transient ``role: 'event'`` compaction anchor with XML ``<compacted_context>`` and ``<unit_spine>``."""
    content = format_compacted_context_anchor(
        entry,
        raw_messages,
        spine_max_bytes=spine_max_bytes,
    )
    return build_transient_event(
        event=EVENT_COMPACTED_CONTEXT_ANCHOR,
        content=content,
        meta={
            "summaryId": str(entry["summaryId"]),
            "scope": "replaced_history_only",
            "startUnitId": str(entry["startUnitId"]),
            "endUnitId": str(entry["endUnitId"]),
            "startMsgIndex": int(entry["startMsgIndex"]),
            "endMsgIndex": int(entry["endMsgIndex"]),
        },
    )


def build_conversation_consulted_event(
    *,
    from_conversation_id: str,
    answered_by: str,
    question: str,
    answer: str,
    created_at: str | None = None,
) -> dict[str, Any]:
    """Build a persistent ``conversation_consulted`` event for non-closed ``conversation_ask`` targets."""
    return build_staged_event(
        event=EVENT_CONVERSATION_CONSULTED,
        content={
            "fromConversationId": from_conversation_id,
            "answeredBy": answered_by,
            "question": question,
            "answer": answer,
        },
        meta={"fromConversationId": from_conversation_id},
        created_at=created_at,
    )


def build_delegation_assigned_event(
    *,
    delegation_ref: str,
    from_conversation_id: str,
    from_turn_id: str | None = None,
    prompt: str,
    artifact_refs: list[str] | None = None,
    created_at: str | None = None,
) -> dict[str, Any]:
    """Build a persistent ``delegation_assigned`` event for the target's dedicated Turn."""
    payload: dict[str, Any] = {
        "delegationRef": delegation_ref,
        "fromConversationId": from_conversation_id,
        "prompt": prompt,
    }
    if artifact_refs:
        payload["artifactRefs"] = list(artifact_refs)
    meta: dict[str, Any] = {
        "delegationRef": delegation_ref,
        "fromConversationId": from_conversation_id,
    }
    if isinstance(from_turn_id, str) and from_turn_id:
        meta["fromTurnId"] = from_turn_id
    if artifact_refs:
        meta["artifactRefs"] = list(artifact_refs)
    return build_staged_event(
        event=EVENT_DELEGATION_ASSIGNED,
        content=payload,
        meta=meta,
        created_at=created_at,
    )


def build_delegation_settled_event(
    *,
    delegation: dict[str, Any],
    created_at: str | None = None,
) -> dict[str, Any]:
    """Build a persistent ``delegation_settled`` event delivered into the initiator's BoundaryCommit."""
    dref = delegation["delegationRef"]
    target_cid = delegation["targetConversationId"]
    target_tid = delegation.get("targetTurnId")
    status = delegation["status"]
    outcome = delegation.get("outcome") if isinstance(delegation.get("outcome"), dict) else {}
    pause_reason = delegation.get("pauseReason")
    if pause_reason is None and isinstance(outcome.get("pauseReason"), str):
        pause_reason = outcome["pauseReason"]

    payload: dict[str, Any] = {
        "delegationRef": dref,
        "targetConversationId": target_cid,
        "targetTurnId": target_tid,
        "status": status,
    }
    if isinstance(outcome.get("summary"), str):
        payload["summary"] = outcome["summary"]
    if "output" in outcome:
        payload["output"] = clone(outcome["output"])
    if outcome.get("error") is not None:
        payload["error"] = clone(outcome["error"])
    if pause_reason is not None:
        payload["pauseReason"] = pause_reason

    meta: dict[str, Any] = {
        "delegationRef": dref,
        "targetConversationId": target_cid,
        "targetTurnId": target_tid,
        "status": status,
    }
    if pause_reason is not None:
        meta["pauseReason"] = pause_reason

    return build_staged_event(
        event=EVENT_DELEGATION_SETTLED,
        content=payload,
        meta=meta,
        created_at=created_at,
    )


def build_route_handoff_event(
    *,
    from_model: str,
    to_model: str,
    created_at: str | None = None,
) -> dict[str, Any]:
    """Build one non-authorizing persistent ``route_handoff`` boundary event."""
    return build_staged_event(
        event=EVENT_ROUTE_HANDOFF,
        content={
            "fromModel": from_model,
            "toModel": to_model,
            "message": ROUTE_HANDOFF_CONTENT,
        },
        meta={"fromModel": from_model, "toModel": to_model},
        created_at=created_at,
    )


def build_strict_mode_nudge_event(
    *,
    message: str,
    created_at: str | None = None,
) -> dict[str, Any]:
    """Build a persistent ``strict_mode_nudge`` event when strict mode requires ``submit_turn_output``."""
    return build_staged_event(
        event=EVENT_STRICT_MODE_NUDGE,
        content={"code": "output-required", "message": message},
        created_at=created_at,
    )


def build_task_board_settle_reminder_event(
    *,
    rev: int,
    in_progress_ids: list[str],
    created_at: str | None = None,
) -> dict[str, Any]:
    """Build a persistent ``task_board_settle_reminder`` event when ``requireCleanOnSettle`` fires."""
    return build_staged_event(
        event=EVENT_TASK_BOARD_SETTLE_REMINDER,
        content={
            "code": "task-board-in-progress",
            "rev": rev,
            "inProgressIds": list(in_progress_ids),
            "message": (
                f"Cannot settle turn while task_board still has in_progress item(s) "
                f"({', '.join(in_progress_ids)}). Call task_board({{ action: \"update\", items: [...] }}) "
                f"to mark completed tasks \"done\" (or \"blocked\" / \"skipped\") before concluding."
            ),
        },
        meta={"rev": rev},
        created_at=created_at,
    )


def build_settle_feedback_event(
    *,
    feedback: str,
    bounce_count: int,
    max_bounces: int,
    preset: str | None = None,
    created_at: str | None = None,
) -> dict[str, Any]:
    """Build a persistent ``completion_settle_feedback`` event with unified JSON contract."""
    payload: dict[str, Any] = {
        "action": "continue",
        "feedback": feedback,
        "bounceCount": bounce_count,
        "maxBounces": max_bounces,
    }
    meta: dict[str, Any] = {
        "bounceCount": bounce_count,
        "maxBounces": max_bounces,
    }
    if isinstance(preset, str) and preset.strip():
        payload["preset"] = preset.strip()
        meta["preset"] = preset.strip()
    return build_staged_event(
        event=EVENT_COMPLETION_SETTLE_FEEDBACK,
        content=payload,
        meta=meta,
        created_at=created_at,
    )
