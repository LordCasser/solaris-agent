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

from ..errors import ServiceError
from ..util.json_copy import clone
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


def build_compaction_anchor_event(
    *,
    summary_id: str,
    start_unit_id: str,
    end_unit_id: str,
    summary: str,
    preserved_refs: list[str] | tuple[str, ...] = (),
    covered_unit_ids: list[str] | tuple[str, ...] = (),
) -> dict[str, Any]:
    """Build a single transient ``role: 'event'`` compaction anchor with ``scope: 'replaced_history_only'``."""
    payload = {
        "summaryId": summary_id,
        "scope": "replaced_history_only",
        "startUnitId": start_unit_id,
        "endUnitId": end_unit_id,
        "coveredRange": f"{start_unit_id}..{end_unit_id}",
        "coveredUnits": list(covered_unit_ids),
        "preservedRefs": list(preserved_refs),
        "summary": summary,
        "recallHint": (
            f"Call recall_context with startUnitId='{start_unit_id}' "
            f"and endUnitId='{end_unit_id}' to recover verbatim details."
        ),
    }
    return build_transient_event(
        event=EVENT_COMPACTED_CONTEXT_ANCHOR,
        content=_compact_json(payload),
        meta={
            "summaryId": summary_id,
            "scope": "replaced_history_only",
            "startUnitId": start_unit_id,
            "endUnitId": end_unit_id,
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
