"""Persistent HITL InteractionRecord keys, validation, and journal change builders."""

from typing import Any

from ..errors import ServiceError

INTERACTION_PREFIX = "interaction:"
INTERACTION_KINDS = ("ask_user", "tool_approval")
INTERACTION_STATUSES = ("pending", "resolved", "expired", "cancelled")


def interaction_key(interaction_id: str) -> str:
    return f"{INTERACTION_PREFIX}{interaction_id}"


def interaction_change(record: dict[str, Any]) -> dict[str, Any]:
    return {"id": interaction_key(record["interactionId"]), "value": record}


def parse_interaction_record(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ServiceError("corrupt-session", 503)
    for field in ("interactionId", "sessionId", "conversationId", "turnId", "callRef", "createdAt", "expiresAt"):
        if not isinstance(value.get(field), str) or not value[field]:
            raise ServiceError("corrupt-session", 503)
    if value.get("kind") not in INTERACTION_KINDS:
        raise ServiceError("corrupt-session", 503)
    if value.get("status") not in INTERACTION_STATUSES:
        raise ServiceError("corrupt-session", 503)
    if not isinstance(value.get("payload"), dict):
        raise ServiceError("corrupt-session", 503)
    return value


def load_interactions(
    records: dict[str, Any],
    *,
    conversation_id: str | None = None,
    status: str | None = None,
) -> list[dict[str, Any]]:
    """Return persisted InteractionRecords filtered and sorted by creation time."""
    journal = getattr(records, "_journal", None)
    if (
        status == "pending"
        and journal is not None
        and hasattr(journal, "iter_pending_interaction_keys")
    ):
        out: list[dict[str, Any]] = []
        for key in journal.iter_pending_interaction_keys(conversation_id):
            value = records.get(key)
            if not isinstance(value, dict):
                continue
            rec = parse_interaction_record(value)
            if conversation_id is not None and rec["conversationId"] != conversation_id:
                continue
            if rec["status"] != "pending":
                continue
            out.append(rec)
        out.sort(key=lambda r: (r["createdAt"], r["interactionId"]))
        return out

    out = []
    for key in records:
        if not key.startswith(INTERACTION_PREFIX):
            continue
        value = records.get(key)
        if not isinstance(value, dict):
            continue
        rec = parse_interaction_record(value)
        if conversation_id is not None and rec["conversationId"] != conversation_id:
            continue
        if status is not None and rec["status"] != status:
            continue
        out.append(rec)
    out.sort(key=lambda r: (r["createdAt"], r["interactionId"]))
    return out
