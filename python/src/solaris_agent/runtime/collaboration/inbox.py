"""Durable cross-conversation inbox storage and native runtime event delivery helpers (Layer 4)."""

from typing import Any

from ...records.conversation import inbox_change, parse_inbox_key
from ...records.runtime_event import EVENT_CONVERSATION_INBOX_DELIVERY, build_staged_event
from ...util.ids import new_ref
from ...util.time import now


def load_queued_inbox(records: dict[str, Any], cid: str) -> list[dict[str, Any]]:
    """Return undelivered inbox messages for ``cid`` in FIFO arrival order."""
    journal = getattr(records, "_journal", None)
    sec = getattr(journal, "secondary_meta", None) if journal is not None else None
    if sec is not None:
        imap = sec.active_inboxes.get(cid)
        if not imap:
            return []
        items: list[dict[str, Any]] = []
        for key, (_seq, meta) in imap.items():
            if meta.get("status") != "queued":
                continue
            val = records.get(key)
            if isinstance(val, dict) and val.get("status") == "queued":
                items.append(val)
        items.sort(key=lambda m: (m.get("createdAt", ""), m.get("messageId", "")))
        return items

    prefix = f"conv:{cid}:inbox:"
    items = []
    for key in records:
        if not key.startswith(prefix):
            continue
        parsed = parse_inbox_key(key)
        if parsed is None or parsed[0] != cid:
            continue
        val = records.get(key)
        if isinstance(val, dict) and val.get("status") == "queued":
            items.append(val)
    items.sort(key=lambda m: (m.get("createdAt", ""), m.get("messageId", "")))
    return items


def build_inbox_record(
    *,
    sender_id: str,
    target_id: str,
    content: str,
    auto_wake: bool = True,
    artifact_refs: list[str] | None = None,
    artifact_producers: dict[str, str] | None = None,
    call_ref: str | None = None,
) -> dict[str, Any]:
    msg_id = new_ref()
    rec: dict[str, Any] = {
        "messageId": msg_id,
        "senderId": sender_id,
        "targetId": target_id,
        "content": content,
        "wake": "if_active" if auto_wake is False else "always",
        "status": "queued",
        "createdAt": now(),
    }
    if artifact_refs:
        rec["artifactRefs"] = list(artifact_refs)
    if artifact_producers:
        rec["artifactProducers"] = dict(artifact_producers)
    if call_ref:
        rec["callRef"] = call_ref
    return rec


def claim_inbox_changes_and_events(
    records: dict[str, Any],
    cid: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Mark all queued inbox messages as ``delivered`` and produce native ``conversation_inbox_delivery`` events."""
    queued = load_queued_inbox(records, cid)
    if not queued:
        return [], []
    changes: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    stamp = now()
    for item in queued:
        delivered = {**item, "status": "delivered", "deliveredAt": stamp}
        changes.append(inbox_change(cid, delivered))
        coalesce_count = int(item.get("coalesceCount", 1))
        if item.get("kind") == "event" or ("source" in item and "senderId" not in item):
            payload: dict[str, Any] = {
                "messageId": item["messageId"],
                "source": item["source"],
                "content": item["content"],
                "coalesceCount": coalesce_count,
            }
            if "data" in item:
                payload["data"] = item["data"]
            if "coalesceKey" in item:
                payload["coalesceKey"] = item["coalesceKey"]
            if item.get("artifactRefs"):
                payload["artifactRefs"] = list(item["artifactRefs"])
            meta: dict[str, Any] = {
                "messageId": item["messageId"],
                "source": item["source"],
            }
            if "coalesceKey" in item:
                meta["coalesceKey"] = item["coalesceKey"]
        else:
            payload = {
                "fromConversationId": item["senderId"],
                "source": item.get("source", "conversation"),
                "messageId": item["messageId"],
                "content": item["content"],
                "coalesceCount": coalesce_count,
            }
            if item.get("artifactRefs"):
                payload["artifactRefs"] = list(item["artifactRefs"])
            meta = {
                "messageId": item["messageId"],
                "fromConversationId": item["senderId"],
                "source": item.get("source", "conversation"),
            }
        events.append(
            build_staged_event(
                event=EVENT_CONVERSATION_INBOX_DELIVERY,
                content=payload,
                meta=meta,
                created_at=stamp,
            )
        )
    return changes, events
