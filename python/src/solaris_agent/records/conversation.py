"""Orthogonal Conversation, Turn, Message, PendingDirective, Inbox, and SessionMeta records.

All keys follow the cross-language orthogonal namespace:
  - ``session:meta``
  - ``conversation:<cid>``
  - ``conv:<cid>:msg:<index>``
  - ``conv:<cid>:turn:<turnId>``
  - ``conv:<cid>:compaction``
  - ``conv:<cid>:inbox:<msgId>``
  - ``conv:<cid>:pending-directive:<requestId>``
  - ``directive:<cid>:<requestId>``
"""

import json
import re
from typing import Any

from ..errors import ServiceError
from ..util.json_copy import clone

SESSION_META_KEY = "session:meta"
CONVERSATION_PREFIX = "conversation:"
DIRECTIVE_PREFIX = "directive:"
POST_EVENT_PREFIX = "post-event:"
MAX_CONVERSATION_METADATA_BYTES = 16_384

_MSG_KEY_RE = re.compile(r"^conv:([^:]+):msg:(\d+)$")
_TURN_KEY_RE = re.compile(r"^conv:([^:]+):turn:([^:]+)$")
_INBOX_KEY_RE = re.compile(r"^conv:([^:]+):inbox:([^:]+)$")
_COMPACTION_KEY_RE = re.compile(r"^conv:([^:]+):compaction$")
_PENDING_DIRECTIVE_KEY_RE = re.compile(r"^conv:([^:]+):pending-directive:(.+)$")


def conversation_key(cid: str) -> str:
    return f"{CONVERSATION_PREFIX}{cid}"


def message_key(cid: str, index: int) -> str:
    return f"conv:{cid}:msg:{index}"


def turn_key(cid: str, turn_id: str) -> str:
    return f"conv:{cid}:turn:{turn_id}"


def compaction_key(cid: str) -> str:
    return f"conv:{cid}:compaction"


def inbox_key(cid: str, message_id: str) -> str:
    return f"conv:{cid}:inbox:{message_id}"


def pending_directive_key(cid: str, request_id: str) -> str:
    return f"conv:{cid}:pending-directive:{request_id}"


def directive_key(cid: str, request_id: str) -> str:
    return f"{DIRECTIVE_PREFIX}{cid}:{request_id}"


def post_event_key(cid: str, request_id: str) -> str:
    return f"{POST_EVENT_PREFIX}{cid}:{request_id}"


def validate_conversation_metadata(metadata: Any) -> dict[str, Any] | None:
    """Validate optional conversation metadata object (<= 16 KiB UTF-8 JSON)."""
    if metadata is None:
        return None
    if not isinstance(metadata, dict):
        raise ServiceError("invalid-input", 400, {"field": "metadata"})
    try:
        encoded = json.dumps(metadata, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    except (TypeError, ValueError):
        raise ServiceError("invalid-input", 400, {"field": "metadata"}) from None
    if len(encoded.encode("utf-8")) > MAX_CONVERSATION_METADATA_BYTES:
        raise ServiceError("invalid-input", 400, {"field": "metadata", "maxBytes": MAX_CONVERSATION_METADATA_BYTES})
    return clone(metadata)


def parse_message_key(key: str) -> tuple[str, int] | None:
    match = _MSG_KEY_RE.fullmatch(key)
    if match is None:
        return None
    return match.group(1), int(match.group(2))


def parse_turn_key(key: str) -> tuple[str, str] | None:
    match = _TURN_KEY_RE.fullmatch(key)
    if match is None:
        return None
    return match.group(1), match.group(2)


def parse_inbox_key(key: str) -> tuple[str, str] | None:
    match = _INBOX_KEY_RE.fullmatch(key)
    if match is None:
        return None
    return match.group(1), match.group(2)


def parse_compaction_key(key: str) -> str | None:
    match = _COMPACTION_KEY_RE.fullmatch(key)
    return None if match is None else match.group(1)


def parse_pending_directive_key(key: str) -> tuple[str, str] | None:
    match = _PENDING_DIRECTIVE_KEY_RE.fullmatch(key)
    if match is None:
        return None
    return match.group(1), match.group(2)


def session_meta_change(record: dict[str, Any]) -> dict[str, Any]:
    return {"id": SESSION_META_KEY, "value": record}


def conversation_change(record: dict[str, Any]) -> dict[str, Any]:
    return {"id": conversation_key(record["conversationId"]), "value": record}


def message_change(cid: str, record: dict[str, Any]) -> dict[str, Any]:
    return {"id": message_key(cid, record["index"]), "value": record}


def turn_change(record: dict[str, Any]) -> dict[str, Any]:
    return {"id": turn_key(record["conversationId"], record["turnId"]), "value": record}


def compaction_change(cid: str, record: dict[str, Any]) -> dict[str, Any]:
    return {"id": compaction_key(cid), "value": record}


def inbox_change(cid: str, record: dict[str, Any]) -> dict[str, Any]:
    return {"id": inbox_key(cid, record["messageId"]), "value": record}


def pending_directive_change(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": pending_directive_key(record["conversationId"], record["requestId"]),
        "value": record,
    }


def directive_change(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": directive_key(record["conversationId"], record["requestId"]),
        "value": record,
    }


def post_event_change(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": post_event_key(record["conversationId"], record["requestId"]),
        "value": record,
    }


def load_conversation_messages(records: dict[str, Any], cid: str) -> list[dict[str, Any]]:
    """Return physical messages of ``cid`` in ascending index order."""
    prefix = f"conv:{cid}:msg:"
    items: list[tuple[int, dict[str, Any]]] = []
    for key, value in records.items():
        if not key.startswith(prefix) or not isinstance(value, dict):
            continue
        parsed = parse_message_key(key)
        if parsed is None or parsed[0] != cid:
            continue
        items.append((parsed[1], value))
    items.sort(key=lambda pair: pair[0])
    return [item[1] for item in items]


def load_conversation_turns(records: dict[str, Any], cid: str) -> list[dict[str, Any]]:
    """Return turns of ``cid`` in creation order."""
    prefix = f"conv:{cid}:turn:"
    turns = [
        value for key, value in records.items()
        if key.startswith(prefix) and isinstance(value, dict)
    ]
    turns.sort(key=lambda t: (t.get("createdAt", ""), t.get("turnId", "")))
    return turns


def load_pending_directives(
    records: dict[str, Any],
    cid: str | None = None,
    *,
    only_queued: bool = True,
) -> list[dict[str, Any]]:
    """Return persisted PendingDirective records sorted by creation order."""
    prefix = f"conv:{cid}:pending-directive:" if cid is not None else "conv:"
    items: list[dict[str, Any]] = []
    for key, value in records.items():
        if not key.startswith(prefix) or not isinstance(value, dict):
            continue
        parsed = parse_pending_directive_key(key)
        if parsed is None:
            continue
        if cid is not None and parsed[0] != cid:
            continue
        if only_queued and value.get("status") != "queued":
            continue
        items.append(value)
    items.sort(key=lambda d: (d.get("sequence", 0), d.get("createdAt", ""), d.get("requestId", "")))
    return items


def load_compaction_view(records: dict[str, Any], cid: str) -> dict[str, Any] | None:
    value = records.get(compaction_key(cid))
    return value if isinstance(value, dict) else None


def check_conversation_record(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ServiceError("corrupt-session", 503)
    for field in ("conversationId", "profileKey", "retention", "lifecycle", "activeBranchId"):
        if not isinstance(value.get(field), str) or not value[field]:
            raise ServiceError("corrupt-session", 503)
    if value["retention"] not in ("persistent", "ephemeral"):
        raise ServiceError("corrupt-session", 503)
    if value["lifecycle"] not in ("idle", "active", "paused", "closed"):
        raise ServiceError("corrupt-session", 503)
    if type(value.get("depth")) is not int or value["depth"] < 0:
        raise ServiceError("corrupt-session", 503)
    if type(value.get("remainingDepth")) is not int or value["remainingDepth"] < 0:
        raise ServiceError("corrupt-session", 503)
    if type(value.get("messageCount")) is not int or value["messageCount"] < 0:
        raise ServiceError("corrupt-session", 503)
    if not isinstance(value.get("birthTools"), list) or not isinstance(value.get("activeBinding"), dict):
        raise ServiceError("corrupt-session", 503)
    return value
