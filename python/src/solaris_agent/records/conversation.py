"""Orthogonal Conversation, Turn, Message, PendingDirective, Inbox, Overrides, and SessionMeta records.

All keys follow the cross-language orthogonal namespace:
  - ``session:meta`` (``schemaVersion = 6``)
  - ``session:overrides`` (Layer 2 branch-scoped durable session overrides)
  - ``conversation:<cid>`` (with neutral ``toolPool``)
  - ``conv:<cid>:msg:<index>``
  - ``conv:<cid>:turn:<turnId>``
  - ``conv:<cid>:compaction``
  - ``conv:<cid>:inbox:<msgId>``
  - ``conv:<cid>:pending-directive:<requestId>``
  - ``directive:<cid>:<requestId>``
"""

from collections.abc import Mapping
import json
import math
import re
from typing import Any

from ..definitions.tool import RESERVED_TOOL_NAMES, TOOL_NAME, is_valid_group_pattern
from ..errors import ServiceError
from ..util.json_copy import clone

SESSION_SCHEMA_VERSION = 6
SESSION_META_KEY = "session:meta"
SESSION_OVERRIDES_KEY = "session:overrides"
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


def validate_json_persistable(value: Any, *, field: str = "metadata") -> None:
    """Reject non-finite floats, lone UTF-16 surrogates, non-string dict keys, and non-JSON values."""
    if value is None or isinstance(value, (bool, int)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ServiceError("invalid-input", 400, {"field": field})
        return
    if isinstance(value, str):
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            raise ServiceError("invalid-input", 400, {"field": field}) from None
        return
    if isinstance(value, list):
        for item in value:
            validate_json_persistable(item, field=field)
        return
    if isinstance(value, dict):
        for k, v in value.items():
            if not isinstance(k, str):
                raise ServiceError("invalid-input", 400, {"field": field})
            try:
                k.encode("utf-8")
            except UnicodeEncodeError:
                raise ServiceError("invalid-input", 400, {"field": field}) from None
            validate_json_persistable(v, field=field)
        return
    raise ServiceError("invalid-input", 400, {"field": field})


def validate_conversation_metadata(metadata: Any) -> dict[str, Any] | None:
    """Validate optional conversation metadata object (<= 16 KiB UTF-8 JSON)."""
    if metadata is None:
        return None
    if not isinstance(metadata, dict):
        raise ServiceError("invalid-input", 400, {"field": "metadata"})
    validate_json_persistable(metadata, field="metadata")
    try:
        encoded = json.dumps(metadata, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError):
        raise ServiceError("invalid-input", 400, {"field": "metadata"}) from None
    if len(encoded) > MAX_CONVERSATION_METADATA_BYTES:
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


def resolve_root_conversation_id(records: Mapping[str, Any]) -> str:
    """Return persisted ``session:meta.rootConversationId`` with legacy v6 fallback ``'main'``."""
    meta = records.get(SESSION_META_KEY)
    if isinstance(meta, dict):
        rcid = meta.get("rootConversationId")
        if isinstance(rcid, str) and rcid:
            return rcid
    return "main"


def maybe_reset_foreground_on_close(
    records: Mapping[str, Any],
    closed_ids: set[str],
    *,
    stamp: str,
) -> dict[str, Any] | None:
    """Reset ``session:meta.foregroundConversationId`` to ``rootConversationId`` if it fell into ``closed_ids``."""
    if not closed_ids:
        return None
    meta = records.get(SESSION_META_KEY)
    if not isinstance(meta, dict):
        return None
    root_id = resolve_root_conversation_id(records)
    fg_id = meta.get("foregroundConversationId")
    effective_fg = fg_id if isinstance(fg_id, str) and fg_id else root_id
    if effective_fg in closed_ids and effective_fg != root_id:
        upd_meta = clone(meta)
        upd_meta["foregroundConversationId"] = root_id
        upd_meta["updatedAt"] = stamp
        return session_meta_change(upd_meta)
    return None


def session_overrides_change(record: dict[str, Any]) -> dict[str, Any]:
    return {"id": SESSION_OVERRIDES_KEY, "value": record}


def load_session_overrides(records: dict[str, Any]) -> dict[str, dict[str, str]]:
    """Return durable Layer 2 session overrides on the active branch."""
    raw = records.get(SESSION_OVERRIDES_KEY)
    if not isinstance(raw, dict):
        return {"toolGroups": {}, "tools": {}}
    raw_groups = raw.get("toolGroups")
    raw_tools = raw.get("tools")
    groups = (
        {k: v for k, v in raw_groups.items() if isinstance(k, str) and v in ("disabled", "enabled")}
        if isinstance(raw_groups, dict)
        else {}
    )
    tools = (
        {k: v for k, v in raw_tools.items() if isinstance(k, str) and v in ("disabled", "enabled")}
        if isinstance(raw_tools, dict)
        else {}
    )
    return {"toolGroups": groups, "tools": tools}


def check_session_schema_version(records: dict[str, Any]) -> None:
    """Validate ``session:meta.schemaVersion == 6`` strictly BEFORE parsing any ``conversation:*`` record."""
    meta = records.get(SESSION_META_KEY)
    if not isinstance(meta, dict):
        raise ServiceError("corrupt-session", 503)
    found = meta.get("schemaVersion")
    if type(found) is not int or found != SESSION_SCHEMA_VERSION:
        raise ServiceError(
            "session-schema-unsupported",
            409,
            {"found": found, "supported": SESSION_SCHEMA_VERSION},
        )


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
    journal = getattr(records, "_journal", None)
    if journal is not None and hasattr(journal, "get_conversation_message_slots"):
        slots = journal.get_conversation_message_slots(cid, None)
        out: list[dict[str, Any]] = []
        for idx, seq in slots:
            val = journal.read_record_at_seq(message_key(cid, idx), seq)
            if isinstance(val, dict):
                out.append(val)
        return out
    prefix = f"conv:{cid}:msg:"
    items: list[tuple[int, dict[str, Any]]] = []
    for key in records:
        if not key.startswith(prefix):
            continue
        parsed = parse_message_key(key)
        if parsed is None or parsed[0] != cid:
            continue
        value = records.get(key)
        if not isinstance(value, dict):
            continue
        items.append((parsed[1], value))
    items.sort(key=lambda pair: pair[0])
    return [item[1] for item in items]


def load_active_window_messages(
    records: dict[str, Any],
    cid: str,
    compaction_view: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """Load only messages needed for active model context (kept spans + uncompacted tail)."""
    if not isinstance(compaction_view, dict):
        return load_conversation_messages(records, cid)
    covered_through = compaction_view.get("coveredThroughMsgIndex", -1)
    needed_indices: set[int] = set()
    for entry in compaction_view.get("entries") or ():
        if isinstance(entry, dict) and entry.get("kind") == "keep":
            s_idx = entry.get("startMsgIndex")
            e_idx = entry.get("endMsgIndex")
            if type(s_idx) is int and type(e_idx) is int:
                for idx in range(s_idx, e_idx + 1):
                    needed_indices.add(idx)

    journal = getattr(records, "_journal", None)
    if journal is not None and hasattr(journal, "get_conversation_message_slots"):
        slots = journal.get_conversation_message_slots(cid, None)
        out: list[dict[str, Any]] = []
        for idx, seq in slots:
            if idx > covered_through or idx in needed_indices:
                val = journal.read_record_at_seq(message_key(cid, idx), seq)
                if isinstance(val, dict):
                    out.append(val)
        return out

    prefix = f"conv:{cid}:msg:"
    items: list[tuple[int, dict[str, Any]]] = []
    for key in records:
        if not key.startswith(prefix):
            continue
        parsed = parse_message_key(key)
        if parsed is None or parsed[0] != cid:
            continue
        idx = parsed[1]
        if idx > covered_through or idx in needed_indices:
            value = records.get(key)
            if isinstance(value, dict):
                items.append((idx, value))
    items.sort(key=lambda pair: pair[0])
    return [item[1] for item in items]


def load_conversation_turns(records: dict[str, Any], cid: str) -> list[dict[str, Any]]:
    """Return turns of ``cid`` in creation order."""
    prefix = f"conv:{cid}:turn:"
    turns: list[dict[str, Any]] = []
    for key in records:
        if not key.startswith(prefix):
            continue
        value = records.get(key)
        if isinstance(value, dict):
            turns.append(value)
    turns.sort(key=lambda t: (t.get("createdAt", ""), t.get("turnId", "")))
    return turns


def load_pending_directives(
    records: dict[str, Any],
    cid: str | None = None,
    *,
    only_queued: bool = True,
) -> list[dict[str, Any]]:
    """Return persisted PendingDirective records sorted by creation order."""
    journal = getattr(records, "_journal", None)
    if (
        only_queued
        and journal is not None
        and hasattr(journal, "iter_queued_pending_directive_keys")
    ):
        items: list[dict[str, Any]] = []
        for key in journal.iter_queued_pending_directive_keys(cid):
            value = records.get(key)
            if isinstance(value, dict) and value.get("status") == "queued":
                items.append(value)
        items.sort(key=lambda d: (d.get("sequence", 0), d.get("createdAt", ""), d.get("requestId", "")))
        return items

    prefix = f"conv:{cid}:pending-directive:" if cid is not None else "conv:"
    items = []
    for key in records:
        if not key.startswith(prefix) or ":pending-directive:" not in key:
            continue
        parsed = parse_pending_directive_key(key)
        if parsed is None:
            continue
        if cid is not None and parsed[0] != cid:
            continue
        value = records.get(key)
        if not isinstance(value, dict):
            continue
        if only_queued and value.get("status") != "queued":
            continue
        items.append(value)
    items.sort(key=lambda d: (d.get("sequence", 0), d.get("createdAt", ""), d.get("requestId", "")))
    return items


def load_compaction_view(records: dict[str, Any], cid: str) -> dict[str, Any] | None:
    value = records.get(compaction_key(cid))
    return value if isinstance(value, dict) else None


def validate_tool_pool_record(value: Any, *, code: str = "corrupt-session", status: int = 503) -> dict[str, Any]:
    """Validate a persisted or host-supplied ``ConversationToolPool`` discriminated union."""
    if not isinstance(value, dict):
        raise ServiceError(code, status, {"field": "toolPool"})
    mode = value.get("mode")
    if mode == "locked":
        if set(value) != {"mode", "tools"}:
            raise ServiceError(code, status, {"field": "toolPool"})
        tools = value.get("tools")
        if not isinstance(tools, list) or any(
            not isinstance(t, str) or TOOL_NAME.fullmatch(t) is None or t in RESERVED_TOOL_NAMES
            for t in tools
        ):
            raise ServiceError(code, status, {"field": "toolPool.tools"})
        return {"mode": "locked", "tools": list(dict.fromkeys(tools))}
    if mode == "dynamic":
        extra = set(value) - {"mode", "allowedTools", "allowedGroups"}
        if extra:
            raise ServiceError(code, status, {"field": "toolPool", "unknownFields": sorted(extra)})
        out: dict[str, Any] = {"mode": "dynamic"}
        if "allowedTools" in value and value["allowedTools"] is not None:
            allowed_tools = value["allowedTools"]
            if not isinstance(allowed_tools, list) or any(
                not isinstance(t, str) or TOOL_NAME.fullmatch(t) is None or t in RESERVED_TOOL_NAMES
                for t in allowed_tools
            ):
                raise ServiceError(code, status, {"field": "toolPool.allowedTools"})
            out["allowedTools"] = list(dict.fromkeys(allowed_tools))
        if "allowedGroups" in value and value["allowedGroups"] is not None:
            allowed_groups = value["allowedGroups"]
            if not isinstance(allowed_groups, list) or any(not is_valid_group_pattern(g) for g in allowed_groups):
                raise ServiceError(code, status, {"field": "toolPool.allowedGroups"})
            out["allowedGroups"] = list(dict.fromkeys(allowed_groups))
        return out
    raise ServiceError(code, status, {"field": "toolPool.mode"})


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
    if "birthTools" in value:
        raise ServiceError("corrupt-session", 503)
    validate_tool_pool_record(value.get("toolPool"), code="corrupt-session", status=503)
    if not isinstance(value.get("activeBinding"), dict):
        raise ServiceError("corrupt-session", 503)
    return value
