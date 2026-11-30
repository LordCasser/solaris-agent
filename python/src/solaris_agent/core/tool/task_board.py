"""Built-in Lane 1 ImmediateControl ``task_board`` tool and topological visibility predicate."""

from typing import Any, Callable

from ...definitions.config_options import CONVERSATION_ID, is_json_object
from ...definitions.profile import ProfileDefinition
from ...definitions.tool import ToolDefinition
from ...errors import ServiceError
from ...records.task_board import TASK_BOARD_STATUSES

TASK_BOARD_TOOL_NAME = "task_board"


def build_task_board_tool() -> ToolDefinition:
    """Construct the built-in ``task_board`` system tool definition."""
    return ToolDefinition(
        name=TASK_BOARD_TOOL_NAME,
        description=(
            "Update or read the structured per-conversation task board checklist. "
            'Use action="update" with the full ordered items list to create, reorder, or update tasks, '
            'or action="read" (optionally with conversationId) to inspect a conversation\'s board.'
        ),
        parameters={
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["update", "read"],
                    "description": 'Whether to replace/update your own task board ("update") or inspect a board ("read").',
                },
                "items": {
                    "type": "array",
                    "description": 'Full ordered checklist items when action="update". Omit on "read".',
                    "items": {
                        "type": "object",
                        "properties": {
                            "id": {"type": "string", "description": "Stable non-empty task identifier (1..64 chars)."},
                            "title": {"type": "string", "description": "Concise task title (1..240 chars)."},
                            "status": {"type": "string", "enum": list(TASK_BOARD_STATUSES)},
                            "note": {"type": "string", "description": "Optional status note or blocker detail (<=1000 chars)."},
                        },
                        "required": ["id", "title", "status"],
                        "additionalProperties": False,
                    },
                },
                "conversationId": {
                    "type": "string",
                    "description": 'Optional target conversationId when action="read" (defaults to caller conversation).',
                },
            },
            "required": ["action"],
            "additionalProperties": False,
        },
        execute=lambda _args, _ctx: None,
        replay="unsafe",
        idempotent=False,
        system="task-board",
    )


def parse_task_board_arguments(raw: Any) -> dict[str, Any]:
    """Validate ``task_board`` tool call arguments."""
    if not is_json_object(raw):
        raise ServiceError("invalid-arguments", 400)
    extra = set(raw) - {"action", "items", "conversationId", "conversation_id"}
    if extra:
        raise ServiceError("invalid-arguments", 400, {"unknownFields": sorted(extra)})
    if "conversationId" in raw and "conversation_id" in raw:
        raise ServiceError("invalid-arguments", 400, {"field": "conversationId"})

    action = raw.get("action")
    if action not in ("update", "read"):
        raise ServiceError("invalid-arguments", 400, {"field": "action"})

    raw_cid = raw.get("conversationId", raw.get("conversation_id"))
    cid: str | None = None
    if raw_cid is not None:
        if not isinstance(raw_cid, str) or CONVERSATION_ID.fullmatch(raw_cid) is None:
            raise ServiceError("invalid-arguments", 400, {"field": "conversationId"})
        cid = raw_cid

    if action == "read":
        if raw.get("items") is not None:
            raise ServiceError("invalid-arguments", 400, {"field": "items", "reason": "items-forbidden-on-read"})
        out: dict[str, Any] = {"action": "read"}
        if cid is not None:
            out["conversationId"] = cid
        return out

    if not isinstance(raw.get("items"), list):
        raise ServiceError("invalid-arguments", 400, {"field": "items"})
    out = {"action": "update", "items": raw["items"]}
    if cid is not None:
        out["conversationId"] = cid
    return out


def can_read_conversation_task_board(
    *,
    caller_id: str,
    target_id: str,
    caller_profile: ProfileDefinition | None,
    target_profile: ProfileDefinition | None,
    is_descendant: Callable[[str, str], bool],
) -> bool:
    """Topological visibility enforcement for ``task_board(action="read")`` & ``conversation_observe``."""
    if caller_id == target_id:
        return True
    visibility = (
        target_profile.task_board.get("visibility", "tree")
        if (target_profile is not None and isinstance(target_profile.task_board, dict))
        else "tree"
    )
    if visibility == "self":
        return False
    if visibility == "ancestors":
        return is_descendant(caller_id, target_id)
    # visibility == "tree": honor caller's allowCommunication=False for non-descendant peers!
    if (
        caller_profile is not None
        and isinstance(caller_profile.delegation, dict)
        and caller_profile.delegation.get("allowCommunication") is False
        and not is_descendant(caller_id, target_id)
    ):
        return False
    return True
