"""Built-in TaskBoard tool, topological visibility, Layer 7 notice projection, and settle guard."""

import json
from typing import Any, Callable

from ..definitions.config_options import CONVERSATION_ID, is_json_object
from ..definitions.profile import ProfileDefinition
from ..definitions.tool import ToolDefinition
from ..errors import ServiceError
from ..records.conversation import conversation_change, message_change
from ..records.synthetic import (
    build_task_board_clean_reminder_exchange,
    materialize_synthetic_pair,
)
from ..records.task_board import (
    TASK_BOARD_STATUSES,
    apply_task_board_update,
    compute_task_board_notice,
    empty_task_board_summary,
    load_task_board,
    task_board_change,
)
from ..util.json_copy import clone
from ..util.time import now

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
    if (
        caller_profile is not None
        and isinstance(caller_profile.delegation, dict)
        and caller_profile.delegation.get("allowCommunication") is False
        and not is_descendant(caller_id, target_id)
    ):
        return False
    return True


def build_task_board_layer7_notice(
    *,
    records: dict[str, Any],
    conversation_id: str,
    profile: Any,
    raw_messages: list[dict[str, Any]],
    active_compaction_view: dict[str, Any] | None,
) -> dict[str, Any] | None:
    """Compute the transient Layer 7 ``task_board_notice`` entry if applicable, else ``None``."""
    if profile.task_board is None:
        return None
    board = load_task_board(records, conversation_id)
    board_notice = compute_task_board_notice(
        board=board,
        raw_messages=raw_messages,
        active_compaction_view=active_compaction_view,
        stale_steps_reminder=int(profile.task_board.get("staleStepsReminder", 4)),
    )
    if board_notice is None:
        return None
    return {
        "name": "task_board_notice",
        "callId": board_notice["callId"],
        "content": board_notice["content"],
        "arguments": json.dumps(
            {"reason": board_notice["reason"], "rev": board_notice["rev"]},
            separators=(",", ":"),
        ),
    }


async def check_task_board_clean_on_settle(
    *,
    host: Any,
    conversation_id: str,
    profile: Any,
    turn_id: str,
    request_id: str,
    last_reminded_rev: int | None,
) -> tuple[bool, int | None]:
    """Enforce bounded once-per-rev ``requireCleanOnSettle`` guard."""
    if profile.task_board is None or profile.task_board.get("requireCleanOnSettle") is not True:
        return False, last_reminded_rev
    board = load_task_board(host.records, conversation_id)
    if board is None:
        return False, last_reminded_rev
    in_progress_ids = [
        item["id"]
        for item in board["items"]
        if item["status"] == "in_progress"
    ]
    if not in_progress_ids or last_reminded_rev == board["rev"]:
        return False, last_reminded_rev

    new_reminded_rev = board["rev"]

    def _append_board_reminder() -> bool:
        cur = host.get_conversation(conversation_id)
        if cur is None or cur.get("lifecycle") == "closed" or host.is_closing(conversation_id):
            return False
        ex = build_task_board_clean_reminder_exchange(
            rev=board["rev"],
            in_progress_ids=in_progress_ids,
        )
        idx = cur["messageCount"]
        a_msg, t_msg = materialize_synthetic_pair(
            ex, start_index=idx, turn_id=turn_id, request_id=request_id
        )
        upd = clone(cur)
        upd["messageCount"] = idx + 2
        upd["updatedAt"] = now()
        host.commit_changes([
            message_change(conversation_id, a_msg),
            message_change(conversation_id, t_msg),
            conversation_change(upd),
        ])
        return True

    wrote = await host.run_with_commit_lock(_append_board_reminder)
    return wrote, (new_reminded_rev if wrote else last_reminded_rev)


async def execute_task_board_tool(
    *,
    host: Any,
    conversation_id: str,
    profile: Any,
    raw_parsed: Any,
    current_step: int,
) -> tuple[str, dict[str, Any], None]:
    """Execute built-in ``task_board(action='update'|'read')`` tool call."""
    tb_args = parse_task_board_arguments(raw_parsed)
    if tb_args["action"] == "update":
        if tb_args.get("conversationId") is not None and tb_args["conversationId"] != conversation_id:
            raise ServiceError(
                "board-access-denied",
                403,
                {"conversationId": tb_args["conversationId"], "reason": "cross-conversation-update-forbidden"},
            )

        def _commit_board() -> dict[str, Any]:
            live_conv = host.get_conversation(conversation_id)
            tb_cfg = profile.task_board
            if live_conv is None or tb_cfg is None:
                raise ServiceError("unknown-tool", 400)
            if live_conv.get("lifecycle") == "closed" or host.is_closing(conversation_id):
                raise ServiceError("conversation-closed", 409, {"conversationId": conversation_id})
            existing = load_task_board(host.records, conversation_id)
            next_board = apply_task_board_update(
                conversation_id=conversation_id,
                existing=existing,
                raw_items=tb_args["items"],
                max_items=int(tb_cfg["maxItems"]),
                step=current_step,
                commit_seq=host.journal.seq + 1,
                msg_index=max(0, int(live_conv["messageCount"]) - 1),
                updated_at=now(),
            )
            host.commit_changes([task_board_change(next_board)])
            return next_board

        updated_board = await host.run_with_commit_lock(_commit_board)
        payload_out = {
            "conversationId": conversation_id,
            "rev": updated_board["rev"],
            "activeHeadline": updated_board["activeHeadline"],
            "summary": updated_board["summary"],
            "items": updated_board["items"],
        }
        return json.dumps(payload_out, ensure_ascii=False, separators=(",", ":")), {"value": payload_out}, None

    target_id = tb_args.get("conversationId") or conversation_id
    target_conv = host.get_conversation(target_id)
    if target_conv is None:
        raise ServiceError("conversation-not-found", 404, {"conversationId": target_id})
    target_prof = (
        host.get_profile(target_conv["profileKey"])
        if target_conv["profileKey"] in host.profiles
        else None
    )
    if not can_read_conversation_task_board(
        caller_id=conversation_id,
        target_id=target_id,
        caller_profile=profile,
        target_profile=target_prof,
        is_descendant=host.is_descendant,
    ):
        raise ServiceError("board-access-denied", 403, {"conversationId": target_id})
    board = load_task_board(host.records, target_id)
    payload_out = {
        "conversationId": target_id,
        "rev": board["rev"] if board is not None else 0,
        "activeHeadline": board["activeHeadline"] if board is not None else None,
        "summary": board["summary"] if board is not None else empty_task_board_summary(0),
        "items": board["items"] if board is not None else [],
    }
    return json.dumps(payload_out, ensure_ascii=False, separators=(",", ":")), {"value": payload_out}, None


__all__ = [
    "TASK_BOARD_TOOL_NAME",
    "build_task_board_layer7_notice",
    "build_task_board_tool",
    "can_read_conversation_task_board",
    "check_task_board_clean_on_settle",
    "execute_task_board_tool",
    "parse_task_board_arguments",
]
