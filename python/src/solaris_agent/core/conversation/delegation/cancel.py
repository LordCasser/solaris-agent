"""Built-in ``conversation_cancel`` with strict descendant isolation (Layer 1)."""

from typing import Any, Callable, Coroutine

from ....errors import ServiceError


def parse_cancel_arguments(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ServiceError("invalid-arguments")
    target_id = raw.get("targetId")
    if not isinstance(target_id, str) or not target_id:
        raise ServiceError("invalid-arguments")
    return {"targetId": target_id}


async def run_conversation_cancel(
    args: dict[str, Any],
    *,
    caller_id: str,
    has_conversation: Callable[[str], bool],
    is_descendant: Callable[[str, str], bool],
    cancel_subtree: Callable[[str], Coroutine[Any, Any, dict[str, Any]]],
) -> dict[str, Any]:
    target_id = args["targetId"]
    if not has_conversation(target_id):
        raise ServiceError("conversation-not-found", 404, {"conversationId": target_id})
    if not is_descendant(caller_id, target_id):
        raise ServiceError("not-descendant", 403, {"callerId": caller_id, "targetId": target_id})
    return await cancel_subtree(target_id)
