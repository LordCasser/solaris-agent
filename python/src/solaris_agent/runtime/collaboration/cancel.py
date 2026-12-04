"""Built-in ``conversation_cancel`` with strict descendant isolation (Layer 1)."""

from typing import Any, Callable, Coroutine

from ...errors import ServiceError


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
    cancel_subtree: Callable[[str, str], Coroutine[Any, Any, dict[str, Any]]],
) -> dict[str, Any]:
    """Cancel strict descendant ``targetId`` with atomic lock-held ancestor verification."""
    return await cancel_subtree(args["targetId"], caller_id)
