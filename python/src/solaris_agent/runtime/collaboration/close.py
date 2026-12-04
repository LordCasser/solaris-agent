"""Built-in ``conversation_close`` with strict schema validation and atomic descendant isolation."""

from typing import Any, Callable, Coroutine

from ...errors import ServiceError


def parse_close_arguments(raw: Any) -> dict[str, Any]:
    """Validate ``{ targetId: non-empty string }`` with ``additionalProperties: false`` and NO ``.strip()``."""
    if not isinstance(raw, dict) or set(raw) != {"targetId"}:
        raise ServiceError("invalid-arguments")
    target_id = raw.get("targetId")
    if not isinstance(target_id, str) or len(target_id) == 0:
        raise ServiceError("invalid-arguments")
    return {"targetId": target_id}


async def run_conversation_close(
    args: dict[str, Any],
    *,
    caller_id: str,
    close_subtree: Callable[[str, str], Coroutine[Any, Any, dict[str, Any]]],
) -> dict[str, Any]:
    """Close strict descendant ``targetId`` atomically via the session's convergent subtree close kernel."""
    return await close_subtree(args["targetId"], caller_id)
