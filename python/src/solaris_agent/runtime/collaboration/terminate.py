"""Built-in ``conversation_terminate`` with strict schema validation and atomic descendant isolation."""

from typing import Any, Callable, Coroutine

from ...errors import ServiceError


def parse_terminate_arguments(raw: Any) -> dict[str, Any]:
    """Validate ``{ targetId: non-empty string }`` with ``additionalProperties: false`` and NO ``.strip()``."""
    if not isinstance(raw, dict) or set(raw) != {"targetId"}:
        raise ServiceError("invalid-arguments")
    target_id = raw.get("targetId")
    if not isinstance(target_id, str) or len(target_id) == 0:
        raise ServiceError("invalid-arguments")
    return {"targetId": target_id}


async def run_conversation_terminate(
    args: dict[str, Any],
    *,
    caller_id: str,
    terminate_subtree: Callable[[str, str], Coroutine[Any, Any, dict[str, Any]]],
) -> dict[str, Any]:
    """Terminate strict descendant ``targetId`` atomically via the session's convergent subtree terminate kernel."""
    return await terminate_subtree(args["targetId"], caller_id)
