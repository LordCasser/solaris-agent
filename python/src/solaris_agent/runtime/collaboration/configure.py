"""Built-in ``conversation_configure`` tool parser and executor."""

from typing import Any, Callable, Coroutine

from ...errors import ServiceError

_ALLOWED_CONFIGURE_KEYS = frozenset({"targetId", "model", "effort"})


def parse_configure_arguments(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ServiceError("invalid-arguments", 400)
    extra = set(raw) - _ALLOWED_CONFIGURE_KEYS
    if extra:
        raise ServiceError("invalid-arguments", 400, {"unknownFields": sorted(extra)})
    target_id = raw.get("targetId")
    if not isinstance(target_id, str) or not target_id:
        raise ServiceError("invalid-arguments", 400, {"field": "targetId"})

    has_model = "model" in raw
    has_effort = "effort" in raw
    if not has_model and not has_effort:
        raise ServiceError("invalid-arguments", 400, {"reason": "at-least-one-field-required"})

    out: dict[str, Any] = {"targetId": target_id}
    if has_model:
        model_val = raw["model"]
        if not isinstance(model_val, str) or not model_val:
            raise ServiceError("invalid-arguments", 400, {"field": "model"})
        out["model"] = model_val
    if has_effort:
        effort_val = raw["effort"]
        if effort_val is not None and not isinstance(effort_val, str):
            raise ServiceError("invalid-arguments", 400, {"field": "effort"})
        out["effort"] = effort_val
    return out


async def run_conversation_configure(
    args: dict[str, Any],
    *,
    configure_target: Callable[[dict[str, Any]], Coroutine[Any, Any, dict[str, Any]]],
) -> dict[str, Any]:
    return await configure_target(args)
