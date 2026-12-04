"""Built-in ``conversation_spawn`` tool parser and executor (Schema v7)."""

from typing import Any, Callable, Coroutine

from ...definitions.skill import MAX_SPAWN_SKILLS, is_valid_skill_id
from ...errors import ServiceError

_ALLOWED_SPAWN_KEYS = frozenset({
    "profileId",
    "conversationId",
    "prompt",
    "retention",
    "remainingDepth",
    "tools",
    "skills",
    "allowAskUser",
    "model",
    "effort",
})


def parse_spawn_arguments(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict) or (set(raw) - _ALLOWED_SPAWN_KEYS):
        raise ServiceError("invalid-arguments")
    profile_id = raw.get("profileId")
    if not isinstance(profile_id, str) or not profile_id:
        raise ServiceError("invalid-arguments")
    out: dict[str, Any] = {"profileId": profile_id}
    if "conversationId" in raw and raw["conversationId"] is not None:
        if not isinstance(raw["conversationId"], str) or not raw["conversationId"]:
            raise ServiceError("invalid-arguments")
        out["conversationId"] = raw["conversationId"]
    if "prompt" in raw and raw["prompt"] is not None:
        if not isinstance(raw["prompt"], str) or not raw["prompt"].strip():
            raise ServiceError("invalid-arguments", 400, {"field": "prompt"})
        out["prompt"] = raw["prompt"]
    if "retention" in raw and raw["retention"] is not None:
        if raw["retention"] not in ("persistent", "ephemeral"):
            raise ServiceError("invalid-arguments")
        out["retention"] = raw["retention"]
    if "remainingDepth" in raw and raw["remainingDepth"] is not None:
        rd = raw["remainingDepth"]
        if type(rd) is not int or rd < 0:
            raise ServiceError("invalid-arguments", 400, {"field": "remainingDepth"})
        out["remainingDepth"] = rd
    if "tools" in raw and raw["tools"] is not None:
        if not isinstance(raw["tools"], list) or any(not isinstance(t, str) for t in raw["tools"]):
            raise ServiceError("invalid-arguments")
        out["tools"] = list(raw["tools"])
    if "allowAskUser" in raw and raw["allowAskUser"] is not None:
        if type(raw["allowAskUser"]) is not bool:
            raise ServiceError("invalid-arguments", 400, {"field": "allowAskUser"})
        out["allowAskUser"] = raw["allowAskUser"]
    if "model" in raw:
        if not isinstance(raw["model"], str) or not raw["model"]:
            raise ServiceError("invalid-arguments", 400, {"field": "model"})
        out["model"] = raw["model"]
    if "effort" in raw:
        eff_val = raw["effort"]
        if eff_val is not None and not isinstance(eff_val, str):
            raise ServiceError("invalid-arguments", 400, {"field": "effort"})
        out["effort"] = eff_val
    if "skills" in raw and raw["skills"] is not None:
        raw_skills = raw["skills"]
        if not isinstance(raw_skills, list) or len(raw_skills) > MAX_SPAWN_SKILLS:
            raise ServiceError("invalid-arguments", 400, {"field": "skills"})
        deduped: list[str] = []
        seen: set[str] = set()
        for sid in raw_skills:
            if not isinstance(sid, str):
                raise ServiceError("invalid-arguments", 400, {"field": "skills"})
            if not is_valid_skill_id(sid):
                raise ServiceError("invalid-arguments", 400, {"field": "skills", "skillId": sid})
            if sid not in seen:
                seen.add(sid)
                deduped.append(sid)
        out["skills"] = deduped
    return out


async def run_conversation_spawn(
    args: dict[str, Any],
    *,
    spawn_child: Callable[[dict[str, Any]], Coroutine[Any, Any, dict[str, Any]]],
) -> dict[str, Any]:
    return await spawn_child(args)
