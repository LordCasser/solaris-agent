"""Model catalog resolution, whitelist validation, and reasoning effort checks."""

from typing import Any

from ...definitions.config_options import is_reasoning_effort
from ...definitions.provider import split_model
from ...errors import ServiceError


def lookup_catalog_model(
    providers: dict[str, dict[str, Any]],
    model_key: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Resolve ``provider/model`` into ``(provider_dict, model_entry_dict)``."""
    provider_id, model_id = split_model(model_key)
    provider = providers.get(provider_id)
    if provider is None:
        raise ServiceError("unknown-provider", details={"provider": provider_id})
    for entry in provider["models"]:
        if entry["id"] == model_id:
            return provider, entry
    raise ServiceError("invalid-model", details={"model": model_key})


def validate_model_for_profile(
    profile: Any,
    providers: dict[str, dict[str, Any]],
    model_key: str,
    *,
    effort: str | None = None,
    max_output_tokens: int | None = None,
) -> tuple[dict[str, Any], dict[str, Any], int]:
    """Validate model against profile whitelist, reasoningEfforts, and maxOutputTokens."""
    allowed = profile.models.get("allowed")
    if allowed is not None and model_key not in allowed:
        raise ServiceError("model-not-allowed", 400, {"model": model_key})
    if allowed is None and model_key != profile.models["default"]:
        raise ServiceError("model-not-allowed", 400, {"model": model_key})

    provider, entry = lookup_catalog_model(providers, model_key)

    if effort is not None:
        if not is_reasoning_effort(effort):
            raise ServiceError("effort-not-allowed", 400, {"effort": effort})
        supported = entry.get("reasoningEfforts")
        if not supported or effort not in supported:
            raise ServiceError("effort-not-allowed", 400, {"effort": effort, "model": model_key})

    resolved_max_out = (
        max_output_tokens
        if max_output_tokens is not None
        else profile.models.get("maxOutputTokens", entry["maxOutputTokens"])
    )
    if resolved_max_out > entry["maxOutputTokens"]:
        raise ServiceError(
            "invalid-sampling",
            400,
            {"maxOutputTokens": resolved_max_out, "limit": entry["maxOutputTokens"]},
        )
    return provider, entry, resolved_max_out


def resolve_context_budget(
    profile: Any,
    entry: dict[str, Any],
    max_output_tokens: int,
) -> dict[str, int]:
    """Compute effective input token budget and soft/hard compaction watermarks."""
    context_tokens = int(entry["contextTokens"])
    headroom = 0
    if isinstance(profile.context, dict) and "headroomTokens" in profile.context:
        headroom = int(profile.context["headroomTokens"])
    available = max(1, context_tokens - max_output_tokens - headroom)
    comp = (profile.context or {}).get("compaction") or {}
    bg_ratio = float(comp.get("backgroundTriggerRatio", 0.75))
    blk_ratio = float(comp.get("blockingLimitRatio", 0.95))
    return {
        "contextTokens": context_tokens,
        "maxOutputTokens": max_output_tokens,
        "headroomTokens": headroom,
        "availableInputTokens": available,
        "softTriggerTokens": max(1, int(available * bg_ratio)),
        "blockingTriggerTokens": max(1, int(available * blk_ratio)),
    }


def resolve_conversation_context_tokens(
    providers: dict[str, dict[str, Any]] | None,
    profile: Any,
    conv: dict[str, Any] | None,
) -> int | None:
    """Look up ``contextTokens`` for the conversation's active model binding (or ``None`` if unavailable)."""
    if not isinstance(providers, dict):
        return None
    active_binding = conv.get("activeBinding") if isinstance(conv, dict) else None
    model_key = (
        active_binding.get("model")
        if isinstance(active_binding, dict) and isinstance(active_binding.get("model"), str)
        else None
    )
    if not model_key and profile is not None and isinstance(getattr(profile, "models", None), dict):
        model_key = profile.models.get("default")
    if not isinstance(model_key, str) or not model_key:
        return None
    try:
        _prov, entry = lookup_catalog_model(providers, model_key)
    except ServiceError:
        return None
    ct = entry.get("contextTokens")
    return ct if type(ct) is int and ct > 0 else None
