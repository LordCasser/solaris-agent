"""Real-time modelDefaults() projection and open bindingFallback policy resolution (Layer 3).

Single source of truth for:
- ``project_model_defaults(surface)``: O(1)-cached-per-generation, zero-secret, mutation-isolated
  snapshot of live profile defaults and model catalog capabilities.
- ``resolve_fallback_effort(profile, target_entry)``: 3-tier built-in effort fallback used ONLY
  for ``binding_fallback`` and ``model_defaults().profiles[*].fallbackEffort`` (NEVER alters
  birth creation or explicit model switch omitting ``effort``).
- ``resolve_binding_with_fallback(surface, policy, phase, ...)``: unified pure binding
  fallback evaluator shared across ``surface_update``, ``open``, ``rebind``, ``rewind``,
  ``execution`` write boundaries, and read/auxiliary consumers.
"""

from __future__ import annotations

import inspect
from typing import Any, Callable, Literal

from ..definitions.config_options import is_reasoning_effort
from ..definitions.provider import split_model
from ..errors import ServiceError
from ..util.json_copy import clone
from .snapshot import (
    HostSurfaceSnapshot,
    clone_model_defaults_snapshot,
    resolve_fallback_effort,
)

DEFAULT_BINDING_FALLBACK: Literal["fallback"] = "fallback"

BindingFallbackPhase = Literal["surface_update", "open", "rebind", "rewind", "execution"]
BindingFallbackReason = Literal["model-unavailable", "effort-unsupported"]
BindingFallbackContext = dict[str, Any]
BindingFallbackDecision = dict[str, Any]
BindingFallbackResolver = Callable[[dict[str, Any]], dict[str, Any]]
BindingFallbackPolicy = Literal["fallback", "strict"] | BindingFallbackResolver


class _FallbackContext(dict[str, Any]):
    """Read-friendly dict supporting both ``ctx['key']`` and ``ctx.key`` access with canonical keys only."""

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name) from None


def normalize_binding_fallback(value: Any) -> BindingFallbackPolicy:
    """Validate ``AgentServerOptions.binding_fallback`` (default ``'fallback'``)."""
    if value in ("fallback", "strict"):
        return value
    if callable(value) and not isinstance(value, type):
        return value
    raise ServiceError("invalid-server-config", 400, {"field": "bindingFallback"})


def _allowed_models_of(profile: Any) -> list[str]:
    allowed = profile.models.get("allowed")
    if allowed is not None:
        return list(allowed)
    return [profile.models["default"]]


def _lookup_catalog_entry(
    providers: dict[str, dict[str, Any]],
    model_key: str,
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    if not isinstance(model_key, str) or not model_key:
        return None
    try:
        provider_id, model_id = split_model(model_key)
    except ServiceError:
        return None
    provider = providers.get(provider_id)
    if provider is None:
        return None
    for entry in provider["models"]:
        if entry["id"] == model_id:
            return provider, entry
    return None


def project_model_defaults(surface: HostSurfaceSnapshot) -> dict[str, Any]:
    """Return a mutation-isolated copy of the precomputed per-generation ``model_defaults`` snapshot."""
    return clone_model_defaults_snapshot(surface.model_defaults)


def _resolved_max_out_for(
    profile: Any,
    entry: dict[str, Any],
    binding_max_opt: int | None,
) -> tuple[int | None, int]:
    entry_max = int(entry["maxOutputTokens"])
    clamped_opt = min(binding_max_opt, entry_max) if binding_max_opt is not None else None
    if clamped_opt is not None:
        return clamped_opt, clamped_opt
    prof_max = profile.models.get("maxOutputTokens")
    resolved = min(int(prof_max), entry_max) if type(prof_max) is int else entry_max
    return None, resolved


def resolve_binding_with_fallback(
    *,
    surface: HostSurfaceSnapshot,
    policy: BindingFallbackPolicy,
    phase: BindingFallbackPhase,
    session_id: str,
    conversation_id: str,
    profile_id: str,
    current_binding: dict[str, Any] | None,
    live_defaults_cache: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Pure unified binding resolver shared by all 5 phases (``surface_update/open/rebind/rewind/execution``).

    Return shapes:
    - Valid / resolved fallback:
      ``{"ok": True, "fallback": bool, "reason": BindingFallbackReason | None,
         "model": str, "effort": str | None, "maxOutputTokens": int | None,
         "resolvedMaxOutputTokens": int, "provider": dict, "entry": dict}``
    - Missing profile:
      ``{"ok": False, "errorKind": "missing-profile", "profileId": str}``
    - Policy rejection (``'strict'`` or callback ``{"action": "reject"}``):
      ``{"ok": False, "errorKind": "rejected", "reason": BindingFallbackReason,
         "model": str, "effort": str | None, "supportedEfforts": list[str]}``
    - Invalid custom callback decision or callback exception:
      ``{"ok": False, "errorKind": "invalid-fallback", "reason": BindingFallbackReason,
         "details": dict}``
    """
    profile = surface.profiles.get(profile_id)
    if profile is None:
        return {"ok": False, "errorKind": "missing-profile", "profileId": profile_id}

    ab = current_binding if isinstance(current_binding, dict) else {}
    raw_model = ab.get("model")
    cur_model = raw_model if isinstance(raw_model, str) and raw_model else profile.models["default"]
    raw_eff = ab.get("effort")
    cur_effort = raw_eff if isinstance(raw_eff, str) and raw_eff else None
    raw_max = ab.get("maxOutputTokens")
    cur_max_out = raw_max if type(raw_max) is int and raw_max > 0 else None

    allowed_models = _allowed_models_of(profile)
    found = _lookup_catalog_entry(surface.providers, cur_model) if cur_model in allowed_models else None

    reason: BindingFallbackReason | None = None
    supported_efforts: list[str] = []
    if found is None:
        reason = "model-unavailable"
    else:
        cur_prov, cur_entry = found
        supported_efforts = list(cur_entry.get("reasoningEfforts") or ())
        if cur_effort is not None and (not is_reasoning_effort(cur_effort) or cur_effort not in supported_efforts):
            reason = "effort-unsupported"
        else:
            clamped_opt, resolved_max = _resolved_max_out_for(profile, cur_entry, cur_max_out)
            return {
                "ok": True,
                "fallback": False,
                "reason": None,
                "model": cur_model,
                "effort": cur_effort,
                "maxOutputTokens": clamped_opt,
                "resolvedMaxOutputTokens": resolved_max,
                "provider": cur_prov,
                "entry": cur_entry,
            }

    assert reason is not None
    if policy == "strict":
        return {
            "ok": False,
            "errorKind": "rejected",
            "reason": reason,
            "model": cur_model,
            "effort": cur_effort,
            "supportedEfforts": supported_efforts,
        }

    default_target_model = cur_model if reason == "effort-unsupported" else profile.models["default"]

    if policy == "fallback":
        target_found = (
            _lookup_catalog_entry(surface.providers, default_target_model)
            if default_target_model in allowed_models
            else None
        )
        if target_found is None:
            return {
                "ok": False,
                "errorKind": "rejected",
                "reason": reason,
                "model": cur_model,
                "effort": cur_effort,
                "supportedEfforts": supported_efforts,
            }
        t_prov, t_entry = target_found
        t_effort = resolve_fallback_effort(profile, t_entry)
        t_max_opt, t_resolved_max = _resolved_max_out_for(profile, t_entry, cur_max_out)
        return {
            "ok": True,
            "fallback": True,
            "reason": reason,
            "model": default_target_model,
            "effort": t_effort,
            "maxOutputTokens": t_max_opt,
            "resolvedMaxOutputTokens": t_resolved_max,
            "provider": t_prov,
            "entry": t_entry,
        }

    # Custom synchronous resolver callback
    live_defaults = (
        clone_model_defaults_snapshot(live_defaults_cache)
        if live_defaults_cache is not None
        else project_model_defaults(surface)
    )
    ctx = _FallbackContext({
        "reason": reason,
        "phase": phase,
        "sessionId": session_id,
        "conversationId": conversation_id,
        "profileId": profile_id,
        "currentBinding": {
            "model": cur_model,
            "effort": cur_effort,
            "maxOutputTokens": cur_max_out,
        },
        "liveDefaults": live_defaults,
    })

    def _invalid(extra: dict[str, Any] | None = None) -> dict[str, Any]:
        details: dict[str, Any] = {
            "phase": phase,
            "reason": reason,
            "sessionId": session_id,
            "conversationId": conversation_id,
            "profileId": profile_id,
        }
        if extra:
            details.update(extra)
        return {
            "ok": False,
            "errorKind": "invalid-fallback",
            "reason": reason,
            "details": details,
        }

    try:
        decision = policy(ctx)
    except Exception as exc:
        return _invalid({"cause": str(exc)})

    if inspect.isawaitable(decision):
        close_fn = getattr(decision, "close", None)
        if callable(close_fn):
            try:
                close_fn()
            except Exception:
                pass
        return _invalid({"cause": "bindingFallback resolver must be synchronous"})

    if not isinstance(decision, dict):
        return _invalid({"cause": "decision must be an object"})

    action = decision.get("action")
    if action == "reject":
        if set(decision) != {"action"}:
            return _invalid({"unknownFields": sorted(set(decision) - {"action"})})
        return {
            "ok": False,
            "errorKind": "rejected",
            "reason": reason,
            "model": cur_model,
            "effort": cur_effort,
            "supportedEfforts": supported_efforts,
        }

    if action != "fallback":
        return _invalid({"action": action})

    allowed_keys = {"action", "model", "effort", "maxOutputTokens", "max_output_tokens"}
    unknown = set(decision) - allowed_keys
    if unknown:
        return _invalid({"unknownFields": sorted(unknown)})
    if "maxOutputTokens" in decision and "max_output_tokens" in decision:
        return _invalid({"field": "maxOutputTokens"})

    if "model" in decision:
        raw_dec_model = decision["model"]
        if not isinstance(raw_dec_model, str) or not raw_dec_model:
            return _invalid({"field": "model", "model": raw_dec_model})
        chosen_model = raw_dec_model
    else:
        chosen_model = default_target_model

    if chosen_model not in allowed_models:
        return _invalid({"field": "model", "model": chosen_model, "allowedModels": allowed_models})
    target_found = _lookup_catalog_entry(surface.providers, chosen_model)
    if target_found is None:
        return _invalid({"field": "model", "model": chosen_model})
    t_prov, t_entry = target_found
    t_supported = list(t_entry.get("reasoningEfforts") or ())

    if "effort" in decision:
        dec_eff = decision["effort"]
        if dec_eff is None:
            chosen_effort: str | None = None
        elif isinstance(dec_eff, str) and is_reasoning_effort(dec_eff) and dec_eff in t_supported:
            chosen_effort = dec_eff
        else:
            return _invalid({
                "field": "effort",
                "effort": dec_eff,
                "model": chosen_model,
                "supportedEfforts": t_supported,
            })
    else:
        chosen_effort = resolve_fallback_effort(profile, t_entry)

    entry_max = int(t_entry["maxOutputTokens"])
    has_max_key = ("maxOutputTokens" in decision) or ("max_output_tokens" in decision)
    if has_max_key:
        dec_max = decision["maxOutputTokens"] if "maxOutputTokens" in decision else decision["max_output_tokens"]
        if dec_max is None:
            chosen_max_opt: int | None = None
        elif type(dec_max) is int and 1 <= dec_max <= entry_max:
            chosen_max_opt = dec_max
        else:
            return _invalid({
                "field": "maxOutputTokens",
                "maxOutputTokens": dec_max,
                "limit": entry_max,
            })
    else:
        chosen_max_opt = min(cur_max_out, entry_max) if cur_max_out is not None else None

    _, resolved_max = _resolved_max_out_for(profile, t_entry, chosen_max_opt)
    return {
        "ok": True,
        "fallback": True,
        "reason": reason,
        "model": chosen_model,
        "effort": chosen_effort,
        "maxOutputTokens": chosen_max_opt,
        "resolvedMaxOutputTokens": resolved_max,
        "provider": t_prov,
        "entry": t_entry,
    }


def raise_for_binding_fallback_failure(
    res: dict[str, Any],
    *,
    phase: BindingFallbackPhase,
    session_id: str,
    conversation_id: str,
    profile_id: str,
) -> None:
    """Raise the canonical phase-appropriate ``ServiceError`` for a failed ``resolve_binding_with_fallback``."""
    kind = res.get("errorKind")
    if kind == "missing-profile":
        if phase == "surface_update":
            raise ServiceError("surface-in-use", 409, {"sessionId": session_id, "profileId": profile_id})
        if phase == "rebind":
            raise ServiceError("profile-not-found", 404, {"profileId": profile_id})
        raise ServiceError("implementation-incompatible", 409, {"missingProfiles": [profile_id]})

    if kind == "invalid-fallback":
        raise ServiceError("invalid-fallback-binding", 400, res.get("details"))

    reason = res.get("reason")
    model = res.get("model")
    effort = res.get("effort")
    supported = res.get("supportedEfforts") or []

    if phase == "surface_update":
        if reason == "effort-unsupported":
            raise ServiceError(
                "effort-in-use",
                409,
                {
                    "sessionId": session_id,
                    "conversationId": conversation_id,
                    "profileId": profile_id,
                    "model": model,
                    "effort": effort,
                    "supportedEfforts": list(supported),
                },
            )
        raise ServiceError(
            "model-in-use",
            409,
            {
                "sessionId": session_id,
                "conversationId": conversation_id,
                "profileId": profile_id,
                "model": model,
            },
        )

    if phase == "rebind":
        if reason == "effort-unsupported":
            raise ServiceError(
                "effort-not-allowed",
                400,
                {
                    "effort": effort,
                    "model": model,
                    "supportedEfforts": list(supported),
                },
            )
        raise ServiceError("invalid-model", 400, {"model": model})

    details: dict[str, Any] = {
        "reason": reason,
        "conversationId": conversation_id,
        "profileId": profile_id,
        "model": model,
    }
    if reason == "effort-unsupported":
        details["effort"] = effort
        details["supportedEfforts"] = list(supported)
    raise ServiceError("implementation-incompatible", 409, details)


def materialize_resolved_binding(
    active_binding: dict[str, Any],
    resolved: dict[str, Any],
) -> tuple[dict[str, Any], bool, BindingFallbackReason | None]:
    """Return ``(next_active_binding, changed, fallback_reason)`` for write-boundary materialization."""
    next_b = clone(active_binding) if isinstance(active_binding, dict) else {}
    changed = False

    if next_b.get("model") != resolved["model"]:
        next_b["model"] = resolved["model"]
        changed = True

    old_raw_eff = next_b.get("effort")
    old_eff = old_raw_eff if isinstance(old_raw_eff, str) and old_raw_eff else None
    new_eff = resolved["effort"]
    if old_eff != new_eff:
        next_b["effort"] = new_eff
        changed = True

    old_raw_max = next_b.get("maxOutputTokens")
    old_max = old_raw_max if type(old_raw_max) is int and old_raw_max > 0 else None
    new_max = resolved["maxOutputTokens"]
    if old_max != new_max:
        if new_max is None:
            next_b.pop("maxOutputTokens", None)
        else:
            next_b["maxOutputTokens"] = new_max
        changed = True

    fb_reason: BindingFallbackReason | None = resolved["reason"] if resolved.get("fallback") else None
    return next_b, changed, fb_reason


__all__ = [
    "BindingFallbackContext",
    "BindingFallbackDecision",
    "BindingFallbackPhase",
    "BindingFallbackPolicy",
    "BindingFallbackReason",
    "BindingFallbackResolver",
    "DEFAULT_BINDING_FALLBACK",
    "materialize_resolved_binding",
    "normalize_binding_fallback",
    "project_model_defaults",
    "raise_for_binding_fallback_failure",
    "resolve_binding_with_fallback",
    "resolve_fallback_effort",
]
