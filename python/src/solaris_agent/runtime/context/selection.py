"""Model catalog resolution, whitelist validation, and reasoning effort checks."""

from typing import Any

from ...definitions.config_options import is_reasoning_effort
from ...definitions.provider import split_model
from ...errors import ServiceError
from ...records.conversation import compaction_key
from ...records.timeline import (
    checked_timeline,
    is_seq_visible_in_branch,
    visible as timeline_visible,
)

UNSET_BINDING_FIELD: Any = object()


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


def allowed_models_for_profile(profile: Any) -> list[str]:
    allowed = profile.models.get("allowed")
    if allowed is not None:
        return list(allowed)
    return [profile.models["default"]]


def validate_model_for_profile(
    profile: Any,
    providers: dict[str, dict[str, Any]],
    model_key: str,
    *,
    effort: str | None = None,
    max_output_tokens: int | None = None,
) -> tuple[dict[str, Any], dict[str, Any], int]:
    """Validate model against profile whitelist, reasoningEfforts, and explicit maxOutputTokens."""
    allowed_models = allowed_models_for_profile(profile)
    if model_key not in allowed_models:
        raise ServiceError(
            "model-not-allowed",
            400,
            {"model": model_key, "allowedModels": allowed_models},
        )

    provider, entry = lookup_catalog_model(providers, model_key)
    supported = list(entry.get("reasoningEfforts") or ())

    if effort is not None:
        if not is_reasoning_effort(effort) or effort not in supported:
            raise ServiceError(
                "effort-not-allowed",
                400,
                {"effort": effort, "model": model_key, "supportedEfforts": supported},
            )

    entry_max = int(entry["maxOutputTokens"])
    if max_output_tokens is not None:
        if type(max_output_tokens) is not int or max_output_tokens < 1 or max_output_tokens > entry_max:
            raise ServiceError(
                "invalid-sampling",
                400,
                {"maxOutputTokens": max_output_tokens, "limit": entry_max},
            )
        resolved_max_out = max_output_tokens
    else:
        prof_max = profile.models.get("maxOutputTokens")
        resolved_max_out = min(int(prof_max), entry_max) if prof_max is not None else entry_max
    return provider, entry, resolved_max_out


def resolve_initial_binding(
    profile: Any,
    providers: dict[str, dict[str, Any]],
    *,
    requested_model: Any = None,
    effort: Any = UNSET_BINDING_FIELD,
    max_output_tokens: Any = UNSET_BINDING_FIELD,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """Unified birth-time binding resolver shared by createSession, conversations.create, and spawn."""
    if requested_model is None:
        chosen_model = profile.models["default"]
    else:
        if not isinstance(requested_model, str) or not requested_model:
            raise ServiceError("invalid-arguments", 400, {"field": "model"})
        chosen_model = requested_model

    allowed_models = allowed_models_for_profile(profile)
    if chosen_model not in allowed_models:
        raise ServiceError(
            "model-not-allowed",
            400,
            {"model": chosen_model, "allowedModels": allowed_models},
        )

    provider, entry = lookup_catalog_model(providers, chosen_model)
    supported = list(entry.get("reasoningEfforts") or ())
    entry_max = int(entry["maxOutputTokens"])

    binding: dict[str, Any] = {"model": chosen_model}

    if effort is UNSET_BINDING_FIELD:
        def_effort = profile.models.get("defaultEffort")
        if def_effort is not None:
            binding["effort"] = def_effort if def_effort in supported else None
    elif effort is None:
        binding["effort"] = None
    else:
        if not isinstance(effort, str):
            raise ServiceError("invalid-arguments", 400, {"field": "effort"})
        if not is_reasoning_effort(effort) or effort not in supported:
            raise ServiceError(
                "effort-not-allowed",
                400,
                {"effort": effort, "model": chosen_model, "supportedEfforts": supported},
            )
        binding["effort"] = effort

    if max_output_tokens is UNSET_BINDING_FIELD or max_output_tokens is None:
        prof_max = profile.models.get("maxOutputTokens")
        if prof_max is not None:
            binding["maxOutputTokens"] = min(int(prof_max), entry_max)
    else:
        if type(max_output_tokens) is not int or max_output_tokens < 1 or max_output_tokens > entry_max:
            raise ServiceError(
                "invalid-sampling",
                400,
                {"maxOutputTokens": max_output_tokens, "limit": entry_max},
            )
        binding["maxOutputTokens"] = max_output_tokens

    return binding, provider, entry


def resolve_effective_effort(active_binding: dict[str, Any] | None) -> str | None:
    """Single source of truth for runtime/observation effort.

    Strictly reads ``activeBinding["effort"]`` (returning the value only if it is a
    non-empty string, else ``None``) and NEVER falls back to ``profile.models.defaultEffort``.
    """
    if not isinstance(active_binding, dict):
        return None
    raw_eff = active_binding.get("effort")
    return raw_eff if isinstance(raw_eff, str) and raw_eff else None


def resolve_effective_binding(
    profile: Any,
    active_binding: dict[str, Any] | None,
    providers: dict[str, dict[str, Any]] | None = None,
) -> tuple[str, str | None, int | None]:
    """Compute effective ``(model, effort, maxOutputTokens)`` strictly from ``activeBinding`` for views and binding-change diffing."""
    _ = providers  # kept in signature for caller compatibility
    ab = active_binding if isinstance(active_binding, dict) else {}
    raw_model = ab.get("model")
    if isinstance(raw_model, str) and raw_model:
        eff_model = raw_model
    elif profile is not None and isinstance(getattr(profile, "models", None), dict):
        eff_model = str(profile.models.get("default", ""))
    else:
        eff_model = ""

    eff_effort = resolve_effective_effort(ab)
    raw_max = ab.get("maxOutputTokens")
    eff_max: int | None = raw_max if type(raw_max) is int and raw_max > 0 else None
    return eff_model, eff_effort, eff_max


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


def default_compaction_max_output_tokens(entry: dict[str, Any]) -> int:
    """Default ``purpose='compaction'`` output cap: ``min(32_768, entry.maxOut, max(1_024, floor(ctx/4)))``."""
    entry_max = int(entry.get("maxOutputTokens", 4_096))
    entry_ctx = int(entry.get("contextTokens", entry_max))
    target = min(32_768, entry_max, max(1_024, entry_ctx // 4))
    return max(1, min(target, entry_max))


def resolve_input_token_calibration_ratio(
    journal: Any,
    conversation_id: str,
    active_model: str,
    active_model_binding_hash: str | None,
    compaction_view: dict[str, Any] | None,
) -> float:
    """O(1) zero-pread same-branch/same-route/same-compaction-view upward token calibration ratio in ``[1.0, 2.5]``."""
    if journal is None or not hasattr(journal, "secondary_meta"):
        return 1.0
    sec = journal.secondary_meta
    entries = sec.turn_attempts_by_conv.get(conversation_id)
    if not entries:
        return 1.0

    tl_idx = checked_timeline(journal.records)
    vis = timeline_visible(tl_idx)
    target_branch_id = vis["branchId"] if isinstance(vis, dict) else None
    visible_node_seqs = (
        {int(tl_idx["nodes"][nid]["seq"]) for nid in vis["nodes"]}
        if isinstance(vis, dict) and target_branch_id is not None
        else None
    )

    latest_seq: int | None = None
    latest_att: dict[str, Any] | None = None
    for att_seq, att_key in reversed(entries):
        if not is_seq_visible_in_branch(tl_idx, target_branch_id, visible_node_seqs, att_seq):
            continue
        att = sec.attempts_latest.get(att_key)
        if att is None:
            continue
        if sec.attempt_commit_seq.get(att_key) != att_seq:
            continue
        latest_seq = att_seq
        latest_att = att
        break

    if latest_seq is None or latest_att is None:
        return 1.0

    covered_through_seq = 0
    comp_view_commit_seq = 0
    if isinstance(compaction_view, dict):
        raw_cov = compaction_view.get("coveredThroughSeq", compaction_view.get("snapshotSeq", 0))
        if type(raw_cov) is int and raw_cov > 0:
            covered_through_seq = raw_cov
        ck = compaction_key(conversation_id)
        lseq = sec.latest_seq.get(ck)
        if lseq is not None and sec.is_non_null_at(ck, lseq):
            comp_view_commit_seq = lseq
    floor_seq = max(covered_through_seq, comp_view_commit_seq)

    # 1. Must be strictly after both coveredThroughSeq and compactionViewCommitSeq
    if latest_seq <= floor_seq:
        return 1.0

    # 2. Must match current (model, modelBindingHash)
    if latest_att.get("model") != active_model:
        return 1.0
    req_ref = latest_att.get("requestRef")
    if not isinstance(req_ref, str) or not req_ref:
        return 1.0
    req_entry = sec.requests_latest.get(req_ref)
    if req_entry is None:
        return 1.0
    _req_seq, req_meta = req_entry
    req_hash = req_meta.get("modelBindingHash")
    if (
        isinstance(req_hash, str)
        and req_hash
        and isinstance(active_model_binding_hash, str)
        and active_model_binding_hash
        and req_hash != active_model_binding_hash
    ):
        return 1.0

    # 3. Minimum raw static estimate floor (>= 4096 tokens)
    raw_est = req_meta.get("estimatedInputTokens")
    if type(raw_est) is not int or raw_est < 4_096:
        return 1.0

    # 4. Upward-only calibration when actualInput > rawEst
    usage = latest_att.get("usage")
    actual_input = usage.get("input") if isinstance(usage, dict) else None
    if type(actual_input) is not int or actual_input <= raw_est:
        return 1.0

    return min(2.5, max(1.0, actual_input / raw_est))
