"""Per-session reachable-profile implementationHash computation (P1-2 & P2-2)."""

import hashlib
import json
from typing import Any

from ..definitions.provider import model_binding_hash, split_model


def _profile_snapshot(
    profile: Any,
    providers: dict[str, dict[str, Any]],
    registered_tools: dict[str, Any],
) -> dict[str, Any]:
    """Build deterministic pure-data fingerprint descriptor for one Profile + its tools + models."""
    models_to_hash = set(profile.models.get("allowed") or ())
    models_to_hash.add(profile.models["default"])
    comp_model = ((profile.context or {}).get("compaction") or {}).get("model")
    if isinstance(comp_model, str):
        models_to_hash.add(comp_model)

    model_hashes: dict[str, str] = {}
    for mkey in sorted(models_to_hash):
        pid, mid = split_model(mkey)
        prov = providers.get(pid)
        if prov is None:
            continue
        entry = next((e for e in prov["models"] if e["id"] == mid), None)
        if entry is not None:
            model_hashes[mkey] = model_binding_hash(mkey, prov, entry)

    tool_descs: dict[str, Any] = {}
    for tname in sorted(profile.tools):
        tdef = registered_tools.get(tname)
        if tdef is None:
            continue
        # P1-2 / P1-8: Include full tool parameters JSON Schema, description, usagePrompt, replay, background, approvalPolicy!
        t_pol = tdef.approval_policy
        tool_descs[tname] = {
            "name": tdef.name,
            "description": tdef.description,
            "parameters": tdef.parameters,
            "usagePrompt": tdef.usage_prompt,
            "replay": tdef.replay,
            "idempotent": tdef.idempotent,
            "background": tdef.background,
            "approvalPolicy": (t_pol if isinstance(t_pol, str) else ("dynamic" if t_pol is not None else "never")),
            **({"hasToModelParts": True} if getattr(tdef, "to_model_parts", None) is not None else {}),
        }

    completion = dict(profile.completion)
    if "validate" in completion:
        completion = {k: v for k, v in completion.items() if k != "validate"}
        completion["hasValidate"] = True
    if "onBeforeSettle" in completion:
        completion = {k: v for k, v in completion.items() if k != "onBeforeSettle"}
        completion["hasSettlePolicy"] = True
    if "settlePresets" in completion:
        presets_raw = completion["settlePresets"]
        completion = {k: v for k, v in completion.items() if k != "settlePresets"}
        completion["settlePresetNames"] = (
            sorted(presets_raw.keys()) if isinstance(presets_raw, dict) else []
        )

    hitl = None
    if isinstance(profile.human_interaction, dict):
        hitl = {k: v for k, v in profile.human_interaction.items() if k != "approvalPolicy"}
        if "approvalPolicy" in profile.human_interaction:
            pol = profile.human_interaction["approvalPolicy"]
            hitl["approvalPolicy"] = pol if isinstance(pol, str) else "dynamic"

    return {
        "id": profile.id,
        "instructions": profile.instructions,
        "instructionPresets": profile.instruction_presets,
        "models": profile.models,
        "modelHashes": model_hashes,
        "tools": list(profile.tools),
        "toolDefinitions": tool_descs,
        "deferredTools": list(profile.deferred_tools) if profile.deferred_tools else None,
        "completion": completion,
        "retention": profile.retention,
        "delegation": profile.delegation,
        "toolScheduling": profile.tool_scheduling,
        "background": profile.background,
        "humanInteraction": hitl,
        "knowledge": profile.knowledge,
        "context": profile.context,
        "limits": profile.limits,
        "taskBoard": profile.task_board,
    }


def compute_session_implementation_hash(
    *,
    root_profile_id: str,
    profiles: dict[str, Any],
    providers: dict[str, dict[str, Any]],
    registered_tools: dict[str, Any],
    extra_profile_ids: list[str] | tuple[str, ...] = (),
) -> str:
    """Compute per-session fingerprint over reachable delegation profiles + persisted child profiles.

    Unrelated profiles registered on the server are deliberately excluded (P1-2), while
    host-created non-delegated child profiles persisted in the session ARE included (P2-2).
    """
    visited: set[str] = set()
    queue: list[str] = []
    if root_profile_id:
        queue.append(root_profile_id)
    for pid in extra_profile_ids:
        if pid and pid not in queue:
            queue.append(pid)

    descriptors: dict[str, Any] = {}
    while queue:
        pid = queue.pop(0)
        if pid in visited:
            continue
        visited.add(pid)
        prof = profiles.get(pid)
        if prof is None:
            descriptors[pid] = {"missing": True}
            continue
        descriptors[pid] = _profile_snapshot(prof, providers, registered_tools)
        deleg = prof.delegation
        if isinstance(deleg, dict):
            for allowed_pid in deleg.get("allowedProfiles") or ():
                if allowed_pid not in visited:
                    queue.append(allowed_pid)

    canonical = json.dumps(
        {"version": 2, "rootProfileId": root_profile_id, "profiles": descriptors},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
