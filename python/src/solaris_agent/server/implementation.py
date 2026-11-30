"""Per-session reachable-profile implementationHash computation (descriptor version 5)."""

import hashlib
import json
from typing import Any

from ..definitions.provider import model_binding_hash, split_model
from ..definitions.tool import tool_descriptor

IMPLEMENTATION_DESCRIPTOR_VERSION = 5


def _profile_snapshot(
    profile: Any,
    providers: dict[str, dict[str, Any]],
    core_tools: dict[str, Any],
) -> dict[str, Any]:
    """Build deterministic pure-data fingerprint descriptor for one Profile + its core tools + models."""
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
        tdef = core_tools.get(tname)
        if tdef is None:
            continue
        tool_descs[tname] = tool_descriptor(tdef)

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
        "toolPool": profile.tool_pool,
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
    workspace_instructions: str | None = None,
) -> str:
    """Compute per-session core fingerprint (descriptor version 5) over reachable profiles & core tools.

    Excludes unrelated server profiles and ALL dynamic ``tool_groups`` (group load/unload/reconnect
    NEVER triggers ``409 implementation-incompatible``).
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

    doc: dict[str, Any] = {
        "version": IMPLEMENTATION_DESCRIPTOR_VERSION,
        "rootProfileId": root_profile_id,
        "profiles": descriptors,
    }
    if workspace_instructions is not None:
        doc["workspaceInstructions"] = workspace_instructions

    canonical = json.dumps(
        doc,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
