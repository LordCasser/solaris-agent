"""Structural per-session active-branch implementationHash (descriptor v6) and referential integrity checks."""

import hashlib
import json
from typing import Any, Iterable

from ..definitions.provider import model_binding_hash, split_model
from ..definitions.tool import DEFAULT_TOOL_GROUP, DEFAULT_TOOL_KIND
from ..errors import ServiceError
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    load_pending_directives,
)

IMPLEMENTATION_DESCRIPTOR_VERSION = 6


def _structural_tool_descriptor(tdef: Any) -> dict[str, Any]:
    """Structural-only core tool descriptor (strips soft prose: description, usagePrompt)."""
    t_pol = tdef.approval_policy
    return {
        "name": tdef.name,
        "parameters": tdef.parameters,
        "kind": tdef.kind if tdef.kind is not None else DEFAULT_TOOL_KIND,
        "group": tdef.group if tdef.group is not None else DEFAULT_TOOL_GROUP,
        "delivery": tdef.delivery,
        "replay": tdef.replay,
        "idempotent": tdef.idempotent,
        "background": tdef.background,
        "approvalPolicy": (
            t_pol if isinstance(t_pol, str) else ("dynamic" if t_pol is not None else "never")
        ),
        "multimodal": getattr(tdef, "to_model_parts", None) is not None,
    }


def _structural_profile_snapshot(profile: Any, core_tools: dict[str, Any]) -> dict[str, Any]:
    """Pure structural contract descriptor for one Profile (strips soft text, knowledge, limits, context, incremental lists)."""
    tool_descs: dict[str, Any] = {}
    for tname in sorted(profile.tools):
        tdef = core_tools.get(tname)
        if tdef is not None:
            tool_descs[tname] = _structural_tool_descriptor(tdef)

    comp = profile.completion or {}
    structural_comp: dict[str, Any] = {
        "mode": comp.get("mode", "open"),
        "hasValidate": "validate" in comp and comp["validate"] is not None,
        "hasSettlePolicy": "onBeforeSettle" in comp and comp["onBeforeSettle"] is not None,
    }
    if "outputSchema" in comp:
        structural_comp["outputSchema"] = comp["outputSchema"]

    structural_deleg: dict[str, Any] | None = None
    if isinstance(profile.delegation, dict):
        d = profile.delegation
        structural_deleg = {
            "maxDepth": d.get("maxDepth", 0),
            "maxActiveChildren": d.get("maxActiveChildren", 0),
            "inheritSkills": d.get("inheritSkills", "none"),
        }
        if "defaultRetention" in d:
            structural_deleg["defaultRetention"] = d["defaultRetention"]
        if "allowCommunication" in d:
            structural_deleg["allowCommunication"] = d["allowCommunication"]

    structural_hitl: dict[str, Any] | None = None
    if isinstance(profile.human_interaction, dict):
        h = profile.human_interaction
        structural_hitl = {}
        for k in ("allowAskUser", "onAskTimeout", "onApprovalTimeout"):
            if k in h:
                structural_hitl[k] = h[k]
        if "approvalPolicy" in h:
            pol = h["approvalPolicy"]
            structural_hitl["approvalPolicy"] = pol if isinstance(pol, str) else "dynamic"

    return {
        "id": profile.id,
        "tools": sorted(profile.tools),
        "deferredTools": sorted(profile.deferred_tools) if profile.deferred_tools else None,
        "toolDefinitions": tool_descs,
        "toolPool": profile.tool_pool,
        "completion": structural_comp,
        "retention": profile.retention,
        "delegation": structural_deleg,
        "toolScheduling": profile.tool_scheduling,
        "background": profile.background,
        "humanInteraction": structural_hitl,
        "taskBoard": profile.task_board,
    }


def extract_active_branch_seeds(records: dict[str, Any]) -> tuple[str, list[str], list[str]]:
    """Extract ``(root_profile_id, seed_profile_ids, active_conv_models)`` strictly from the active branch.

    Includes closed conversations on the active branch; excludes frozen rewind branches
    and excludes not-yet-applied queued ``PendingDirective`` models.
    """
    meta = records.get(SESSION_META_KEY) or {}
    root_pid = meta.get("rootProfileId", "") if isinstance(meta, dict) else ""
    seed_profiles: set[str] = set()
    if isinstance(root_pid, str) and root_pid:
        seed_profiles.add(root_pid)
    active_models: set[str] = set()

    for key in records:
        if not key.startswith(CONVERSATION_PREFIX):
            continue
        val = records.get(key)
        if not isinstance(val, dict):
            continue
        pid = val.get("profileKey")
        if isinstance(pid, str) and pid:
            seed_profiles.add(pid)
        binding = val.get("activeBinding")
        if isinstance(binding, dict):
            mkey = binding.get("model")
            if isinstance(mkey, str) and mkey:
                active_models.add(mkey)

    return root_pid, sorted(seed_profiles), sorted(active_models)


def compute_session_implementation_hash(
    *,
    root_profile_id: str,
    profiles: dict[str, Any],
    providers: dict[str, dict[str, Any]],
    registered_tools: dict[str, Any],
    extra_profile_ids: Iterable[str] = (),
    active_models: Iterable[str] = (),
) -> str:
    """Compute structural implementationHash (descriptor v6) over active-branch ``seedProfileIds`` & ``boundModels``.

    Strips soft text (``workspaceInstructions``, ``instructions``, ``instructionPresets``,
    ``knowledge``, ``limits``, ``context``, tool ``description``/``usagePrompt``, HITL timeouts),
    incremental unused lists (``models.allowed``, ``settlePresets``, ``delegation.allowedProfiles``),
    ``server.skills``, and dynamic ``tool_groups``.
    """
    seed_set: set[str] = set()
    if root_profile_id:
        seed_set.add(root_profile_id)
    for pid in extra_profile_ids:
        if isinstance(pid, str) and pid:
            seed_set.add(pid)

    missing_profiles = sorted(pid for pid in seed_set if pid not in profiles)
    descriptors: dict[str, Any] = {}
    bound_model_keys: set[str] = {m for m in active_models if isinstance(m, str) and m}

    for pid in sorted(seed_set):
        prof = profiles.get(pid)
        if prof is None:
            continue
        descriptors[pid] = _structural_profile_snapshot(prof, registered_tools)
        default_m = prof.models.get("default")
        if isinstance(default_m, str) and default_m:
            bound_model_keys.add(default_m)

    bound_models: dict[str, str] = {}
    for mkey in sorted(bound_model_keys):
        try:
            prov_id, mid = split_model(mkey)
        except ServiceError:
            bound_models[mkey] = "missing"
            continue
        prov = providers.get(prov_id)
        if prov is None:
            bound_models[mkey] = "missing"
            continue
        entry = next((e for e in prov["models"] if e["id"] == mid), None)
        if entry is None:
            bound_models[mkey] = "missing"
            continue
        bound_models[mkey] = model_binding_hash(mkey, prov, entry)

    doc: dict[str, Any] = {
        "version": IMPLEMENTATION_DESCRIPTOR_VERSION,
        "rootProfileId": root_profile_id,
        "missingProfiles": missing_profiles,
        "boundModels": bound_models,
        "profiles": descriptors,
    }
    canonical = json.dumps(
        doc,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def check_active_branch_referential_integrity(
    records: dict[str, Any],
    surface: Any,
) -> dict[str, Any]:
    """Verify active-branch conversations & queued directives reference existing profiles, allowed models, and presets."""
    catalog_models = {
        f"{pid}/{m['id']}"
        for pid, prov in surface.providers.items()
        for m in prov["models"]
    }

    def _model_ok(prof: Any, mkey: str) -> bool:
        if mkey not in catalog_models:
            return False
        allowed = prof.models.get("allowed")
        if allowed is not None:
            return mkey in allowed
        return mkey == prof.models["default"]

    missing_profiles: set[str] = set()
    invalid_models: set[str] = set()
    missing_inst_presets: set[str] = set()
    missing_settle_presets: set[str] = set()

    meta = records.get(SESSION_META_KEY) or {}
    root_pid = meta.get("rootProfileId", "") if isinstance(meta, dict) else ""
    if isinstance(root_pid, str) and root_pid and root_pid not in surface.profiles:
        missing_profiles.add(root_pid)

    conv_profile_map: dict[str, str] = {}
    for key in records:
        if not key.startswith(CONVERSATION_PREFIX):
            continue
        val = records.get(key)
        if not isinstance(val, dict):
            continue
        cid = val.get("conversationId")
        pid = val.get("profileKey")
        if isinstance(cid, str) and isinstance(pid, str):
            conv_profile_map[cid] = pid
        if not isinstance(pid, str) or pid not in surface.profiles:
            if isinstance(pid, str) and pid:
                missing_profiles.add(pid)
            continue
        prof = surface.profiles[pid]
        binding = val.get("activeBinding")
        if not isinstance(binding, dict):
            continue
        mkey = binding.get("model")
        if isinstance(mkey, str) and mkey and not _model_ok(prof, mkey):
            invalid_models.add(mkey)
        inst_preset = binding.get("instructionPreset")
        if isinstance(inst_preset, str) and inst_preset:
            if inst_preset not in (prof.instruction_presets or {}):
                missing_inst_presets.add(inst_preset)
        settle_preset = binding.get("settlePreset")
        if isinstance(settle_preset, str) and settle_preset:
            if settle_preset not in ((prof.completion or {}).get("settlePresets") or {}):
                missing_settle_presets.add(settle_preset)

    for pd in load_pending_directives(records, only_queued=True):
        cid = pd.get("conversationId")
        pid = conv_profile_map.get(cid) if isinstance(cid, str) else None
        prof = surface.profiles.get(pid) if isinstance(pid, str) else None
        if prof is None:
            continue
        for beh in pd.get("behaviors") or ():
            if not isinstance(beh, dict):
                continue
            btype = beh.get("type")
            if btype == "model":
                mkey = beh.get("model")
                if isinstance(mkey, str) and mkey and not _model_ok(prof, mkey):
                    invalid_models.add(mkey)
            elif btype == "instructions":
                preset = beh.get("preset")
                if isinstance(preset, str) and preset:
                    if preset not in (prof.instruction_presets or {}):
                        missing_inst_presets.add(preset)
            elif btype == "settlePolicy":
                preset = beh.get("preset")
                if isinstance(preset, str) and preset:
                    if preset not in ((prof.completion or {}).get("settlePresets") or {}):
                        missing_settle_presets.add(preset)

    ok = not (missing_profiles or invalid_models or missing_inst_presets or missing_settle_presets)
    return {
        "ok": ok,
        "missingProfiles": sorted(missing_profiles),
        "invalidModels": sorted(invalid_models),
        "missingInstructionPresets": sorted(missing_inst_presets),
        "missingSettlePresets": sorted(missing_settle_presets),
    }
