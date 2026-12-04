"""Structural per-session active-branch implementationHash (descriptor v7) and referential integrity checks."""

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
from .binding_fallback import (
    DEFAULT_BINDING_FALLBACK,
    BindingFallbackPhase,
    BindingFallbackPolicy,
    project_model_defaults,
    raise_for_binding_fallback_failure,
    resolve_binding_with_fallback,
)

IMPLEMENTATION_DESCRIPTOR_VERSION = 7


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
        # Keep v7 internal descriptor key "maxActiveChildren" encoding maxOpenChildren so
        # existing v0.19.0 v7 volumes open with zero 409 implementation-incompatible.
        structural_deleg = {
            "maxDepth": d.get("maxDepth", 0),
            "maxActiveChildren": d.get("maxOpenChildren", 0),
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


def _apply_pd_binding_delta(
    base: dict[str, Any],
    behaviors: list[dict[str, Any]],
    providers: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Minimal L3 binding delta projector for queued ``pending-directive`` model/effort/maxOutputTokens checks."""
    out = dict(base)
    prev_model = out.get("model")
    has_model = False
    has_effort = False
    for beh in behaviors:
        if not isinstance(beh, dict):
            continue
        btype = beh.get("type")
        if btype == "model" and isinstance(beh.get("model"), str):
            out["model"] = beh["model"]
            has_model = True
        elif btype == "effort":
            out["effort"] = beh.get("effort")
            has_effort = True
        elif btype == "maxOutputTokens":
            val = beh.get("maxOutputTokens")
            if val is None:
                out.pop("maxOutputTokens", None)
            elif type(val) is int:
                out["maxOutputTokens"] = val
    if has_model and not has_effort and out.get("model") != prev_model:
        eff = out.get("effort")
        if isinstance(eff, str) and eff:
            mkey = out.get("model")
            supported: list[str] = []
            if isinstance(mkey, str) and "/" in mkey:
                try:
                    pid, mid = split_model(mkey)
                    prov = providers.get(pid)
                    if prov is not None:
                        entry = next((e for e in prov["models"] if e["id"] == mid), None)
                        if entry is not None:
                            supported = list(entry.get("reasoningEfforts") or ())
                except ServiceError:
                    supported = []
            if eff not in supported:
                out["effort"] = None
    return out


def extract_active_branch_seeds(
    records: dict[str, Any],
    *,
    surface: Any = None,
    binding_fallback: BindingFallbackPolicy = DEFAULT_BINDING_FALLBACK,
    session_id: str = "",
    phase: BindingFallbackPhase = "open",
) -> tuple[str, list[str], list[str]]:
    """Extract ``(root_profile_id, seed_profile_ids, active_conv_models)`` strictly from the active branch.

    When ``surface`` is supplied, resolves each active-branch conversation's effective model
    through ``resolve_binding_with_fallback`` so ``update_surface`` (under ``'fallback'`` /
    custom callback), cold reopen, and ``rewind`` share identical post-fallback seeds.
    Includes closed conversations on the active branch; excludes frozen rewind branches
    and excludes not-yet-applied queued ``PendingDirective`` models.
    """
    meta = records.get(SESSION_META_KEY) or {}
    root_pid = meta.get("rootProfileId", "") if isinstance(meta, dict) else ""
    eff_sid = session_id or (meta.get("sessionId", "") if isinstance(meta, dict) else "")
    seed_profiles: set[str] = set()
    if isinstance(root_pid, str) and root_pid:
        seed_profiles.add(root_pid)
    active_models: set[str] = set()
    defaults_cache = (
        project_model_defaults(surface)
        if (surface is not None and callable(binding_fallback))
        else None
    )

    for key in records:
        if not key.startswith(CONVERSATION_PREFIX):
            continue
        val = records.get(key)
        if not isinstance(val, dict):
            continue
        cid = val.get("conversationId") or key[len(CONVERSATION_PREFIX):]
        pid = val.get("profileKey")
        if isinstance(pid, str) and pid:
            seed_profiles.add(pid)
        binding = val.get("activeBinding")
        if isinstance(binding, dict):
            if surface is not None and isinstance(pid, str) and pid in surface.profiles:
                res = resolve_binding_with_fallback(
                    surface=surface,
                    policy=binding_fallback,
                    phase=phase,
                    session_id=eff_sid,
                    conversation_id=cid,
                    profile_id=pid,
                    current_binding=binding,
                    live_defaults_cache=defaults_cache,
                )
                if res["ok"]:
                    active_models.add(res["model"])
                    continue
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
    """Compute structural implementationHash (descriptor v7) over active-branch ``seedProfileIds`` & ``boundModels``.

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
    *,
    binding_fallback: BindingFallbackPolicy = DEFAULT_BINDING_FALLBACK,
    session_id: str = "",
    phase: BindingFallbackPhase = "open",
) -> dict[str, Any]:
    """Verify active-branch conversations & queued directives using ``binding_fallback`` consistently.

    In ``phase == 'open'``, invalid callback decisions / exceptions never raise; instead they
    mark ``ok = False`` and populate ``invalidFallbackBindings`` so read-only inspection and
    universal ``cancel()`` remain accessible. In write/validation phases (``rewind``, ``rebind``),
    invalid custom callback decisions fail closed with ``400 invalid-fallback-binding``.
    """
    missing_profiles: set[str] = set()
    invalid_models: set[str] = set()
    invalid_efforts: list[dict[str, Any]] = []
    invalid_efforts_seen: set[tuple[str, str, str]] = set()
    invalid_fallback_bindings: list[dict[str, Any]] = []
    missing_inst_presets: set[str] = set()
    missing_settle_presets: set[str] = set()

    meta = records.get(SESSION_META_KEY) or {}
    root_pid = meta.get("rootProfileId", "") if isinstance(meta, dict) else ""
    eff_sid = session_id or (meta.get("sessionId", "") if isinstance(meta, dict) else "")
    if isinstance(root_pid, str) and root_pid and root_pid not in surface.profiles:
        missing_profiles.add(root_pid)

    defaults_cache = project_model_defaults(surface) if callable(binding_fallback) else None

    def _record_binding_result(cid: str, pid: str, res: dict[str, Any]) -> None:
        if res["ok"]:
            return
        if res.get("errorKind") == "invalid-fallback":
            if phase != "open":
                raise_for_binding_fallback_failure(
                    res,
                    phase=phase,
                    session_id=eff_sid,
                    conversation_id=cid,
                    profile_id=pid,
                )
            invalid_fallback_bindings.append(dict(res.get("details") or {}))
            return
        if res.get("reason") == "effort-unsupported":
            m = str(res.get("model") or "")
            e = str(res.get("effort") or "")
            sig = (pid, m, e)
            if sig not in invalid_efforts_seen:
                invalid_efforts_seen.add(sig)
                invalid_efforts.append({
                    "conversationId": cid,
                    "profileId": pid,
                    "model": m,
                    "effort": e,
                    "supportedEfforts": list(res.get("supportedEfforts") or ()),
                })
        else:
            m = res.get("model")
            if isinstance(m, str) and m:
                invalid_models.add(m)

    conv_profile_map: dict[str, str] = {}
    conv_resolved_binding: dict[str, dict[str, Any]] = {}
    for key in sorted(k for k in records if k.startswith(CONVERSATION_PREFIX)):
        val = records.get(key)
        if not isinstance(val, dict):
            continue
        cid = val.get("conversationId") or key[len(CONVERSATION_PREFIX):]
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
        res = resolve_binding_with_fallback(
            surface=surface,
            policy=binding_fallback,
            phase=phase,
            session_id=eff_sid,
            conversation_id=cid,
            profile_id=pid,
            current_binding=binding,
            live_defaults_cache=defaults_cache,
        )
        if res["ok"]:
            conv_resolved_binding[cid] = {
                "model": res["model"],
                "effort": res["effort"],
                **({"maxOutputTokens": res["maxOutputTokens"]} if res["maxOutputTokens"] is not None else {}),
            }
        else:
            conv_resolved_binding[cid] = dict(binding)
            _record_binding_result(cid, pid, res)
        inst_preset = binding.get("instructionPreset")
        if isinstance(inst_preset, str) and inst_preset:
            if inst_preset not in (prof.instruction_presets or {}):
                missing_inst_presets.add(inst_preset)
        settle_preset = binding.get("settlePreset")
        if isinstance(settle_preset, str) and settle_preset:
            if settle_preset not in ((prof.completion or {}).get("settlePresets") or {}):
                missing_settle_presets.add(settle_preset)

    queued_by_conv: dict[str, list[dict[str, Any]]] = {}
    for pd in load_pending_directives(records, only_queued=True):
        cid = pd.get("conversationId")
        if isinstance(cid, str) and cid:
            queued_by_conv.setdefault(cid, []).append(pd)

    for cid, pds in queued_by_conv.items():
        pid = conv_profile_map.get(cid)
        prof = surface.profiles.get(pid) if isinstance(pid, str) else None
        if prof is None or not isinstance(pid, str):
            continue
        proj = dict(conv_resolved_binding.get(cid) or {"model": prof.models["default"]})
        for pd in pds:
            next_b = pd.get("nextBinding")
            if isinstance(next_b, dict):
                nb_res = resolve_binding_with_fallback(
                    surface=surface,
                    policy=binding_fallback,
                    phase=phase,
                    session_id=eff_sid,
                    conversation_id=cid,
                    profile_id=pid,
                    current_binding=next_b,
                    live_defaults_cache=defaults_cache,
                )
                if nb_res["ok"]:
                    proj = {
                        "model": nb_res["model"],
                        "effort": nb_res["effort"],
                        **({"maxOutputTokens": nb_res["maxOutputTokens"]} if nb_res["maxOutputTokens"] is not None else {}),
                    }
                else:
                    _record_binding_result(cid, pid, nb_res)
                nb_ip = next_b.get("instructionPreset")
                if isinstance(nb_ip, str) and nb_ip and nb_ip not in (prof.instruction_presets or {}):
                    missing_inst_presets.add(nb_ip)
                nb_sp = next_b.get("settlePreset")
                if isinstance(nb_sp, str) and nb_sp and nb_sp not in ((prof.completion or {}).get("settlePresets") or {}):
                    missing_settle_presets.add(nb_sp)

            behaviors = [b for b in (pd.get("behaviors") or ()) if isinstance(b, dict)]
            has_binding_delta = any(
                b.get("type") in ("model", "effort", "maxOutputTokens") for b in behaviors
            )
            if has_binding_delta:
                proj = _apply_pd_binding_delta(proj, behaviors, surface.providers)
                pd_res = resolve_binding_with_fallback(
                    surface=surface,
                    policy=binding_fallback,
                    phase=phase,
                    session_id=eff_sid,
                    conversation_id=cid,
                    profile_id=pid,
                    current_binding=proj,
                    live_defaults_cache=defaults_cache,
                )
                if pd_res["ok"]:
                    proj = {
                        "model": pd_res["model"],
                        "effort": pd_res["effort"],
                        **({"maxOutputTokens": pd_res["maxOutputTokens"]} if pd_res["maxOutputTokens"] is not None else {}),
                    }
                else:
                    _record_binding_result(cid, pid, pd_res)

            for beh in behaviors:
                btype = beh.get("type")
                if btype == "instructions":
                    preset = beh.get("preset")
                    if isinstance(preset, str) and preset:
                        if preset not in (prof.instruction_presets or {}):
                            missing_inst_presets.add(preset)
                elif btype == "settlePolicy":
                    preset = beh.get("preset")
                    if isinstance(preset, str) and preset:
                        if preset not in ((prof.completion or {}).get("settlePresets") or {}):
                            missing_settle_presets.add(preset)

    ok = not (
        missing_profiles
        or invalid_models
        or invalid_efforts
        or invalid_fallback_bindings
        or missing_inst_presets
        or missing_settle_presets
    )
    out: dict[str, Any] = {
        "ok": ok,
        "missingProfiles": sorted(missing_profiles),
        "invalidModels": sorted(invalid_models),
        "missingInstructionPresets": sorted(missing_inst_presets),
        "missingSettlePresets": sorted(missing_settle_presets),
    }
    if invalid_efforts:
        out["invalidEfforts"] = invalid_efforts
    if invalid_fallback_bindings:
        out["invalidFallbackBindings"] = invalid_fallback_bindings
    return out
