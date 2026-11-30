"""Orthogonal Directive = Control x BehaviorSet validation, slot deduplication, and commutative fingerprinting."""

import hashlib
import json
import re
from typing import Any

from ..core.model.selection import validate_model_for_profile
from ..definitions.config_options import is_reasoning_effort
from ..definitions.provider import model_supports_image
from ..errors import ServiceError
from ..records.media import parts_plain_text, validate_content_parts
from ..core.host_surface import HostSurfaceSnapshot, pool_boundary_tool_names
from ..util.json_copy import clone

VALID_CONTROLS = ("followUp", "steer", "interrupt", "cancel")
SINGLETON_SLOTS = (
    "model",
    "effort",
    "maxOutputTokens",
    "instructions",
    "tools",
    "allowAskUser",
    "skills",
    "timeout",
    "settlePolicy",
)
SKILL_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


def canonical_directive_fingerprint(
    control: str,
    behaviors: list[dict[str, Any]],
    options: dict[str, Any],
) -> str:
    """Stable commutative SHA-256 fingerprint for idempotent requestId replay vs 409 request-id-conflict.

    Preserves the order of ``message`` behaviors while normalizing configuration slot behaviors
    commutatively by slot type (P1-4).
    """
    messages: list[Any] = []
    slots: dict[str, Any] = {}
    for b in behaviors:
        btype = b["type"]
        if btype == "message":
            if "parts" in b and isinstance(b["parts"], list):
                messages.append([
                    {"type": "text", "text": p["text"]}
                    if p.get("type") == "text"
                    else {
                        "type": "image",
                        "mediaType": p.get("mediaType"),
                        "bytes": p.get("bytes"),
                        "sha256": p.get("sha256") or p.get("artifactRef"),
                    }
                    for p in b["parts"]
                ])
            else:
                messages.append(b["content"])
        elif btype == "tools":
            slots["tools"] = None if b["tools"] is None else sorted(set(b["tools"]))
        elif btype == "skills":
            slots["skills"] = sorted(set(b["skills"]))
        else:
            slots[btype] = {k: v for k, v in b.items() if k != "type"}

    doc = {
        "control": control,
        "messages": messages,
        "slots": slots,
        "cancelRunningTools": bool(options.get("cancelRunningTools", False)),
        "cascadeChildren": bool(options.get("cascadeChildren", True)),
    }
    raw = json.dumps(doc, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _allowed_skill_ids(profile: Any) -> set[str]:
    knowledge = profile.knowledge if isinstance(profile.knowledge, dict) else {}
    allowed: set[str] = set()
    for sid in knowledge.get("defaultSkills") or ():
        if isinstance(sid, str):
            allowed.add(sid)
    for sid in knowledge.get("onDemandSkills") or ():
        if isinstance(sid, str):
            allowed.add(sid)
    disc = knowledge.get("discoverableSkills")
    if isinstance(disc, dict):
        for entry in disc.get("entries") or ():
            if isinstance(entry, dict) and isinstance(entry.get("id"), str):
                allowed.add(entry["id"])
    return allowed


def normalize_and_validate_directive(
    *,
    control: str,
    behaviors: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    conv: dict[str, Any],
    profile: Any,
    providers: dict[str, dict[str, Any]],
    surface: HostSurfaceSnapshot | None = None,
    options: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Validate Control, BehaviorSet slot uniqueness, and pre-flight B_next feasibility (Layer 2)."""
    if control not in VALID_CONTROLS:
        raise ServiceError("invalid-directive", 400, {"control": control})
    if not isinstance(behaviors, (list, tuple)):
        raise ServiceError("invalid-directive", 400, {"field": "behaviors"})

    # Empty steer/followUp rejected; cancel MUST carry empty behaviors (P1-4 / P1-6)!
    if control == "steer" and len(behaviors) == 0:
        raise ServiceError("invalid-directive", 400, {"reason": "empty-steer"})
    if control == "followUp" and len(behaviors) == 0:
        raise ServiceError("invalid-directive", 400, {"reason": "empty-followup"})
    if control == "cancel" and len(behaviors) != 0:
        raise ServiceError("invalid-directive", 400, {"reason": "cancel-forbids-behaviors"})

    seen_slots: set[str] = set()
    normalized: list[dict[str, Any]] = []
    has_message = False
    has_image_input = False
    pool_boundary: set[str] | None = None
    declared_skills = _allowed_skill_ids(profile)

    for item in behaviors:
        if not isinstance(item, dict) or not isinstance(item.get("type"), str):
            raise ServiceError("invalid-directive", 400)
        btype = item["type"]
        if btype == "message":
            content = item.get("content")
            if isinstance(content, str):
                if not content.strip():
                    raise ServiceError("invalid-directive", 400, {"field": "message.content"})
                has_message = True
                normalized.append({"type": "message", "content": content})
            elif isinstance(content, (list, tuple)):
                norm_parts, part_has_image = validate_content_parts(
                    content,
                    invalid_structure_code="invalid-directive",
                    require_non_empty_content=True,
                )
                has_message = True
                if part_has_image:
                    has_image_input = True
                normalized.append({
                    "type": "message",
                    "content": parts_plain_text(norm_parts),
                    "parts": norm_parts,
                })
            else:
                raise ServiceError("invalid-directive", 400, {"field": "message.content"})
            continue

        if btype not in SINGLETON_SLOTS:
            raise ServiceError("invalid-directive", 400, {"behaviorType": btype})
        if btype in seen_slots:
            raise ServiceError("conflicting-behaviors", 400, {"slot": btype})
        seen_slots.add(btype)

        if btype == "model":
            model = item.get("model")
            if not isinstance(model, str) or not model:
                raise ServiceError("invalid-directive", 400, {"field": "model"})
            normalized.append({"type": "model", "model": model})
        elif btype == "effort":
            effort = item.get("effort")
            if effort is not None and not is_reasoning_effort(effort):
                raise ServiceError("effort-not-allowed", 400, {"effort": effort})
            normalized.append({"type": "effort", "effort": effort})
        elif btype == "maxOutputTokens":
            val = item.get("maxOutputTokens", item.get("max_output_tokens"))
            if type(val) is not int or val < 1:
                raise ServiceError("invalid-sampling", 400, {"field": "maxOutputTokens"})
            normalized.append({"type": "maxOutputTokens", "maxOutputTokens": val})
        elif btype == "instructions":
            inst = item.get("instructions")
            preset = item.get("preset")
            if preset is not None:
                presets = profile.instruction_presets or {}
                if not isinstance(preset, str) or preset not in presets:
                    raise ServiceError("invalid-instructions", 400, {"preset": preset})
                normalized.append({"type": "instructions", "instructions": presets[preset]})
            elif isinstance(inst, str):
                normalized.append({"type": "instructions", "instructions": inst})
            else:
                raise ServiceError("invalid-instructions", 400)
        elif btype == "tools":
            if "tools" not in item:
                raise ServiceError("invalid-directive", 400, {"field": "tools"})
            tools = item["tools"]
            if tools is None:
                normalized.append({"type": "tools", "tools": None})
            elif isinstance(tools, list) and all(isinstance(t, str) for t in tools):
                if pool_boundary is None:
                    if surface is not None:
                        pool_boundary = pool_boundary_tool_names(conv, profile, surface)
                    else:
                        tp = conv.get("toolPool") or {}
                        if tp.get("mode") == "locked":
                            pool_boundary = set(tp.get("tools") or ())
                        else:
                            at = tp.get("allowedTools")
                            pool_boundary = set(profile.tools if at is None else at)
                for t in tools:
                    if t not in pool_boundary:
                        raise ServiceError("tool-outside-pool", 403, {"tool": t})
                normalized.append({"type": "tools", "tools": list(dict.fromkeys(tools))})
            else:
                raise ServiceError("invalid-directive", 400, {"field": "tools"})
        elif btype == "allowAskUser":
            if "allowAskUser" in item and "allow_ask_user" in item:
                raise ServiceError("invalid-directive", 400, {"field": "allowAskUser"})
            val = item.get("allowAskUser", item.get("allow_ask_user"))
            if type(val) is not bool:
                raise ServiceError("invalid-directive", 400, {"field": "allowAskUser"})
            if val is True and (profile.human_interaction or {}).get("allowAskUser") is not True:
                raise ServiceError(
                    "invalid-directive",
                    400,
                    {"field": "allowAskUser", "reason": "disallowed-by-profile"},
                )
            normalized.append({"type": "allowAskUser", "allowAskUser": val})
        elif btype == "skills":
            skills = item.get("skills")
            if not isinstance(skills, list) or any(not isinstance(s, str) for s in skills):
                raise ServiceError("invalid-directive", 400, {"field": "skills"})
            for s in skills:
                if not SKILL_ID_RE.match(s) or s not in declared_skills:
                    raise ServiceError("invalid-directive", 400, {"field": "skills", "skillId": s})
            normalized.append({"type": "skills", "skills": list(dict.fromkeys(skills))})
        elif btype == "timeout":
            dur = item.get("turnDurationMs", item.get("turn_duration_ms"))
            if type(dur) is not int or dur < 1:
                raise ServiceError("invalid-limits", 400, {"field": "turnDurationMs"})
            normalized.append({"type": "timeout", "turnDurationMs": dur})
        elif btype == "settlePolicy":
            extra = set(item) - {"type", "preset"}
            if extra or "preset" not in item:
                raise ServiceError("invalid-directive", 400, {"field": "settlePolicy"})
            raw_preset = item["preset"]
            if raw_preset is None:
                normalized.append({"type": "settlePolicy", "preset": None})
            elif isinstance(raw_preset, str) and raw_preset.strip():
                preset_name = raw_preset.strip()
                presets = (profile.completion or {}).get("settlePresets")
                if not isinstance(presets, dict) or preset_name not in presets:
                    raise ServiceError(
                        "invalid-directive",
                        400,
                        {"slot": "settlePolicy", "preset": preset_name},
                    )
                normalized.append({"type": "settlePolicy", "preset": preset_name})
            else:
                raise ServiceError("invalid-directive", 400, {"field": "settlePolicy.preset"})

    if control != "cancel":
        # Pre-flight validate merged target binding B_next BEFORE any state mutation or stream abort!
        cur_binding = clone(conv["activeBinding"])
        for b in normalized:
            bt = b["type"]
            if bt == "model":
                cur_binding["model"] = b["model"]
            elif bt == "effort":
                # P1-4: Preserve explicit None so cleared effort does NOT fall back to profile.models.defaultEffort!
                cur_binding["effort"] = b["effort"]
            elif bt == "maxOutputTokens":
                cur_binding["maxOutputTokens"] = b["maxOutputTokens"]

        eff_model = cur_binding.get("model", profile.models["default"])
        eff_effort = cur_binding["effort"] if "effort" in cur_binding else profile.models.get("defaultEffort")
        eff_max_out = cur_binding.get("maxOutputTokens")
        _, target_entry, _ = validate_model_for_profile(
            profile,
            providers,
            eff_model,
            effort=eff_effort,
            max_output_tokens=eff_max_out,
        )
        if has_image_input and not model_supports_image(target_entry):
            raise ServiceError(
                "modality-not-supported",
                400,
                {"model": eff_model, "modality": "image"},
            )

    opts = options or {}
    norm_opts = {
        "cancelRunningTools": bool(opts.get("cancelRunningTools", opts.get("cancel_running_tools", False))),
        "cascadeChildren": bool(opts.get("cascadeChildren", opts.get("cascade_children", True))),
    }
    return {
        "control": control,
        "behaviors": normalized,
        "options": norm_opts,
        "hasMessage": has_message,
        "fingerprint": canonical_directive_fingerprint(control, normalized, norm_opts),
    }
