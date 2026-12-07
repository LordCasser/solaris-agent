"""Orthogonal Directive validation, commutative fingerprinting, Joint Preflight, and HITL/unpaired call helpers."""

import asyncio
import hashlib
import json
from typing import Any

from ..definitions.config_options import is_reasoning_effort
from ..definitions.provider import model_supports_image
from ..definitions.skill import is_valid_skill_id
from ..errors import ServiceError
from ..records.conversation import (
    load_conversation_messages,
    message_change,
)
from ..records.interaction import load_interactions
from ..records.media import parts_plain_text, validate_content_parts
from ..runtime.context.selection import resolve_effective_effort, validate_model_for_profile
from ..runtime.execution.boundary import (
    apply_binding_behaviors,
    project_and_validate_binding_with_fallback,
)
from ..runtime.interaction import (
    approval_timeout_receipt,
    ask_user_fail_timeout_receipt,
    ask_user_timeout_receipt,
)
from ..runtime.tools.records import call_change, error_content
from ..surface.binding_fallback import DEFAULT_BINDING_FALLBACK, BindingFallbackPolicy
from ..surface.skills import resolve_profile_allowed_skill_ids
from ..surface.snapshot import HostSurfaceSnapshot, compose_turn_surface
from ..surface.tool_pool import pool_boundary_tool_names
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


def _settle_expired_interaction_call_locked(
    session: Any,
    rec: dict[str, Any],
    *,
    stamp: str,
) -> dict[str, Any] | None:
    """Build terminal CallRecord for an offline-expired pending HITL interaction if still running."""
    c_obj = session._journal.records.get(f"call:{rec['callRef']}")
    if not isinstance(c_obj, dict) or c_obj.get("status") != "running":
        return None
    if rec["kind"] == "tool_approval":
        return {
            **c_obj,
            "status": "failed",
            "error": {"code": "approval-timed-out"},
            "receiptContent": approval_timeout_receipt(),
            "receiptIsError": True,
            "finishedAt": stamp,
        }
    tb = rec.get("timeoutBehavior", "return_timeout_notice")
    rc = ask_user_fail_timeout_receipt() if tb == "fail_tool" else ask_user_timeout_receipt()
    return {
        **c_obj,
        "status": "failed" if rc["isError"] else "succeeded",
        "receiptContent": rc["content"],
        "receiptIsError": rc["isError"],
        **(
            {"error": {"code": "ask-user-timed-out"}}
            if rc["isError"]
            else {"evidence": {"value": rc["value"]}}
        ),
        "finishedAt": stamp,
    }


def _collect_already_settled_hitl_items_locked(
    session: Any,
    cid: str,
    unpaired_refs: set[str],
    already_attached_crefs: set[str],
) -> list[dict[str, Any]]:
    """Collect already-settled HITL interactions (e.g. resolved while paused) whose CallRecord is still running."""
    if not unpaired_refs:
        return []
    items: list[dict[str, Any]] = []
    loop = asyncio.get_running_loop()
    for rec in load_interactions(session._journal.records, conversation_id=cid):
        if rec.get("status") == "pending":
            continue
        cref = rec.get("callRef")
        if not isinstance(cref, str) or cref not in unpaired_refs or cref in already_attached_crefs:
            continue
        c_obj = session._journal.records.get(f"call:{cref}")
        if isinstance(c_obj, dict) and c_obj.get("status") == "running":
            fut: asyncio.Future[dict[str, Any]] = loop.create_future()
            fut.set_result(clone(rec))
            items.append({"call": clone(c_obj), "interaction": clone(rec), "settled": fut})
    return items


def _find_unpaired_tool_refs_locked(session: Any, cid: str) -> tuple[set[str], list[int] | None]:
    sec = getattr(session._journal, "secondary_meta", None)
    if sec is not None:
        return sec.find_unpaired_tool_refs(cid)
    msgs_all = load_conversation_messages(session._journal.records, cid)
    paired_set = {m.get("callRef") for m in msgs_all if m.get("role") == "tool" and m.get("callRef")}
    unpaired = {
        tc["callRef"]
        for m in msgs_all
        if m.get("role") == "assistant" and m.get("toolCalls")
        for tc in m["toolCalls"]
        if tc.get("callRef") and tc["callRef"] not in paired_set
    }
    return unpaired, None


def _build_unpaired_receipt_messages_locked(
    session: Any,
    cid: str,
    *,
    unpaired_refs: set[str],
    assistant_indices: list[int] | None,
    updated_calls: dict[str, dict[str, Any]],
    start_cursor: int,
    fallback_turn_id: str,
    fallback_request_id: str,
    stamp: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    """Build ordered ``role: 'tool'`` receipt messages (and schedule delivered marks) for unpaired calls."""
    if not unpaired_refs:
        return [], [], start_cursor
    if assistant_indices is not None:
        msgs = [
            m
            for idx in assistant_indices
            if isinstance((m := session._journal.records.get(f"conv:{cid}:msg:{idx}")), dict)
        ]
    else:
        msgs = load_conversation_messages(session._journal.records, cid)
    call_mark_changes: list[dict[str, Any]] = []
    receipt_changes: list[dict[str, Any]] = []
    seen: set[str] = set()
    cursor = start_cursor
    for m in msgs:
        if m.get("role") == "assistant" and m.get("toolCalls"):
            for tc in m["toolCalls"]:
                cref = tc.get("callRef")
                if not cref or cref not in unpaired_refs or cref in seen:
                    continue
                seen.add(cref)
                call_obj = updated_calls.get(cref) or session._journal.records.get(f"call:{cref}")
                rc_parts: list[dict[str, Any]] | None = None
                if isinstance(call_obj, dict) and call_obj.get("status") != "running":
                    rc = call_obj.get("receiptContent") or error_content(
                        "interrupted-by-crash", "Recovered terminal call."
                    )
                    is_err = bool(
                        call_obj.get(
                            "receiptIsError",
                            call_obj.get("status") in ("failed", "not-executed"),
                        )
                    )
                    if isinstance(call_obj.get("receiptParts"), list) and call_obj["receiptParts"]:
                        rc_parts = call_obj["receiptParts"]
                else:
                    rc = error_content("interrupted-by-crash", "Tool call interrupted by process crash.")
                    is_err = True
                if isinstance(call_obj, dict):
                    sched = call_obj.get("schedule")
                    if (
                        isinstance(sched, dict)
                        and sched.get("ack") in ("running", "queued")
                        and sched.get("delivered") is not True
                    ):
                        if cref in updated_calls:
                            next_sched = {
                                k: v for k, v in sched.items() if k not in ("content", "parts")
                            }
                            next_sched["delivered"] = True
                            updated_calls[cref]["schedule"] = next_sched
                        else:
                            upd_call = clone(call_obj)
                            upd_call["schedule"].pop("content", None)
                            upd_call["schedule"].pop("parts", None)
                            upd_call["schedule"]["delivered"] = True
                            updated_calls[cref] = upd_call
                            call_mark_changes.append(call_change(upd_call))
                receipt_changes.append(
                    message_change(
                        cid,
                        {
                            "index": cursor,
                            "role": "tool",
                            "content": rc,
                            **({"parts": rc_parts} if rc_parts else {}),
                            "callRef": cref,
                            "callId": tc["id"],
                            "name": tc["name"],
                            "isError": is_err,
                            "turnId": m.get("turnId") or fallback_turn_id,
                            "requestId": m.get("requestId") or fallback_request_id,
                            "createdAt": stamp,
                        },
                    )
                )
                cursor += 1
    return call_mark_changes, receipt_changes, cursor


def canonical_directive_fingerprint(
    control: str,
    behaviors: list[dict[str, Any]],
    options: dict[str, Any],
) -> str:
    """Stable commutative SHA-256 fingerprint for idempotent requestId replay vs 409 request-id-conflict.

    Preserves the order of ``message`` behaviors while normalizing configuration slot behaviors
    commutatively by slot type.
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
        "reclaimQueuedInputs": bool(options.get("reclaimQueuedInputs", control == "cancel")),
    }
    raw = json.dumps(doc, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def normalize_directive_syntax(
    *,
    control: str,
    behaviors: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    options: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Pure-syntax directive normalization and canonical fingerprint (ZERO live-surface checks).

    Validates control rules, structural types, unknown fields, singleton slots, valid skill ID
    syntax, and multimodal image syntax without consulting ``surface.skills``, ``pool_boundary``,
    ``profile.instruction_presets``, ``profile.completion.settlePresets``,
    ``profile.human_interaction.allowAskUser``, or the model catalog so idempotent ``requestId``
    replays remain stable even after surface hot-updates remove previously referenced items.
    """
    if control not in VALID_CONTROLS:
        raise ServiceError("invalid-directive", 400, {"control": control})
    if not isinstance(behaviors, (list, tuple)):
        raise ServiceError("invalid-directive", 400, {"field": "behaviors"})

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
            if effort is not None and not isinstance(effort, str):
                raise ServiceError("invalid-directive", 400, {"field": "effort"})
            normalized.append({"type": "effort", "effort": effort})
        elif btype == "maxOutputTokens":
            val = item.get("maxOutputTokens", item.get("max_output_tokens"))
            if type(val) is not int or val < 1:
                raise ServiceError("invalid-sampling", 400, {"field": "maxOutputTokens"})
            normalized.append({"type": "maxOutputTokens", "maxOutputTokens": val})
        elif btype == "instructions":
            has_preset = "preset" in item
            has_inst = "instructions" in item
            if has_preset and has_inst:
                raise ServiceError("invalid-instructions", 400, {"reason": "preset-and-instructions-conflict"})
            if has_preset:
                preset = item["preset"]
                if preset is None:
                    normalized.append({"type": "instructions", "preset": None})
                elif isinstance(preset, str) and preset:
                    normalized.append({"type": "instructions", "preset": preset})
                else:
                    raise ServiceError("invalid-instruction-preset", 400, {"preset": preset})
            elif has_inst and isinstance(item["instructions"], str):
                normalized.append({"type": "instructions", "instructions": item["instructions"]})
            else:
                raise ServiceError("invalid-instructions", 400)
        elif btype == "tools":
            if "tools" not in item:
                raise ServiceError("invalid-directive", 400, {"field": "tools"})
            tools = item["tools"]
            if tools is None:
                normalized.append({"type": "tools", "tools": None})
            elif isinstance(tools, list) and all(isinstance(t, str) for t in tools):
                normalized.append({"type": "tools", "tools": list(dict.fromkeys(tools))})
            else:
                raise ServiceError("invalid-directive", 400, {"field": "tools"})
        elif btype == "allowAskUser":
            if "allowAskUser" in item and "allow_ask_user" in item:
                raise ServiceError("invalid-directive", 400, {"field": "allowAskUser"})
            val = item.get("allowAskUser", item.get("allow_ask_user"))
            if type(val) is not bool:
                raise ServiceError("invalid-directive", 400, {"field": "allowAskUser"})
            normalized.append({"type": "allowAskUser", "allowAskUser": val})
        elif btype == "skills":
            skills = item.get("skills")
            if not isinstance(skills, list):
                raise ServiceError("invalid-input", 400, {"field": "skills"})
            for s in skills:
                if not is_valid_skill_id(s):
                    raise ServiceError("invalid-skill-id", 400, {"field": "skills", "skillId": s})
            normalized.append({"type": "skills", "skills": list(dict.fromkeys(skills))})
        elif btype == "timeout":
            dur = item.get("turnDurationMs", item.get("turn_duration_ms"))
            if type(dur) is not int or dur < 1:
                raise ServiceError("invalid-limits", 400, {"field": "turnDurationMs"})
            normalized.append({"type": "timeout", "turnDurationMs": dur})
        elif btype == "settlePolicy":
            extra = set(item) - {"type", "preset"}
            if extra or "preset" not in item:
                raise ServiceError("invalid-settle-preset", 400, {"field": "settlePolicy"})
            raw_preset = item["preset"]
            if raw_preset is None:
                normalized.append({"type": "settlePolicy", "preset": None})
            elif isinstance(raw_preset, str) and raw_preset.strip():
                normalized.append({"type": "settlePolicy", "preset": raw_preset.strip()})
            else:
                raise ServiceError("invalid-settle-preset", 400, {"field": "settlePolicy.preset"})

    opts = options or {}
    raw_reclaim = opts.get("reclaimQueuedInputs", opts.get("reclaim_queued_inputs"))
    norm_opts = {
        "cancelRunningTools": bool(opts.get("cancelRunningTools", opts.get("cancel_running_tools", False))),
        "cascadeChildren": bool(opts.get("cascadeChildren", opts.get("cascade_children", True))),
        "reclaimQueuedInputs": (control == "cancel") if raw_reclaim is None else bool(raw_reclaim),
    }
    return {
        "control": control,
        "behaviors": normalized,
        "options": norm_opts,
        "hasMessage": has_message,
        "hasImageInput": has_image_input,
        "fingerprint": canonical_directive_fingerprint(control, normalized, norm_opts),
    }


def validate_directive_against_surface(
    *,
    parsed_syntax: dict[str, Any],
    conv: dict[str, Any],
    profile: Any,
    providers: dict[str, dict[str, Any]],
    surface: HostSurfaceSnapshot | None = None,
    pending_directives: list[dict[str, Any]] | None = None,
    skip_binding_preflight: bool = False,
    binding_fallback: BindingFallbackPolicy = DEFAULT_BINDING_FALLBACK,
    session_id: str = "",
) -> dict[str, Any]:
    """Validate a syntax-normalized directive against live surface, tool pool, profile, and binding preflight."""
    control = parsed_syntax["control"]
    normalized = parsed_syntax["behaviors"]
    has_image_input = bool(parsed_syntax.get("hasImageInput", False))

    pool_boundary: set[str] | None = None
    live_skills = surface.skills if surface is not None else {}
    declared_skills = (
        set(resolve_profile_allowed_skill_ids(profile, live_skills))
        if profile is not None
        else set()
    )

    for b in normalized:
        btype = b["type"]
        if btype == "effort":
            effort = b.get("effort")
            if skip_binding_preflight and effort is not None and not is_reasoning_effort(effort):
                raise ServiceError("effort-not-allowed", 400, {"effort": effort})
        elif btype == "instructions":
            preset = b.get("preset")
            if preset is not None:
                presets = profile.instruction_presets or {}
                if preset not in presets:
                    raise ServiceError("invalid-instruction-preset", 400, {"preset": preset})
        elif btype == "tools":
            tools = b.get("tools")
            if isinstance(tools, list):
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
        elif btype == "allowAskUser":
            if b.get("allowAskUser") is True and (profile.human_interaction or {}).get("allowAskUser") is not True:
                raise ServiceError(
                    "invalid-directive",
                    400,
                    {"field": "allowAskUser", "reason": "disallowed-by-profile"},
                )
        elif btype == "skills":
            for s in b["skills"]:
                if s not in live_skills:
                    raise ServiceError("skill-not-registered", 400, {"field": "skills", "skillId": s})
                if s not in declared_skills:
                    raise ServiceError("skill-not-allowed", 400, {"field": "skills", "skillId": s})
        elif btype == "settlePolicy":
            preset_name = b.get("preset")
            if preset_name is not None:
                presets = (profile.completion or {}).get("settlePresets")
                if not isinstance(presets, dict) or preset_name not in presets:
                    raise ServiceError(
                        "invalid-settle-preset",
                        400,
                        {"slot": "settlePolicy", "preset": preset_name},
                    )

    resolved_binding: dict[str, Any] | None = None
    fallback_reason: str | None = None
    if control != "cancel" and not skip_binding_preflight:
        queued_lists: list[list[dict[str, Any]]] = []
        if pending_directives:
            if conv.get("lifecycle") == "idle" and control == "followUp":
                # Strict persisted FIFO order on idle followUp Joint Preflight (matching configure() and drain).
                for pd in pending_directives:
                    if pd.get("behaviors"):
                        queued_lists.append(list(pd["behaviors"]))
            elif conv.get("lifecycle") == "active":
                for pd in pending_directives:
                    if pd.get("control") == "interrupt" and (pd.get("behaviors") or []):
                        queued_lists.append(list(pd["behaviors"]))
                for pd in pending_directives:
                    if pd.get("control") == "steer" and (pd.get("behaviors") or []):
                        queued_lists.append(list(pd["behaviors"]))
                if control == "followUp":
                    for pd in pending_directives:
                        if pd.get("control") == "followUp" and (pd.get("behaviors") or []):
                            queued_lists.append(list(pd["behaviors"]))

        if surface is not None:
            cur_binding, _, target_entry, _, fallback_reason = project_and_validate_binding_with_fallback(
                base_binding=conv["activeBinding"],
                queued_behavior_lists=queued_lists,
                incoming_behaviors=normalized,
                profile=profile,
                surface=surface,
                binding_fallback=binding_fallback,
                session_id=session_id,
                conversation_id=conv.get("conversationId", ""),
            )
            eff_model = cur_binding.get("model", profile.models["default"])
        else:
            cur_binding = clone(conv["activeBinding"])
            for q_b in queued_lists:
                cur_binding = apply_binding_behaviors(
                    cur_binding,
                    q_b,
                    providers=providers,
                    profile=profile,
                )
            cur_binding = apply_binding_behaviors(
                cur_binding,
                normalized,
                providers=providers,
                profile=profile,
            )
            eff_model = cur_binding.get("model", profile.models["default"])
            eff_effort = "" if cur_binding.get("effort") == "" else resolve_effective_effort(cur_binding)
            eff_max_out = cur_binding.get("maxOutputTokens")
            _, target_entry, _ = validate_model_for_profile(
                profile,
                providers,
                eff_model,
                effort=eff_effort,
                max_output_tokens=eff_max_out,
            )
        resolved_binding = cur_binding
        if has_image_input and not model_supports_image(target_entry):
            raise ServiceError(
                "modality-not-supported",
                400,
                {"model": eff_model, "modality": "image"},
            )

    return {
        "control": control,
        "behaviors": normalized,
        "options": parsed_syntax["options"],
        "hasMessage": parsed_syntax["hasMessage"],
        "fingerprint": parsed_syntax["fingerprint"],
        "resolvedBinding": resolved_binding,
        "fallbackReason": fallback_reason,
    }


def normalize_and_validate_directive(
    *,
    control: str,
    behaviors: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    conv: dict[str, Any],
    profile: Any,
    providers: dict[str, dict[str, Any]],
    surface: HostSurfaceSnapshot | None = None,
    options: dict[str, Any] | None = None,
    pending_directives: list[dict[str, Any]] | None = None,
    skip_binding_preflight: bool = False,
    binding_fallback: BindingFallbackPolicy = DEFAULT_BINDING_FALLBACK,
    session_id: str = "",
) -> dict[str, Any]:
    """Validate Control, BehaviorSet slot uniqueness, and pre-flight B_next feasibility (Layer 2)."""
    parsed_syntax = normalize_directive_syntax(
        control=control,
        behaviors=behaviors,
        options=options,
    )
    return validate_directive_against_surface(
        parsed_syntax=parsed_syntax,
        conv=conv,
        profile=profile,
        providers=providers,
        surface=surface,
        pending_directives=pending_directives,
        skip_binding_preflight=skip_binding_preflight,
        binding_fallback=binding_fallback,
        session_id=session_id,
    )


def effective_directive_surface(session: Any, cid: str, control: str) -> HostSurfaceSnapshot:
    """Return turn-pinned composed surface for mid-turn steer/interrupt; live surface otherwise."""
    if control in ("steer", "interrupt"):
        drv = session.drivers.get(cid)
        if drv is not None and drv.is_running and drv._pinned_core is not None:
            return compose_turn_surface(drv._pinned_core, session._surface)
    return session._surface
