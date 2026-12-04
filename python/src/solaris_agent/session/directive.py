"""Orthogonal Directive = Control x BehaviorSet validation, single-flight execution, and follow-up drain."""

import asyncio
import hashlib
import json
from typing import Any

from ..definitions.config_options import is_reasoning_effort
from ..definitions.provider import model_supports_image
from ..definitions.skill import is_valid_skill_id
from ..errors import ServiceError
from ..records.attempt import attempt_change
from ..records.conversation import (
    conversation_change,
    directive_change,
    directive_key,
    inbox_change,
    load_conversation_messages,
    load_conversation_turns,
    load_pending_directives,
    maybe_reset_foreground_on_close,
    message_change,
    pending_directive_change,
    turn_change,
)
from ..records.interaction import load_interactions
from ..records.media import parts_plain_text, persist_content_parts, validate_content_parts
from ..runtime.collaboration.inbox import load_queued_inbox
from ..runtime.context.selection import resolve_effective_effort, validate_model_for_profile
from ..runtime.execution.boundary import apply_binding_behaviors
from ..runtime.tools.records import call_change, error_content
from ..surface.skills import resolve_profile_allowed_skill_ids
from ..surface.snapshot import HostSurfaceSnapshot, compose_turn_surface
from ..surface.tool_pool import pool_boundary_tool_names
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now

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
    }
    raw = json.dumps(doc, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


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
) -> dict[str, Any]:
    """Validate Control, BehaviorSet slot uniqueness, and pre-flight B_next feasibility (Layer 2)."""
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
    pool_boundary: set[str] | None = None
    live_skills = surface.skills if surface is not None else {}
    declared_skills = set(resolve_profile_allowed_skill_ids(profile, live_skills))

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
            if skip_binding_preflight and effort is not None and not is_reasoning_effort(effort):
                raise ServiceError("effort-not-allowed", 400, {"effort": effort})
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
                    presets = profile.instruction_presets or {}
                    if preset not in presets:
                        raise ServiceError("invalid-instruction-preset", 400, {"preset": preset})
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
            if not isinstance(skills, list):
                raise ServiceError("invalid-input", 400, {"field": "skills"})
            for s in skills:
                if not is_valid_skill_id(s):
                    raise ServiceError("invalid-skill-id", 400, {"field": "skills", "skillId": s})
                if s not in live_skills:
                    raise ServiceError("skill-not-registered", 400, {"field": "skills", "skillId": s})
                if s not in declared_skills:
                    raise ServiceError("skill-not-allowed", 400, {"field": "skills", "skillId": s})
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
                preset_name = raw_preset.strip()
                presets = (profile.completion or {}).get("settlePresets")
                if not isinstance(presets, dict) or preset_name not in presets:
                    raise ServiceError(
                        "invalid-settle-preset",
                        400,
                        {"slot": "settlePolicy", "preset": preset_name},
                    )
                normalized.append({"type": "settlePolicy", "preset": preset_name})
            else:
                raise ServiceError("invalid-settle-preset", 400, {"field": "settlePolicy.preset"})

    if control != "cancel" and not skip_binding_preflight:
        cur_binding = clone(conv["activeBinding"])
        if pending_directives:
            for pd in pending_directives:
                if pd.get("control") == "interrupt":
                    pd_b = pd.get("behaviors") or []
                    if pd_b:
                        cur_binding = apply_binding_behaviors(
                            cur_binding,
                            pd_b,
                            providers=providers,
                            profile=profile,
                        )
            for pd in pending_directives:
                if pd.get("control") == "steer":
                    pd_b = pd.get("behaviors") or []
                    if pd_b:
                        cur_binding = apply_binding_behaviors(
                            cur_binding,
                            pd_b,
                            providers=providers,
                            profile=profile,
                        )
            if control == "followUp" and conv.get("lifecycle") != "paused":
                for pd in pending_directives:
                    if pd.get("control") == "followUp":
                        pd_b = pd.get("behaviors") or []
                        if pd_b:
                            cur_binding = apply_binding_behaviors(
                                cur_binding,
                                pd_b,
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


def effective_directive_surface(session: Any, cid: str, control: str) -> HostSurfaceSnapshot:
    """Return turn-pinned composed surface for mid-turn steer/interrupt; live surface otherwise."""
    if control in ("steer", "interrupt"):
        drv = session.drivers.get(cid)
        if drv is not None and drv.is_running and drv._pinned_core is not None:
            return compose_turn_surface(drv._pinned_core, session.surface)
    return session.surface


async def execute_directive_entry(
    session: Any,
    control: str,
    behaviors: list[dict[str, Any]],
    *,
    conversation_id: str | None = None,
    request_id: str | None = None,
    cancel_running_tools: bool = False,
    cascade_children: bool = True,
) -> dict[str, Any]:
    """Unified orthogonal Directive entry with single-flight idempotency and single-batch atomic commits."""
    session._ensure_open()
    cid = conversation_id or session.conversations.foreground().id
    req_id = request_id or new_ref()
    if not isinstance(req_id, str) or not req_id:
        raise ServiceError("invalid-request-id", 400)

    if control == "cancel":
        conv_snap = session.get_conversation(cid)
        if conv_snap is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        prof_snap = session.get_profile(conv_snap["profileKey"])
        parsed_cancel = normalize_and_validate_directive(
            control="cancel",
            behaviors=behaviors,
            conv=conv_snap,
            profile=prof_snap,
            providers=session.providers,
            surface=session.surface,
            options={"cancelRunningTools": cancel_running_tools, "cascadeChildren": cascade_children},
        )
        sf_key = (cid, req_id)
        existing_flight = session._in_flight_directives.get(sf_key)
        if existing_flight is not None:
            first_res = await asyncio.shield(existing_flight)
            if first_res.get("fingerprint") != parsed_cancel["fingerprint"]:
                raise ServiceError("request-id-conflict", 409, {"requestId": req_id})
            return {
                "requestId": req_id,
                "conversationId": cid,
                "control": "cancel",
                "commitSeq": first_res["commitSeq"],
                "replayed": True,
            }
        flight_fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        flight_fut.add_done_callback(lambda f: f.exception() if not f.cancelled() else None)
        session._in_flight_directives[sf_key] = flight_fut
        try:
            def _check_cancel_replay() -> dict[str, Any] | None:
                existing_d = session.journal.records.get(directive_key(cid, req_id))
                if isinstance(existing_d, dict):
                    if existing_d.get("fingerprint") != parsed_cancel["fingerprint"]:
                        raise ServiceError("request-id-conflict", 409, {"requestId": req_id})
                    return {
                        "requestId": req_id,
                        "conversationId": cid,
                        "control": "cancel",
                        "commitSeq": existing_d["commitSeq"],
                        "fingerprint": parsed_cancel["fingerprint"],
                        "replayed": True,
                    }
                return None

            replayed = await session.run_with_commit_lock(_check_cancel_replay)
            if replayed is not None:
                if not flight_fut.done():
                    flight_fut.set_result(replayed)
                return {k: v for k, v in replayed.items() if k != "fingerprint"}

            res = await session.cancel_conversation(
                cid,
                cascade_children=cascade_children,
                request_id=req_id,
                fingerprint=parsed_cancel["fingerprint"],
            )
            flight_payload = {**res, "fingerprint": parsed_cancel["fingerprint"]}
            if not flight_fut.done():
                flight_fut.set_result(flight_payload)
            return res
        except BaseException as exc:
            if not flight_fut.done():
                flight_fut.set_exception(exc)
            raise
        finally:
            if session._in_flight_directives.get(sf_key) is flight_fut:
                session._in_flight_directives.pop(sf_key, None)

    session.ensure_compatible()

    sf_key = (cid, req_id)
    existing_flight = session._in_flight_directives.get(sf_key)
    if existing_flight is not None:
        conv_snap = session.get_conversation(cid)
        if conv_snap is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        dir_surf_snap = effective_directive_surface(session, cid, control)
        prof_snap = dir_surf_snap.profiles.get(conv_snap["profileKey"]) or session.get_profile(conv_snap["profileKey"])
        check_parsed = normalize_and_validate_directive(
            control=control,
            behaviors=behaviors,
            conv=conv_snap,
            profile=prof_snap,
            providers=dir_surf_snap.providers,
            surface=dir_surf_snap,
            options={"cancelRunningTools": cancel_running_tools, "cascadeChildren": cascade_children},
            pending_directives=load_pending_directives(session.journal.records, cid, only_queued=True),
        )
        first_res = await asyncio.shield(existing_flight)
        if first_res.get("fingerprint") != check_parsed["fingerprint"]:
            raise ServiceError("request-id-conflict", 409, {"requestId": req_id})
        return {
            "requestId": req_id,
            "conversationId": cid,
            "control": control,
            "commitSeq": first_res["commitSeq"],
            "replayed": True,
            **({"turnId": first_res["turnId"]} if "turnId" in first_res else {}),
        }

    flight_fut = asyncio.get_running_loop().create_future()
    flight_fut.add_done_callback(lambda f: f.exception() if not f.cancelled() else None)
    session._in_flight_directives[sf_key] = flight_fut
    try:
        res = await _execute_directive(
            session,
            cid=cid,
            req_id=req_id,
            control=control,
            behaviors=behaviors,
            cancel_running_tools=cancel_running_tools,
            cascade_children=cascade_children,
        )
        if not flight_fut.done():
            flight_fut.set_result(res)
        return {k: v for k, v in res.items() if k != "fingerprint"}
    except BaseException as exc:
        if not flight_fut.done():
            flight_fut.set_exception(exc)
        raise
    finally:
        if session._in_flight_directives.get(sf_key) is flight_fut:
            session._in_flight_directives.pop(sf_key, None)


async def _execute_directive(
    session: Any,
    *,
    cid: str,
    req_id: str,
    control: str,
    behaviors: list[dict[str, Any]],
    cancel_running_tools: bool,
    cascade_children: bool,
) -> dict[str, Any]:
    cancelled_hitl: list[dict[str, Any]] = []
    should_drain_replay = False
    should_drain_after_commit = False

    def _commit() -> dict[str, Any]:
        nonlocal should_drain_replay, should_drain_after_commit
        conv = session.get_conversation(cid)
        if conv is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        dir_surf = effective_directive_surface(session, cid, control)
        profile = dir_surf.profiles.get(conv["profileKey"]) or session.get_profile(conv["profileKey"])
        prior = session.journal.records.get(directive_key(cid, req_id))
        pending_q = load_pending_directives(session.journal.records, cid, only_queued=True)
        parsed = normalize_and_validate_directive(
            control=control,
            behaviors=behaviors,
            conv=conv,
            profile=profile,
            providers=dir_surf.providers,
            surface=dir_surf,
            options={"cancelRunningTools": cancel_running_tools, "cascadeChildren": cascade_children},
            pending_directives=pending_q,
            skip_binding_preflight=isinstance(prior, dict),
        )

        if isinstance(prior, dict):
            if prior.get("fingerprint") != parsed["fingerprint"]:
                raise ServiceError("request-id-conflict", 409, {"requestId": req_id})
            pd_rec = session.journal.records.get(f"conv:{cid}:pending-directive:{req_id}")
            if (
                isinstance(pd_rec, dict)
                and pd_rec.get("status") == "queued"
                and conv["lifecycle"] == "idle"
                and not session.is_closing(cid)
            ):
                should_drain_replay = True
            return {
                "requestId": req_id,
                "conversationId": cid,
                "control": control,
                "commitSeq": prior["commitSeq"],
                "fingerprint": parsed["fingerprint"],
                "replayed": True,
                **({"turnId": prior["turnId"]} if "turnId" in prior else {}),
            }

        if conv["lifecycle"] == "closed" or session.is_closing(cid):
            raise ServiceError("conversation-closed", 409, {"conversationId": cid})

        drv_check = session.drivers.get(cid)
        if (
            control in ("steer", "interrupt")
            and drv_check is not None
            and drv_check.is_running
            and drv_check._pinned_core is not None
            and drv_check._pinned_core is not session.surface
            and any(b.get("type") in ("model", "effort", "maxOutputTokens") for b in parsed["behaviors"])
        ):
            live_prof = session.surface.profiles.get(conv["profileKey"])
            if live_prof is None:
                raise ServiceError("profile-not-found", 404, {"profileId": conv["profileKey"]})
            live_binding = clone(conv["activeBinding"])
            for pd in pending_q:
                if pd.get("control") == "interrupt" and (pd.get("behaviors") or []):
                    live_binding = apply_binding_behaviors(
                        live_binding,
                        pd["behaviors"],
                        providers=session.surface.providers,
                        profile=live_prof,
                    )
            for pd in pending_q:
                if pd.get("control") == "steer" and (pd.get("behaviors") or []):
                    live_binding = apply_binding_behaviors(
                        live_binding,
                        pd["behaviors"],
                        providers=session.surface.providers,
                        profile=live_prof,
                    )
            live_binding = apply_binding_behaviors(
                live_binding,
                parsed["behaviors"],
                providers=session.surface.providers,
                profile=live_prof,
            )
            live_model = live_binding.get("model", live_prof.models["default"])
            live_effort = "" if live_binding.get("effort") == "" else resolve_effective_effort(live_binding)
            live_max_out = live_binding.get("maxOutputTokens")
            validate_model_for_profile(
                live_prof,
                session.surface.providers,
                live_model,
                effort=live_effort,
                max_output_tokens=live_max_out,
            )

        for b in parsed["behaviors"]:
            if b["type"] == "message" and b.get("parts"):
                b["parts"] = persist_content_parts(b["parts"], session.artifacts_dir)

        stamp = now()
        drv = session._driver_for(cid)

        if conv["lifecycle"] == "idle" and not drv.is_running and not (control == "followUp" and pending_q):
            if control == "interrupt" and not parsed["behaviors"]:
                d_rec = {
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "fingerprint": parsed["fingerprint"],
                    "commitSeq": session.journal.seq + 1,
                    "createdAt": stamp,
                }
                seq = session.commit_changes([directive_change(d_rec)])
                return {
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": control,
                    "commitSeq": seq,
                    "fingerprint": parsed["fingerprint"],
                }

            upd_conv = clone(conv)
            upd_conv["activeBinding"] = apply_binding_behaviors(
                upd_conv["activeBinding"],
                parsed["behaviors"],
                providers=dir_surf.providers,
                profile=profile,
            )
            changes: list[dict[str, Any]] = []
            cursor = upd_conv["messageCount"]
            turn_id = new_ref() if parsed["hasMessage"] else None

            for b in parsed["behaviors"]:
                if b["type"] == "message":
                    changes.append(
                        message_change(
                            cid,
                            {
                                "index": cursor,
                                "role": "user",
                                "content": b["content"],
                                **({"parts": b["parts"]} if b.get("parts") else {}),
                                "turnId": turn_id,
                                "requestId": req_id,
                                "createdAt": stamp,
                            },
                        )
                    )
                    cursor += 1

            upd_conv["messageCount"] = cursor
            upd_conv["updatedAt"] = stamp

            d_rec = {
                "conversationId": cid,
                "requestId": req_id,
                "control": control,
                "fingerprint": parsed["fingerprint"],
                "commitSeq": session.journal.seq + 1,
                "createdAt": stamp,
            }
            if turn_id is not None:
                upd_conv["lifecycle"] = "active"
                upd_conv.pop("pauseReason", None)
                upd_conv.pop("pauseNote", None)
                d_rec["turnId"] = turn_id
                changes.append(
                    turn_change({
                        "turnId": turn_id,
                        "conversationId": cid,
                        "requestId": req_id,
                        "status": "running",
                        "createdAt": stamp,
                    })
                )

            changes.append(conversation_change(upd_conv))
            changes.append(directive_change(d_rec))
            if upd_conv["activeBinding"].get("model") != conv["activeBinding"].get("model"):
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            if turn_id is None:
                seq = session.commit_with_timeline_point(changes, kind="conversation-turn")
            else:
                seq = session.commit_changes(changes)
                drv.start_turn(turn_id=turn_id, request_id=req_id, fresh_turn=True)
            return {
                "requestId": req_id,
                "conversationId": cid,
                "control": control,
                "commitSeq": seq,
                "fingerprint": parsed["fingerprint"],
                **({"turnId": turn_id} if turn_id is not None else {}),
            }

        if conv["lifecycle"] == "paused" and not drv.is_running:
            if control == "interrupt" and not parsed["behaviors"]:
                d_rec = {
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "fingerprint": parsed["fingerprint"],
                    "commitSeq": session.journal.seq + 1,
                    "createdAt": stamp,
                }
                seq = session.commit_changes([directive_change(d_rec)])
                return {
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": control,
                    "commitSeq": seq,
                    "fingerprint": parsed["fingerprint"],
                }

            upd_conv = clone(conv)
            upd_conv["activeBinding"] = apply_binding_behaviors(
                upd_conv["activeBinding"],
                parsed["behaviors"],
                providers=dir_surf.providers,
                profile=profile,
            )
            changes = []
            cursor = upd_conv["messageCount"]
            running_tid = session.journal.active_running_turn_id(cid)
            raw_rt = session.journal.records.get(f"conv:{cid}:turn:{running_tid}") if running_tid else None
            running_turn = raw_rt if isinstance(raw_rt, dict) and raw_rt.get("status") == "running" else None
            turn_id = running_turn["turnId"] if running_turn else new_ref()
            fresh = running_turn is None

            for b in parsed["behaviors"]:
                if b["type"] == "message":
                    changes.append(
                        message_change(
                            cid,
                            {
                                "index": cursor,
                                "role": "user",
                                "content": b["content"],
                                **({"parts": b["parts"]} if b.get("parts") else {}),
                                "turnId": turn_id,
                                "requestId": req_id,
                                "createdAt": stamp,
                            },
                        )
                    )
                    cursor += 1

            upd_conv["messageCount"] = cursor
            upd_conv["updatedAt"] = stamp
            upd_conv["lifecycle"] = "active"
            upd_conv.pop("pauseReason", None)
            upd_conv.pop("pauseNote", None)
            if fresh:
                changes.append(
                    turn_change({
                        "turnId": turn_id,
                        "conversationId": cid,
                        "requestId": req_id,
                        "status": "running",
                        "createdAt": stamp,
                    })
                )

            d_rec = {
                "conversationId": cid,
                "requestId": req_id,
                "control": control,
                "turnId": turn_id,
                "fingerprint": parsed["fingerprint"],
                "commitSeq": session.journal.seq + 1,
                "createdAt": stamp,
            }
            changes.append(conversation_change(upd_conv))
            changes.append(directive_change(d_rec))
            if upd_conv["activeBinding"].get("model") != conv["activeBinding"].get("model"):
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            seq = session.commit_changes(changes)
            drv.start_turn(turn_id=turn_id, request_id=req_id, fresh_turn=fresh)
            return {
                "requestId": req_id,
                "conversationId": cid,
                "control": control,
                "turnId": turn_id,
                "commitSeq": seq,
                "fingerprint": parsed["fingerprint"],
            }

        max_q = session.effective_limits(profile).get("maxQueuedInputs")
        if max_q is not None and control == "followUp":
            if len(pending_q) >= max_q:
                raise ServiceError("queue-full", 429, {"limit": max_q})

        if pending_q:
            max_seq = max(int(d.get("sequence", 0)) for d in pending_q)
            if session._pending_directive_seq < max_seq:
                session._pending_directive_seq = max_seq
        session._pending_directive_seq += 1
        pd_rec: dict[str, Any] = {
            "conversationId": cid,
            "requestId": req_id,
            "control": control,
            "behaviors": parsed["behaviors"],
            "options": parsed["options"],
            "hasMessage": parsed["hasMessage"],
            "status": "queued",
            "sequence": session._pending_directive_seq,
            "createdAt": stamp,
        }
        d_rec = {
            "conversationId": cid,
            "requestId": req_id,
            "control": control,
            "fingerprint": parsed["fingerprint"],
            "commitSeq": session.journal.seq + 1,
            "createdAt": stamp,
        }
        changes = [pending_directive_change(pd_rec), directive_change(d_rec)]

        if control == "interrupt" and parsed["options"]["cancelRunningTools"]:
            hitl_ch, hitl_cancelled = session.interactions.build_cancel_changes_for_conversation(cid)
            changes.extend(hitl_ch)
            cancelled_hitl.extend(hitl_cancelled)

        seq = session.commit_changes(changes)

        if control == "steer":
            drv.enqueue_steer({
                "request_id": req_id,
                "behaviors": parsed["behaviors"],
                "has_message": parsed["hasMessage"],
            })
        elif control == "interrupt":
            drv.enqueue_interrupt({
                "request_id": req_id,
                "behaviors": parsed["behaviors"],
                "cancel_running_tools": parsed["options"]["cancelRunningTools"],
            })
        elif control == "followUp" and conv["lifecycle"] == "idle" and not drv.is_running:
            should_drain_after_commit = True

        return {
            "requestId": req_id,
            "conversationId": cid,
            "control": control,
            "commitSeq": seq,
            "fingerprint": parsed["fingerprint"],
        }

    res = await session.run_with_commit_lock(_commit)
    if cancelled_hitl:
        session.interactions.finalize_settled_records(cancelled_hitl)
    if should_drain_replay or should_drain_after_commit:
        await drain_one_follow_up(session, cid)
    session.notify_state_change()
    return res


async def drain_one_follow_up(session: Any, cid: str) -> None:
    """Drain consecutive leading binding-only directives and at most one message/inbox turn on an idle conversation."""
    if session._closed or session.is_closing(cid):
        return
    if not session.implementation_info()["compatible"]:
        return
    did_commit = False

    def _commit() -> None:
        nonlocal did_commit
        if session._closed or session.is_closing(cid) or not session.implementation_info()["compatible"]:
            return
        conv = session.get_conversation(cid)
        if conv is None or conv["lifecycle"] != "idle":
            return
        drv = session._driver_for(cid)
        if drv.is_running:
            return

        queued = load_pending_directives(session.journal.records, cid, only_queued=True)
        stamp = now()
        orig_model = conv["activeBinding"].get("model")
        profile = session.profiles.get(conv["profileKey"])
        upd_conv = clone(conv)
        changes: list[dict[str, Any]] = []
        absorbed_count = 0
        absorbed_req_ids: set[str] = set()
        message_pd: dict[str, Any] | None = None

        def _prune_driver_queues() -> None:
            if absorbed_req_ids:
                drv._steer_queue[:] = [
                    it for it in drv._steer_queue if it.get("request_id") not in absorbed_req_ids
                ]
                drv._interrupt_queue[:] = [
                    it for it in drv._interrupt_queue if it.get("request_id") not in absorbed_req_ids
                ]
                if not drv._interrupt_queue:
                    drv._interrupt_event.clear()

        for pd in queued:
            behaviors = pd.get("behaviors") or []
            has_msg = bool(pd.get("hasMessage")) or any(
                isinstance(b, dict) and b.get("type") == "message" for b in behaviors
            )
            if not has_msg:
                if behaviors:
                    upd_conv["activeBinding"] = apply_binding_behaviors(
                        upd_conv["activeBinding"],
                        behaviors,
                        providers=session.providers,
                        profile=profile,
                    )
                changes.append(pending_directive_change({**pd, "status": "absorbed", "absorbedAt": stamp}))
                pd_req_id = pd.get("requestId")
                if isinstance(pd_req_id, str) and pd_req_id:
                    absorbed_req_ids.add(pd_req_id)
                absorbed_count += 1
                continue
            message_pd = pd
            break

        if message_pd is not None:
            behaviors = message_pd.get("behaviors") or []
            upd_conv["activeBinding"] = apply_binding_behaviors(
                upd_conv["activeBinding"],
                behaviors,
                providers=session.providers,
                profile=profile,
            )
            changes.append(pending_directive_change({**message_pd, "status": "absorbed", "absorbedAt": stamp}))
            msg_req_id = message_pd.get("requestId")
            if isinstance(msg_req_id, str) and msg_req_id:
                absorbed_req_ids.add(msg_req_id)
            cursor = upd_conv["messageCount"]
            turn_id = new_ref()
            for b in behaviors:
                if isinstance(b, dict) and b.get("type") == "message":
                    changes.append(
                        message_change(
                            cid,
                            {
                                "index": cursor,
                                "role": "user",
                                "content": b["content"],
                                **({"parts": b["parts"]} if b.get("parts") else {}),
                                "turnId": turn_id,
                                "requestId": message_pd["requestId"],
                                "createdAt": stamp,
                            },
                        )
                    )
                    cursor += 1
            upd_conv["messageCount"] = cursor
            upd_conv["lifecycle"] = "active"
            upd_conv.pop("pauseReason", None)
            upd_conv.pop("pauseNote", None)
            upd_conv["updatedAt"] = stamp
            changes.append(
                turn_change({
                    "turnId": turn_id,
                    "conversationId": cid,
                    "requestId": message_pd["requestId"],
                    "status": "running",
                    "createdAt": stamp,
                })
            )
            changes.append(conversation_change(upd_conv))
            if upd_conv["activeBinding"].get("model") != orig_model:
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            session.commit_changes(changes)
            _prune_driver_queues()
            drv.start_turn(turn_id=turn_id, request_id=message_pd["requestId"], fresh_turn=True)
            did_commit = True
            return

        wake_inbox = [m for m in load_queued_inbox(session.journal.records, cid) if m.get("wake") == "always"]
        has_pending_ask_user = (
            any(
                r.get("kind") == "ask_user"
                for r in load_interactions(session.journal.records, conversation_id=cid, status="pending")
            )
            if wake_inbox
            else False
        )
        if wake_inbox and not has_pending_ask_user:
            turn_id = new_ref()
            turn_req_id = f"event_{wake_inbox[0]['messageId'][:12]}"
            upd_conv["lifecycle"] = "active"
            upd_conv.pop("pauseReason", None)
            upd_conv.pop("pauseNote", None)
            upd_conv["updatedAt"] = stamp
            changes.append(
                turn_change({
                    "turnId": turn_id,
                    "conversationId": cid,
                    "requestId": turn_req_id,
                    "status": "running",
                    "createdAt": stamp,
                })
            )
            changes.append(conversation_change(upd_conv))
            if upd_conv["activeBinding"].get("model") != orig_model:
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            session.commit_changes(changes)
            _prune_driver_queues()
            drv.start_turn(turn_id=turn_id, request_id=turn_req_id, fresh_turn=True)
            did_commit = True
            return

        if absorbed_count > 0:
            upd_conv["lifecycle"] = "idle"
            upd_conv["updatedAt"] = stamp
            changes.append(conversation_change(upd_conv))
            if upd_conv["activeBinding"].get("model") != orig_model:
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            session.commit_with_timeline_point(changes, kind="conversation-turn")
            _prune_driver_queues()
            did_commit = True

    try:
        await session.run_with_commit_lock(_commit)
    except Exception:
        return
    if did_commit:
        session.notify_state_change()


async def resume_conversation(session: Any, *, conversation_id: str | None = None) -> dict[str, Any]:
    """Resume a Paused conversation (preserving Tier 1 quotas) or drain queued directives on Idle."""
    session.ensure_compatible()
    cid = conversation_id or session.conversations.foreground().id
    should_drain = False

    def _commit() -> dict[str, Any]:
        nonlocal should_drain
        conv = session.get_conversation(cid)
        if conv is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        if conv["lifecycle"] == "closed" or session.is_closing(cid):
            raise ServiceError("conversation-closed", 409, {"conversationId": cid})
        if conv["lifecycle"] == "idle":
            if load_pending_directives(session.journal.records, cid, only_queued=True):
                should_drain = True
                return {"conversationId": cid, "status": "draining"}
            raise ServiceError("not-paused", 409, {"conversationId": cid, "lifecycle": "idle"})
        if conv["lifecycle"] != "paused":
            raise ServiceError("not-paused", 409, {"conversationId": cid, "lifecycle": conv["lifecycle"]})

        stamp = now()
        running_tid = session.journal.active_running_turn_id(cid)
        raw_rt = session.journal.records.get(f"conv:{cid}:turn:{running_tid}") if running_tid else None
        running_turn = raw_rt if isinstance(raw_rt, dict) and raw_rt.get("status") == "running" else None
        turn_id = running_turn["turnId"] if running_turn else new_ref()
        req_id = running_turn["requestId"] if running_turn else new_ref()
        fresh = running_turn is None

        upd = clone(conv)
        upd["lifecycle"] = "active"
        upd.pop("pauseReason", None)
        upd.pop("pauseNote", None)
        upd["updatedAt"] = stamp
        changes = [conversation_change(upd)]
        if fresh:
            changes.append(
                turn_change({
                    "turnId": turn_id,
                    "conversationId": cid,
                    "requestId": req_id,
                    "status": "running",
                    "createdAt": stamp,
                })
            )
        session.commit_changes(changes)
        session._driver_for(cid).start_turn(turn_id=turn_id, request_id=req_id, fresh_turn=fresh)
        return {"conversationId": cid, "turnId": turn_id, "status": "resumed"}

    res = await session.run_with_commit_lock(_commit)
    if should_drain:
        await session._drain_one_follow_up(cid)
    session.notify_state_change()
    return res


_STOP_ATTEMPT_PURPOSES: frozenset[str] = frozenset({"turn", "compaction", "recall"})


def settle_conversation_for_stop_locked(
    session: Any,
    tid: str,
    *,
    closing: bool,
    stamp: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], bool, bool]:
    """Build atomic stop/close settlement changes for ``tid`` under ``_commit_lock``.

    Settles pending HITL, queued ``pending-directive``, queued ``inbox:*`` (when closing or
    ``ephemeral``), running turns, orphaned pending ``attempt:*`` for
    ``purpose in {'turn', 'compaction', 'recall'}`` (NEVER read-only ``sideband``/``probe``),
    running calls, and unpaired ``assistant(toolCalls)`` without duplicate change IDs.

    Returns ``(changes, cancelled_hitl_records, had_business_settlement, became_closed)``.
    """
    conv = session.get_conversation(tid)
    if conv is None:
        return [], [], False, False

    was_closed = conv.get("lifecycle") == "closed"
    will_be_closed = was_closed or closing or (conv.get("retention") == "ephemeral")
    became_closed = (not was_closed) and will_be_closed

    changes: list[dict[str, Any]] = []
    cancelled_hitl: list[dict[str, Any]] = []
    had_business_settlement = False

    h_ch, h_recs = session.interactions.build_cancel_changes_for_conversation(tid)
    if h_ch:
        changes.extend(h_ch)
        cancelled_hitl.extend(h_recs)
        had_business_settlement = True

    for pd in load_pending_directives(session.journal.records, tid, only_queued=True):
        changes.append(pending_directive_change({**pd, "status": "cancelled", "cancelledAt": stamp}))
        had_business_settlement = True

    if will_be_closed:
        for im in load_queued_inbox(session.journal.records, tid):
            changes.append(inbox_change(tid, {**im, "status": "cancelled", "cancelledAt": stamp}))
            had_business_settlement = True

    active_turn_id = None
    active_req_id = None
    sec = getattr(session.journal, "secondary_meta", None)
    running_turn_ids = (
        list(sec.active_running_turns.get(tid) or ())
        if sec is not None
        else [
            t["turnId"]
            for t in load_conversation_turns(session.journal.records, tid)
            if t.get("status") == "running"
        ]
    )
    for rt_id in running_turn_ids:
        t = session.journal.records.get(f"conv:{tid}:turn:{rt_id}")
        if isinstance(t, dict) and t.get("status") == "running":
            active_turn_id = t["turnId"]
            active_req_id = t.get("requestId")
            changes.append(turn_change({**t, "status": "cancelled", "finishedAt": stamp}))
            had_business_settlement = True

    # Settle orphaned pending attempts ONLY for turn/compaction/recall (never read-only sideband/probe).
    if sec is not None:
        for att_key, att_meta in list(sec.attempts_latest.items()):
            if att_meta.get("status") != "pending":
                continue
            if att_meta.get("conversationId") != tid:
                continue
            if (att_meta.get("purpose") or "turn") not in _STOP_ATTEMPT_PURPOSES:
                continue
            att_seq = sec.latest_non_null_seq.get(att_key)
            if att_seq is None:
                att_seq = sec.latest_seq.get(att_key)
            full_att = (
                session.journal.read_record_at_seq(att_key, att_seq)
                if att_seq is not None and hasattr(session.journal, "read_record_at_seq")
                else None
            )
            if not isinstance(full_att, dict):
                full_att = session.journal.records.get(att_key)
            if (
                isinstance(full_att, dict)
                and full_att.get("status") == "pending"
                and full_att.get("conversationId") == tid
                and (full_att.get("purpose") or "turn") in _STOP_ATTEMPT_PURPOSES
                and isinstance(full_att.get("requestRef"), str)
                and type(full_att.get("number")) is int
            ):
                changes.append(
                    attempt_change({
                        **full_att,
                        "status": "cancelled",
                        "error": {"code": "cancelled"},
                        "finishedAt": stamp,
                    })
                )
                had_business_settlement = True
    else:
        for att_key in list(session.journal.records):
            if not att_key.startswith("attempt:"):
                continue
            full_att = session.journal.records.get(att_key)
            if (
                isinstance(full_att, dict)
                and full_att.get("status") == "pending"
                and full_att.get("conversationId") == tid
                and (full_att.get("purpose") or "turn") in _STOP_ATTEMPT_PURPOSES
                and isinstance(full_att.get("requestRef"), str)
                and type(full_att.get("number")) is int
            ):
                changes.append(
                    attempt_change({
                        **full_att,
                        "status": "cancelled",
                        "error": {"code": "cancelled"},
                        "finishedAt": stamp,
                    })
                )
                had_business_settlement = True

    settled_calls: dict[str, dict[str, Any]] = {}
    running_call_keys = (
        [f"call:{cref}" for cref in list(sec.active_running_calls)]
        if sec is not None
        else [k for k in session.journal.records if k.startswith("call:")]
    )
    for key in running_call_keys:
        val = session.journal.records.get(key)
        if not isinstance(val, dict):
            continue
        if val.get("conversationId") == tid and val.get("status") == "running":
            rc = error_content("cancelled", "Conversation was cancelled.")
            settled_calls[val["callRef"]] = {
                **val,
                "status": "failed",
                "error": {"code": "cancelled"},
                "receiptContent": rc,
                "receiptIsError": True,
                "finishedAt": stamp,
            }
            had_business_settlement = True

    upd = clone(conv)
    cursor = upd["messageCount"]
    if sec is not None:
        unpaired_refs, assistant_indices = sec.find_unpaired_tool_refs(tid)
        msgs = [
            m
            for idx in assistant_indices
            if isinstance((m := session.journal.records.get(f"conv:{tid}:msg:{idx}")), dict)
        ]
        paired_refs: set[str] = set()
    else:
        msgs = load_conversation_messages(session.journal.records, tid)
        paired_refs = {m.get("callRef") for m in msgs if m.get("role") == "tool" and m.get("callRef")}
        unpaired_refs = None

    for m in msgs:
        if m.get("role") == "assistant" and m.get("toolCalls"):
            for tc in m["toolCalls"]:
                cref = tc.get("callRef")
                if cref and cref not in paired_refs and (unpaired_refs is None or cref in unpaired_refs):
                    paired_refs.add(cref)
                    call_obj = settled_calls.get(cref) or session.journal.records.get(f"call:{cref}")
                    if isinstance(call_obj, dict):
                        c_sched = call_obj.get("schedule")
                        if (
                            isinstance(c_sched, dict)
                            and c_sched.get("ack") in ("running", "queued")
                            and c_sched.get("delivered") is not True
                        ):
                            upd_sc = clone(call_obj)
                            upd_sc["schedule"].pop("content", None)
                            upd_sc["schedule"].pop("parts", None)
                            upd_sc["schedule"]["delivered"] = True
                            settled_calls[cref] = upd_sc
                            call_obj = upd_sc
                    rc_parts: list[dict[str, Any]] | None = None
                    if (
                        isinstance(call_obj, dict)
                        and call_obj.get("status") != "running"
                        and isinstance(call_obj.get("receiptContent"), str)
                    ):
                        rc = call_obj["receiptContent"]
                        is_err = bool(call_obj.get("receiptIsError", False))
                        if isinstance(call_obj.get("receiptParts"), list) and call_obj["receiptParts"]:
                            rc_parts = call_obj["receiptParts"]
                    else:
                        rc = error_content("cancelled", "Conversation was cancelled.")
                        is_err = True
                    changes.append(
                        message_change(
                            tid,
                            {
                                "index": cursor,
                                "role": "tool",
                                "content": rc,
                                **({"parts": rc_parts} if rc_parts else {}),
                                "callRef": cref,
                                "callId": tc["id"],
                                "name": tc["name"],
                                "isError": is_err,
                                "turnId": m.get("turnId") or active_turn_id or "cancelled",
                                "requestId": m.get("requestId") or active_req_id or "cancelled",
                                "createdAt": stamp,
                            },
                        )
                    )
                    cursor += 1
                    had_business_settlement = True

    for sc_rec in settled_calls.values():
        changes.append(call_change(sc_rec))

    had_staged = bool(upd.get("stagedBackfills"))
    if will_be_closed:
        drv = session.drivers.get(tid)
        if drv is not None:
            drv._steer_queue.clear()
            drv._interrupt_queue.clear()
            drv._interrupt_event.clear()
            drv._inbox_wake_pending = False

    if was_closed:
        if cursor != conv["messageCount"] or had_staged:
            upd["messageCount"] = cursor
            upd["stagedBackfills"] = []
            upd["updatedAt"] = stamp
            changes.append(conversation_change(upd))
            if had_staged:
                had_business_settlement = True
    else:
        if conv.get("lifecycle") in ("active", "paused"):
            had_business_settlement = True
        upd["messageCount"] = cursor
        upd.pop("pauseReason", None)
        upd.pop("pauseNote", None)
        if will_be_closed:
            if had_staged:
                had_business_settlement = True
            upd["stagedBackfills"] = []
            upd["lifecycle"] = "closed"
            upd["closedAt"] = stamp
        else:
            upd["lifecycle"] = "idle"
        upd["updatedAt"] = stamp
        changes.append(conversation_change(upd))

    return changes, cancelled_hitl, had_business_settlement, became_closed


async def cancel_session_conversation(
    session: Any,
    cid: str,
    *,
    cascade_children: bool = True,
    request_id: str | None = None,
    fingerprint: str | None = None,
    required_ancestor: str | None = None,
) -> dict[str, Any]:
    """Universal cancel: allowed even when drifted, atomic descendant guard, penetrates closed intermediates, never closes persistent."""
    session._ensure_open()
    cancelled_hitl: list[dict[str, Any]] = []
    ephemeral_closed_ids: list[str] = []

    while True:
        def _step_locked() -> tuple[str, list[str], dict[str, Any] | None]:
            conv = session.get_conversation(cid)
            if conv is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
            if required_ancestor is not None:
                if not session.conversations.is_descendant(required_ancestor, cid):
                    raise ServiceError(
                        "not-descendant",
                        403,
                        {"callerId": required_ancestor, "targetId": cid},
                    )

            if cascade_children:
                all_ids = [n["conversationId"] for n in session.conversations._subtree_nodes(cid)]
            else:
                all_ids = [cid]

            live_ids = [
                tid
                for tid in all_ids
                if (
                    ((d := session.drivers.get(tid)) is not None and d.is_running)
                    or session.compactor.is_running(tid)
                )
            ]
            if live_ids:
                return ("quiesce", all_ids, None)

            stamp = now()
            changes: list[dict[str, Any]] = []
            cancelled_convs: list[str] = []
            closed_ephemeral: set[str] = set()

            for tid in all_ids:
                t_conv = session.get_conversation(tid)
                was_closed = t_conv is None or t_conv.get("lifecycle") == "closed"
                c_changes, c_hitl, _c_biz, c_became_closed = settle_conversation_for_stop_locked(
                    session, tid, closing=False, stamp=stamp
                )
                changes.extend(c_changes)
                cancelled_hitl.extend(c_hitl)
                if not was_closed or c_changes:
                    cancelled_convs.append(tid)
                if c_became_closed:
                    closed_ephemeral.add(tid)

            if closed_ephemeral:
                ephemeral_closed_ids.extend(closed_ephemeral)
                fg_ch = maybe_reset_foreground_on_close(
                    session.journal.records, closed_ephemeral, stamp=stamp
                )
                if fg_ch is not None:
                    changes.append(fg_ch)

            if request_id is not None:
                fp = (
                    fingerprint
                    if fingerprint is not None
                    else canonical_directive_fingerprint("cancel", [], {"cascadeChildren": cascade_children})
                )
                changes.append(
                    directive_change({
                        "conversationId": cid,
                        "requestId": request_id,
                        "control": "cancel",
                        "fingerprint": fp,
                        "commitSeq": session.journal.seq + 1,
                        "createdAt": stamp,
                    })
                )

            if changes:
                seq = session.commit_with_timeline_point(changes, kind="conversation-turn")
            else:
                seq = session.journal.seq
            return (
                "done",
                all_ids,
                {
                    "conversationId": cid,
                    "cancelledConversations": cancelled_convs,
                    "commitSeq": seq,
                    **({"requestId": request_id} if request_id is not None else {}),
                },
            )

        action, ids_snapshot, res = await session.run_with_commit_lock(_step_locked)
        if action == "done":
            assert res is not None
            break

        for tid in ids_snapshot:
            drv = session.drivers.get(tid)
            if drv is not None and drv.is_running:
                await drv.abort_for_cancel()
            await session.compactor.cancel_conversation(tid)

    if cancelled_hitl:
        session.interactions.finalize_settled_records(cancelled_hitl)
    session.notify_state_change()
    if ephemeral_closed_ids:
        await session._stop_background_tasks_shielded(ephemeral_closed_ids)
    return res
