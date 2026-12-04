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
    build_cancelled_inbox_tombstone,
    build_cancelled_pending_directive_tombstone,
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
    turn_key,
)
from ..records.delegation import (
    build_cancelled_delegation_outcome,
    delegation_change,
)
from ..records.interaction import interaction_change, load_interactions
from ..records.media import parts_plain_text, persist_content_parts, validate_content_parts
from ..records.runtime_event import build_delegation_assigned_event, materialize_runtime_event
from ..runtime.collaboration.inbox import load_queued_inbox
from ..runtime.collaboration.settlement import (
    build_close_delegation_settlements,
    build_reclaimed_queued_delegation_settlements,
    build_turn_terminal_delegation_settlements,
    commit_bounded_settlement_batches,
    materialize_staged_events_locked,
)
from ..runtime.context.selection import resolve_effective_effort, validate_model_for_profile
from ..runtime.execution.boundary import (
    apply_binding_behaviors,
    project_and_validate_binding_with_fallback,
)
from ..runtime.execution.recovery import pair_unpaired_calls_locked
from ..runtime.interaction import (
    approval_timeout_receipt,
    ask_user_fail_timeout_receipt,
    ask_user_timeout_receipt,
)
from ..runtime.tools.records import call_change, error_content, is_call_idempotent
from ..surface.binding_fallback import (
    DEFAULT_BINDING_FALLBACK,
    BindingFallbackPolicy,
    materialize_resolved_binding,
    raise_for_binding_fallback_failure,
    resolve_binding_with_fallback,
)
from ..surface.skills import resolve_profile_allowed_skill_ids
from ..surface.snapshot import HostSurfaceSnapshot, compose_turn_surface
from ..surface.tool_pool import pool_boundary_tool_names
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import expired, now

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
    c_obj = session.journal.records.get(f"call:{rec['callRef']}")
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
    for rec in load_interactions(session.journal.records, conversation_id=cid):
        if rec.get("status") == "pending":
            continue
        cref = rec.get("callRef")
        if not isinstance(cref, str) or cref not in unpaired_refs or cref in already_attached_crefs:
            continue
        c_obj = session.journal.records.get(f"call:{cref}")
        if isinstance(c_obj, dict) and c_obj.get("status") == "running":
            fut: asyncio.Future[dict[str, Any]] = loop.create_future()
            fut.set_result(clone(rec))
            items.append({"call": clone(c_obj), "interaction": clone(rec), "settled": fut})
    return items


def _find_unpaired_tool_refs_locked(session: Any, cid: str) -> tuple[set[str], list[int] | None]:
    sec = getattr(session.journal, "secondary_meta", None)
    if sec is not None:
        return sec.find_unpaired_tool_refs(cid)
    msgs_all = load_conversation_messages(session.journal.records, cid)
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
            if isinstance((m := session.journal.records.get(f"conv:{cid}:msg:{idx}")), dict)
        ]
    else:
        msgs = load_conversation_messages(session.journal.records, cid)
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
                call_obj = updated_calls.get(cref) or session.journal.records.get(f"call:{cref}")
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

    resolved_binding: dict[str, Any] | None = None
    fallback_reason: str | None = None
    if control != "cancel" and not skip_binding_preflight:
        queued_lists: list[list[dict[str, Any]]] = []
        if pending_directives:
            for pd in pending_directives:
                if pd.get("control") == "interrupt" and (pd.get("behaviors") or []):
                    queued_lists.append(list(pd["behaviors"]))
            for pd in pending_directives:
                if pd.get("control") == "steer" and (pd.get("behaviors") or []):
                    queued_lists.append(list(pd["behaviors"]))
            if control == "followUp" and conv.get("lifecycle") != "paused":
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
        "fingerprint": canonical_directive_fingerprint(control, normalized, norm_opts),
        "resolvedBinding": resolved_binding,
        "fallbackReason": fallback_reason,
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
    reclaim_queued_inputs: bool | None = None,
) -> dict[str, Any]:
    """Unified orthogonal Directive entry with single-flight idempotency and single-batch atomic commits."""
    session._ensure_open()
    cid = conversation_id or session.conversations.foreground().id
    req_id = request_id or new_ref()
    if not isinstance(req_id, str) or not req_id:
        raise ServiceError("invalid-request-id", 400)
    dir_opts = {
        "cancelRunningTools": cancel_running_tools,
        "cascadeChildren": cascade_children,
        **(
            {"reclaimQueuedInputs": reclaim_queued_inputs}
            if reclaim_queued_inputs is not None
            else {}
        ),
    }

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
            options=dir_opts,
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
            options=dir_opts,
            pending_directives=load_pending_directives(session.journal.records, cid, only_queued=True),
            binding_fallback=getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK),
            session_id=session.session_id,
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
            reclaim_queued_inputs=reclaim_queued_inputs,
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
    reclaim_queued_inputs: bool | None = None,
) -> dict[str, Any]:
    cancelled_hitl: list[dict[str, Any]] = []
    should_drain_replay = False
    should_drain_after_commit = False
    dir_opts = {
        "cancelRunningTools": cancel_running_tools,
        "cascadeChildren": cascade_children,
        **(
            {"reclaimQueuedInputs": reclaim_queued_inputs}
            if reclaim_queued_inputs is not None
            else {}
        ),
    }

    def _commit() -> dict[str, Any]:
        nonlocal should_drain_replay, should_drain_after_commit
        conv = session.get_conversation(cid)
        if conv is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        dir_surf = effective_directive_surface(session, cid, control)
        profile = dir_surf.profiles.get(conv["profileKey"]) or session.get_profile(conv["profileKey"])
        prior = session.journal.records.get(directive_key(cid, req_id))
        pending_q = load_pending_directives(session.journal.records, cid, only_queued=True)
        policy = getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK)
        parsed = normalize_and_validate_directive(
            control=control,
            behaviors=behaviors,
            conv=conv,
            profile=profile,
            providers=dir_surf.providers,
            surface=dir_surf,
            options=dir_opts,
            pending_directives=pending_q,
            skip_binding_preflight=isinstance(prior, dict),
            binding_fallback=policy,
            session_id=session.session_id,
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

        # Joint Preflight for paused(quota_paused): reject any waking directive
        # (everything except cancel and empty interrupt([])) with 429 session-token-quota-reached.
        is_empty_interrupt = control == "interrupt" and not parsed["behaviors"]
        if (
            conv["lifecycle"] == "paused"
            and conv.get("pauseReason") == "quota_paused"
            and not is_empty_interrupt
        ):
            eff_max_tok = session.effective_limits(profile).get("maxSessionTokens")
            if type(eff_max_tok) is int and eff_max_tok > 0:
                actual_tok = session.confirmed_session_tokens_lower_bound()
                if actual_tok >= eff_max_tok:
                    raise ServiceError(
                        "session-token-quota-reached",
                        429,
                        {"limit": eff_max_tok, "actual": actual_tok},
                    )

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
            live_q_lists: list[list[dict[str, Any]]] = []
            for pd in pending_q:
                if pd.get("control") == "interrupt" and (pd.get("behaviors") or []):
                    live_q_lists.append(list(pd["behaviors"]))
            for pd in pending_q:
                if pd.get("control") == "steer" and (pd.get("behaviors") or []):
                    live_q_lists.append(list(pd["behaviors"]))
            project_and_validate_binding_with_fallback(
                base_binding=conv["activeBinding"],
                queued_behavior_lists=live_q_lists,
                incoming_behaviors=parsed["behaviors"],
                profile=live_prof,
                surface=session.surface,
                binding_fallback=policy,
                session_id=session.session_id,
                conversation_id=cid,
            )

        for b in parsed["behaviors"]:
            if b["type"] == "message" and b.get("parts"):
                b["parts"] = persist_content_parts(b["parts"], session.artifacts_dir)

        stamp = now()
        drv = session._driver_for(cid)

        reclaim_q = control == "interrupt" and bool(parsed["options"].get("reclaimQueuedInputs"))

        def _append_reclaim_changes_locked(target_changes: list[dict[str, Any]]) -> list[str]:
            if not reclaim_q:
                return []
            drv._steer_queue.clear()
            if not pending_q:
                return []
            for pd in pending_q:
                target_changes.append(
                    pending_directive_change(
                        build_cancelled_pending_directive_tombstone(pd, cancelled_at=stamp)
                    )
                )
            del_ch, wg_refs = build_reclaimed_queued_delegation_settlements(
                session.journal.records, pending_q, stamp=stamp
            )
            target_changes.extend(del_ch)
            return wg_refs

        if conv["lifecycle"] == "idle" and not drv.is_running and not (control == "followUp" and pending_q):
            if control == "interrupt" and not parsed["behaviors"]:
                changes_i: list[dict[str, Any]] = []
                wg_refs_i = _append_reclaim_changes_locked(changes_i)
                d_rec = {
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "fingerprint": parsed["fingerprint"],
                    "commitSeq": session.journal.seq + 1,
                    "createdAt": stamp,
                }
                changes_i.append(directive_change(d_rec))
                seq = session.commit_changes(changes_i)
                if wg_refs_i:
                    session.wait_graph.remove_delegations(wg_refs_i)
                return {
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": control,
                    "commitSeq": seq,
                    "fingerprint": parsed["fingerprint"],
                }

            upd_conv = clone(conv)
            if isinstance(parsed.get("resolvedBinding"), dict):
                upd_conv["activeBinding"] = clone(parsed["resolvedBinding"])
            else:
                upd_conv["activeBinding"] = apply_binding_behaviors(
                    upd_conv["activeBinding"],
                    parsed["behaviors"],
                    providers=dir_surf.providers,
                    profile=profile,
                )
            fb_map_idle = (
                {cid: parsed["fallbackReason"]}
                if isinstance(parsed.get("fallbackReason"), str) and parsed["fallbackReason"]
                else None
            )
            changes: list[dict[str, Any]] = []
            wg_refs_idle = _append_reclaim_changes_locked(changes)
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
                upd_conv["activeTurnId"] = turn_id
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
                seq = session.commit_with_timeline_point(
                    changes, kind="conversation-turn", fallback_reasons=fb_map_idle
                )
            else:
                seq = session.commit_changes(changes, fallback_reasons=fb_map_idle)
                drv.start_turn(turn_id=turn_id, request_id=req_id, fresh_turn=True)
            if wg_refs_idle:
                session.wait_graph.remove_delegations(wg_refs_idle)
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
                changes_p: list[dict[str, Any]] = []
                wg_refs_p = _append_reclaim_changes_locked(changes_p)
                if conv.get("pauseReason") == "implementation-drift":
                    upd_p = clone(conv)
                    upd_p["pauseReason"] = "user_interrupt"
                    upd_p.pop("pauseNote", None)
                    upd_p["updatedAt"] = stamp
                    changes_p.append(conversation_change(upd_p))
                d_rec = {
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "fingerprint": parsed["fingerprint"],
                    "commitSeq": session.journal.seq + 1,
                    "createdAt": stamp,
                }
                changes_p.append(directive_change(d_rec))
                seq = session.commit_changes(changes_p)
                if wg_refs_p:
                    session.wait_graph.remove_delegations(wg_refs_p)
                return {
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": control,
                    "commitSeq": seq,
                    "fingerprint": parsed["fingerprint"],
                }

            unpaired_refs, unpaired_assistant_indices = _find_unpaired_tool_refs_locked(session, cid)
            pending_inters = load_interactions(session.journal.records, conversation_id=cid, status="pending")
            live_pending: list[dict[str, Any]] = []
            expired_inters: list[dict[str, Any]] = []
            for rec in pending_inters:
                if expired(rec["expiresAt"]):
                    expired_inters.append(rec)
                else:
                    live_pending.append(rec)

            running_tid = session.journal.active_running_turn_id(cid)
            raw_rt = session.journal.records.get(turn_key(cid, running_tid)) if running_tid else None
            running_turn = raw_rt if isinstance(raw_rt, dict) and raw_rt.get("status") == "running" else None

            cancel_tools_on_interrupt = (
                control == "interrupt" and bool(parsed["options"].get("cancelRunningTools"))
            )
            matching_live_pending = (
                [
                    inter
                    for inter in live_pending
                    if inter["callRef"] in unpaired_refs
                    and isinstance(session.journal.records.get(f"call:{inter['callRef']}"), dict)
                ]
                if (unpaired_refs and live_pending and not cancel_tools_on_interrupt)
                else []
            )
            matching_settled_hitl = (
                _collect_already_settled_hitl_items_locked(
                    session,
                    cid,
                    unpaired_refs,
                    {inter["callRef"] for inter in matching_live_pending},
                )
                if (unpaired_refs and not cancel_tools_on_interrupt)
                else []
            )

            # Branch 2: Waking directive (followUp/steer/interrupt(cancelRunningTools=False)) while
            # unexpired pending or paused-resolved HITL interaction(s) match unpaired assistant toolCalls ->
            # NEVER append role:"user" directly after unpaired assistant(toolCalls); persist as pending-directive,
            # wake conversation into recovered HITL continuation, and let BoundaryCommit / followUp drain absorb it.
            if matching_live_pending or matching_settled_hitl:
                max_q = session.effective_limits(profile).get("maxQueuedInputs")
                if max_q is not None and control == "followUp" and len(pending_q) >= max_q:
                    raise ServiceError("queue-full", 429, {"limit": max_q})

                upd_conv = clone(conv)
                res_b = resolve_binding_with_fallback(
                    surface=session.surface,
                    policy=policy,
                    phase="execution",
                    session_id=session.session_id,
                    conversation_id=cid,
                    profile_id=conv["profileKey"],
                    current_binding=upd_conv["activeBinding"],
                )
                if not res_b["ok"]:
                    raise_for_binding_fallback_failure(
                        res_b,
                        phase="execution",
                        session_id=session.session_id,
                        conversation_id=cid,
                        profile_id=conv["profileKey"],
                    )
                mat_b, mat_changed, fb_r = materialize_resolved_binding(upd_conv["activeBinding"], res_b)
                if mat_changed:
                    upd_conv["activeBinding"] = mat_b
                fb_map_pending = {cid: fb_r} if fb_r else None

                changes = []
                wg_refs_paused = _append_reclaim_changes_locked(changes)
                for rec in expired_inters:
                    exp_settled = {**rec, "status": "expired", "settledAt": stamp}
                    cancelled_hitl.append(exp_settled)
                    changes.append(interaction_change(exp_settled))
                    upd_call = _settle_expired_interaction_call_locked(session, rec, stamp=stamp)
                    if upd_call is not None:
                        changes.append(call_change(upd_call))

                pending_items: list[dict[str, Any]] = []
                for inter in matching_live_pending:
                    c_obj = session.journal.records.get(f"call:{inter['callRef']}")
                    assert isinstance(c_obj, dict)
                    fut = session.interactions.attach_recovered_pending(inter)
                    pending_items.append({"call": clone(c_obj), "interaction": clone(inter), "settled": fut})
                pending_items.extend(matching_settled_hitl)

                if running_turn is not None:
                    turn_id = running_turn["turnId"]
                    turn_req_id = running_turn["requestId"]
                else:
                    turn_id = pending_items[0]["interaction"]["turnId"]
                    turn_req_id = new_ref()
                    if not isinstance(session.journal.records.get(turn_key(cid, turn_id)), dict):
                        changes.append(
                            turn_change({
                                "turnId": turn_id,
                                "conversationId": cid,
                                "requestId": turn_req_id,
                                "status": "running",
                                "createdAt": stamp,
                            })
                        )

                if pending_q:
                    max_seq = max(int(d.get("sequence", 0)) for d in pending_q)
                    if session._pending_directive_seq < max_seq:
                        session._pending_directive_seq = max_seq
                session._pending_directive_seq += 1
                pd_rec_p: dict[str, Any] = {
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
                d_rec_p: dict[str, Any] = {
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "fingerprint": parsed["fingerprint"],
                    "commitSeq": session.journal.seq + 1,
                    "createdAt": stamp,
                }
                upd_conv["updatedAt"] = stamp
                upd_conv["lifecycle"] = "active"
                upd_conv["activeTurnId"] = turn_id
                upd_conv.pop("pauseReason", None)
                upd_conv.pop("pauseNote", None)
                changes.insert(0, conversation_change(upd_conv))
                changes.append(pending_directive_change(pd_rec_p))
                changes.append(directive_change(d_rec_p))
                if upd_conv["activeBinding"].get("model") != conv["activeBinding"].get("model"):
                    b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                    if b_ch is not None:
                        changes.append(b_ch)

                seq = session.commit_changes(changes, fallback_reasons=fb_map_pending)
                if wg_refs_paused:
                    session.wait_graph.remove_delegations(wg_refs_paused)
                session.wait_graph.restore_delegation_edges_for_turn(session.journal.records, cid, turn_id)
                drv.start_turn(
                    turn_id=turn_id,
                    request_id=turn_req_id,
                    fresh_turn=False,
                    recovered_pending_calls=pending_items,
                )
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
                        "cancel_running_tools": False,
                        "reclaim_queued_inputs": False,
                    })
                return {
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": control,
                    "commitSeq": seq,
                    "fingerprint": parsed["fingerprint"],
                }

            # Branch 1 (interrupt with cancelRunningTools=True) and Branch 3 (no live pending HITL:
            # either offline-expired HITLs or ordinary pause with zero unpaired calls).
            upd_conv = clone(conv)
            if isinstance(parsed.get("resolvedBinding"), dict):
                upd_conv["activeBinding"] = clone(parsed["resolvedBinding"])
            else:
                upd_conv["activeBinding"] = apply_binding_behaviors(
                    upd_conv["activeBinding"],
                    parsed["behaviors"],
                    providers=dir_surf.providers,
                    profile=profile,
                )
            fb_map_paused = (
                {cid: parsed["fallbackReason"]}
                if isinstance(parsed.get("fallbackReason"), str) and parsed["fallbackReason"]
                else None
            )
            changes = []
            wg_refs_paused = _append_reclaim_changes_locked(changes)
            cursor = upd_conv["messageCount"]
            turn_id = running_turn["turnId"] if running_turn else new_ref()
            turn_req_id = running_turn["requestId"] if running_turn else req_id
            fresh = running_turn is None

            updated_calls: dict[str, dict[str, Any]] = {}
            if cancel_tools_on_interrupt and (unpaired_refs or pending_inters):
                hitl_ch, hitl_cancelled = session.interactions.build_cancel_changes_for_conversation(cid)
                changes.extend(hitl_ch)
                cancelled_hitl.extend(hitl_cancelled)
                cancelled_by_cref = {r["callRef"]: r for r in hitl_cancelled if isinstance(r.get("callRef"), str)}
                target_crefs = set(unpaired_refs) | set(cancelled_by_cref)
                for cref in sorted(target_crefs):
                    c_obj = session.journal.records.get(f"call:{cref}")
                    if not isinstance(c_obj, dict) or c_obj.get("status") != "running":
                        continue
                    rec_c = cancelled_by_cref.get(cref)
                    if (rec_c is not None and rec_c.get("kind") == "ask_user") or c_obj.get("name") == "ask_user":
                        upd_c = {
                            **c_obj,
                            "status": "failed",
                            "error": {"code": "cancelled"},
                            "receiptContent": error_content("cancelled", "ask_user cancelled by interrupt."),
                            "receiptIsError": True,
                            "finishedAt": stamp,
                        }
                    elif (rec_c is not None and rec_c.get("kind") == "tool_approval") or not bool(
                        c_obj.get("dispatchStarted", False)
                    ):
                        upd_c = {
                            **c_obj,
                            "status": "not-executed",
                            "dispatchStarted": False,
                            "error": {"code": "cancelled"},
                            "receiptContent": error_content("cancelled", "Tool call cancelled by interrupt."),
                            "receiptIsError": True,
                            "finishedAt": stamp,
                        }
                    elif is_call_idempotent(session.surface, c_obj.get("name", "")):
                        upd_c = {
                            **c_obj,
                            "status": "failed",
                            "error": {"code": "cancelled"},
                            "receiptContent": error_content("cancelled", "Tool call cancelled by interrupt."),
                            "receiptIsError": True,
                            "finishedAt": stamp,
                        }
                    else:
                        uncertain_msg = (
                            "Tool call was cancelled by interrupt after dispatch; "
                            "external side effect is uncertain."
                        )
                        upd_c = {
                            **c_obj,
                            "status": "failed",
                            "effectUncertain": True,
                            "error": {
                                "code": "result-unknown",
                                "message": uncertain_msg,
                                "effectUncertain": True,
                            },
                            "receiptContent": error_content("result-unknown", uncertain_msg),
                            "receiptIsError": True,
                            "finishedAt": stamp,
                        }
                    updated_calls[cref] = upd_c
            else:
                for rec in expired_inters:
                    exp_settled = {**rec, "status": "expired", "settledAt": stamp}
                    cancelled_hitl.append(exp_settled)
                    changes.append(interaction_change(exp_settled))
                    upd_c = _settle_expired_interaction_call_locked(session, rec, stamp=stamp)
                    if upd_c is not None:
                        updated_calls[rec["callRef"]] = upd_c

            if unpaired_refs:
                sched_call_chs, receipt_msg_chs, cursor = _build_unpaired_receipt_messages_locked(
                    session,
                    cid,
                    unpaired_refs=unpaired_refs,
                    assistant_indices=unpaired_assistant_indices,
                    updated_calls=updated_calls,
                    start_cursor=cursor,
                    fallback_turn_id=turn_id,
                    fallback_request_id=turn_req_id,
                    stamp=stamp,
                )
                for upd_c in updated_calls.values():
                    changes.append(call_change(upd_c))
                # sched_call_chs only contains calls that were not already in updated_calls.
                seen_call_ids = {f"call:{cref}" for cref in updated_calls}
                for ch_sc in sched_call_chs:
                    if ch_sc["id"] not in seen_call_ids:
                        changes.append(ch_sc)
                changes.extend(receipt_msg_chs)
            elif updated_calls:
                for upd_c in updated_calls.values():
                    changes.append(call_change(upd_c))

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
            upd_conv["activeTurnId"] = turn_id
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
            seq = session.commit_changes(changes, fallback_reasons=fb_map_paused)
            if wg_refs_paused:
                session.wait_graph.remove_delegations(wg_refs_paused)
            if not fresh:
                session.wait_graph.restore_delegation_edges_for_turn(session.journal.records, cid, turn_id)
            drv.start_turn(turn_id=turn_id, request_id=turn_req_id, fresh_turn=fresh)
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
                "reclaim_queued_inputs": parsed["options"]["reclaimQueuedInputs"],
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
        surf = session.surface
        policy = getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK)
        upd_conv = clone(conv)
        changes: list[dict[str, Any]] = []
        absorbed_count = 0
        absorbed_req_ids: set[str] = set()
        message_pd: dict[str, Any] | None = None
        fallback_reason: str | None = None

        def _resolve_drain_binding() -> None:
            nonlocal fallback_reason
            if profile is None:
                return
            res_b = resolve_binding_with_fallback(
                surface=surf,
                policy=policy,
                phase="execution",
                session_id=session.session_id,
                conversation_id=cid,
                profile_id=conv["profileKey"],
                current_binding=upd_conv["activeBinding"],
            )
            if not res_b["ok"]:
                raise_for_binding_fallback_failure(
                    res_b,
                    phase="execution",
                    session_id=session.session_id,
                    conversation_id=cid,
                    profile_id=conv["profileKey"],
                )
            next_b, changed, fb_r = materialize_resolved_binding(upd_conv["activeBinding"], res_b)
            if changed:
                upd_conv["activeBinding"] = next_b
            if fb_r is not None:
                fallback_reason = fb_r

        _resolve_drain_binding()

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
            is_del = pd.get("kind") == "delegation" or bool(pd.get("delegationRef"))
            if is_del:
                dref = pd.get("delegationRef")
                del_rec = (
                    session.journal.records.get(f"delegation:{dref}")
                    if isinstance(dref, str) and dref
                    else None
                )
                if not isinstance(del_rec, dict) or del_rec.get("status") != "queued":
                    # Stale delegation item whose delegation was already settled; drop cleanly.
                    changes.append(
                        pending_directive_change(
                            build_cancelled_pending_directive_tombstone(pd, cancelled_at=stamp)
                        )
                    )
                    absorbed_count += 1
                    continue
                message_pd = pd
                break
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
                    _resolve_drain_binding()
                changes.append(pending_directive_change({**pd, "status": "absorbed", "absorbedAt": stamp}))
                pd_req_id = pd.get("requestId")
                if isinstance(pd_req_id, str) and pd_req_id:
                    absorbed_req_ids.add(pd_req_id)
                absorbed_count += 1
                continue
            message_pd = pd
            break

        if message_pd is not None:
            is_del = message_pd.get("kind") == "delegation" or bool(message_pd.get("delegationRef"))
            if is_del:
                dref = message_pd["delegationRef"]
                del_rec = session.journal.records.get(f"delegation:{dref}")
                assert isinstance(del_rec, dict)
                changes.append(pending_directive_change({**message_pd, "status": "absorbed", "absorbedAt": stamp}))
                cursor = upd_conv["messageCount"]
                turn_id = new_ref()
                turn_req_id = message_pd["requestId"]
                ev_spec = build_delegation_assigned_event(
                    delegation_ref=dref,
                    from_conversation_id=message_pd["fromConversationId"],
                    from_turn_id=message_pd.get("fromTurnId", ""),
                    prompt=message_pd["prompt"],
                    artifact_refs=message_pd.get("artifactRefs"),
                    created_at=stamp,
                )
                ev_msg = materialize_runtime_event(
                    ev_spec,
                    index=cursor,
                    turn_id=turn_id,
                    request_id=turn_req_id,
                )
                changes.append(message_change(cid, ev_msg))
                cursor += 1
                upd_del = clone(del_rec)
                upd_del["status"] = "running"
                upd_del["targetTurnId"] = turn_id
                changes.append(delegation_change(upd_del))

                upd_conv["messageCount"] = cursor
                upd_conv["lifecycle"] = "active"
                upd_conv["activeTurnId"] = turn_id
                upd_conv.pop("pauseReason", None)
                upd_conv.pop("pauseNote", None)
                upd_conv["updatedAt"] = stamp
                changes.append(
                    turn_change({
                        "turnId": turn_id,
                        "conversationId": cid,
                        "requestId": turn_req_id,
                        "delegationRef": dref,
                        "status": "running",
                        "createdAt": stamp,
                    })
                )
                changes.append(conversation_change(upd_conv))
                if upd_conv["activeBinding"].get("model") != orig_model:
                    b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                    if b_ch is not None:
                        changes.append(b_ch)
                fb_map = {cid: fallback_reason} if fallback_reason is not None else None
                session.commit_changes(changes, fallback_reasons=fb_map)
                _prune_driver_queues()
                drv.start_turn(turn_id=turn_id, request_id=turn_req_id, fresh_turn=True)
                did_commit = True
                return

            behaviors = message_pd.get("behaviors") or []
            upd_conv["activeBinding"] = apply_binding_behaviors(
                upd_conv["activeBinding"],
                behaviors,
                providers=session.providers,
                profile=profile,
            )
            _resolve_drain_binding()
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
            upd_conv["activeTurnId"] = turn_id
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
            fb_map = {cid: fallback_reason} if fallback_reason is not None else None
            session.commit_changes(changes, fallback_reasons=fb_map)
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
            upd_conv["activeTurnId"] = turn_id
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
            fb_map = {cid: fallback_reason} if fallback_reason is not None else None
            session.commit_changes(changes, fallback_reasons=fb_map)
            _prune_driver_queues()
            drv.start_turn(turn_id=turn_id, request_id=turn_req_id, fresh_turn=True)
            did_commit = True
            return

        if absorbed_count > 0:
            upd_conv["lifecycle"] = "idle"
            upd_conv.pop("activeTurnId", None)
            upd_conv["updatedAt"] = stamp
            changes.append(conversation_change(upd_conv))
            if upd_conv["activeBinding"].get("model") != orig_model:
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            fb_map = {cid: fallback_reason} if fallback_reason is not None else None
            session.commit_with_timeline_point(
                changes, kind="conversation-turn", fallback_reasons=fb_map
            )
            _prune_driver_queues()
            did_commit = True

    try:
        await session.run_with_commit_lock(_commit)
    except Exception:
        return
    if did_commit:
        session.notify_state_change()


async def resume_conversation(session: Any, *, conversation_id: str | None = None) -> dict[str, Any]:
    """Resume a Paused conversation (5-state matrix) or drain queued directives/wake=always inbox on Idle."""
    session.ensure_compatible()
    cid = conversation_id or session.conversations.foreground().id
    should_drain = False
    expired_hitl_recs: list[dict[str, Any]] = []

    def _commit() -> dict[str, Any]:
        nonlocal should_drain
        conv = session.get_conversation(cid)
        if conv is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        if conv["lifecycle"] == "closed" or session.is_closing(cid):
            raise ServiceError("conversation-closed", 409, {"conversationId": cid})
        if conv["lifecycle"] == "idle":
            has_queued_pd = bool(load_pending_directives(session.journal.records, cid, only_queued=True))
            has_wake_inbox = any(
                m.get("wake") == "always"
                for m in load_queued_inbox(session.journal.records, cid)
            ) and not any(
                r.get("kind") == "ask_user"
                for r in load_interactions(session.journal.records, conversation_id=cid, status="pending")
            )
            if has_queued_pd or has_wake_inbox:
                should_drain = True
                return {"conversationId": cid, "status": "draining"}
            raise ServiceError("not-paused", 409, {"conversationId": cid, "lifecycle": "idle"})
        if conv["lifecycle"] != "paused":
            raise ServiceError("not-paused", 409, {"conversationId": cid, "lifecycle": conv["lifecycle"]})

        if conv.get("pauseReason") == "quota_paused":
            profile = session.get_profile(conv["profileKey"])
            eff_max_tok = session.effective_limits(profile).get("maxSessionTokens")
            if type(eff_max_tok) is int and eff_max_tok > 0:
                actual_tok = session.confirmed_session_tokens_lower_bound()
                if actual_tok >= eff_max_tok:
                    raise ServiceError(
                        "session-token-quota-reached",
                        429,
                        {"limit": eff_max_tok, "actual": actual_tok},
                    )

        stamp = now()
        upd = clone(conv)
        res_b = resolve_binding_with_fallback(
            surface=session.surface,
            policy=getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK),
            phase="execution",
            session_id=session.session_id,
            conversation_id=cid,
            profile_id=conv["profileKey"],
            current_binding=upd["activeBinding"],
        )
        if not res_b["ok"]:
            raise_for_binding_fallback_failure(
                res_b,
                phase="execution",
                session_id=session.session_id,
                conversation_id=cid,
                profile_id=conv["profileKey"],
            )
        mat_b, mat_changed, fb_r = materialize_resolved_binding(upd["activeBinding"], res_b)
        if mat_changed:
            upd["activeBinding"] = mat_b

        sec = getattr(session.journal, "secondary_meta", None)
        if sec is not None:
            unpaired_refs, _ = sec.find_unpaired_tool_refs(cid)
        else:
            msgs_all = load_conversation_messages(session.journal.records, cid)
            paired_set = {m.get("callRef") for m in msgs_all if m.get("role") == "tool" and m.get("callRef")}
            unpaired_refs = {
                tc["callRef"]
                for m in msgs_all
                if m.get("role") == "assistant" and m.get("toolCalls")
                for tc in m["toolCalls"]
                if tc.get("callRef") and tc["callRef"] not in paired_set
            }

        pending_inters = load_interactions(session.journal.records, conversation_id=cid, status="pending")
        live_pending: list[dict[str, Any]] = []
        expired_inters: list[dict[str, Any]] = []
        for rec in pending_inters:
            if expired(rec["expiresAt"]):
                expired_inters.append(rec)
            else:
                live_pending.append(rec)

        running_tid = session.journal.active_running_turn_id(cid)
        raw_rt = session.journal.records.get(turn_key(cid, running_tid)) if running_tid else None
        running_turn = raw_rt if isinstance(raw_rt, dict) and raw_rt.get("status") == "running" else None

        changes: list[dict[str, Any]] = []
        for rec in expired_inters:
            exp_settled = {**rec, "status": "expired", "settledAt": stamp}
            expired_hitl_recs.append(exp_settled)
            changes.append(interaction_change(exp_settled))
            c_obj = session.journal.records.get(f"call:{rec['callRef']}")
            if isinstance(c_obj, dict) and c_obj.get("status") == "running":
                if rec["kind"] == "tool_approval":
                    upd_call = {
                        **c_obj,
                        "status": "failed",
                        "error": {"code": "approval-timed-out"},
                        "receiptContent": approval_timeout_receipt(),
                        "receiptIsError": True,
                        "finishedAt": stamp,
                    }
                else:
                    tb = rec.get("timeoutBehavior", "return_timeout_notice")
                    rc = ask_user_fail_timeout_receipt() if tb == "fail_tool" else ask_user_timeout_receipt()
                    upd_call = {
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
                changes.append(call_change(upd_call))

        pending_items: list[dict[str, Any]] = []
        if unpaired_refs and live_pending:
            for inter in live_pending:
                if inter["callRef"] not in unpaired_refs:
                    continue
                c_obj = session.journal.records.get(f"call:{inter['callRef']}")
                if isinstance(c_obj, dict):
                    fut = session.interactions.attach_recovered_pending(inter)
                    pending_items.append({"call": clone(c_obj), "interaction": clone(inter), "settled": fut})
        if unpaired_refs:
            pending_items.extend(
                _collect_already_settled_hitl_items_locked(
                    session,
                    cid,
                    unpaired_refs,
                    {item["call"]["callRef"] for item in pending_items},
                )
            )

        if running_turn is not None:
            turn_id = running_turn["turnId"]
            req_id = running_turn["requestId"]
            fresh = False
        elif pending_items:
            turn_id = pending_items[0]["interaction"]["turnId"]
            req_id = new_ref()
            fresh = False
            if not isinstance(session.journal.records.get(turn_key(cid, turn_id)), dict):
                changes.append(
                    turn_change({
                        "turnId": turn_id,
                        "conversationId": cid,
                        "requestId": req_id,
                        "status": "running",
                        "createdAt": stamp,
                    })
                )
        else:
            turn_id = new_ref()
            req_id = new_ref()
            fresh = True
            changes.append(
                turn_change({
                    "turnId": turn_id,
                    "conversationId": cid,
                    "requestId": req_id,
                    "status": "running",
                    "createdAt": stamp,
                })
            )

        upd["lifecycle"] = "active"
        upd["activeTurnId"] = turn_id
        upd.pop("pauseReason", None)
        upd.pop("pauseNote", None)
        upd["updatedAt"] = stamp
        changes.insert(0, conversation_change(upd))
        if upd["activeBinding"].get("model") != conv["activeBinding"].get("model"):
            b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
            if b_ch is not None:
                changes.append(b_ch)
        session.commit_changes(
            changes,
            fallback_reasons=({cid: fb_r} if fb_r else None),
        )
        if not fresh:
            session.wait_graph.restore_delegation_edges_for_turn(session.journal.records, cid, turn_id)
        if unpaired_refs and not pending_items:
            pair_unpaired_calls_locked(session, cid, turn_id, req_id)
        session._driver_for(cid).start_turn(
            turn_id=turn_id,
            request_id=req_id,
            fresh_turn=fresh,
            recovered_pending_calls=pending_items or None,
        )
        return {"conversationId": cid, "turnId": turn_id, "status": "resumed"}

    res = await session.run_with_commit_lock(_commit)
    if expired_hitl_recs:
        session.interactions.finalize_settled_records(expired_hitl_recs)
    if should_drain:
        await session._drain_one_follow_up(cid)
    session.notify_state_change()
    return res


_STOP_ATTEMPT_PURPOSES: frozenset[str] = frozenset({"turn", "compaction", "recall"})


def collect_conversation_stop_settlement_locked(
    session: Any,
    tid: str,
    *,
    closing: bool,
    stamp: str,
) -> dict[str, Any]:
    """Build phase-structured stop/close settlement changes for ``tid`` under ``_commit_lock``.

    Uses compact cancel tombstones for ``inbox:*`` & ``pending-directive:*``, enforces the
    ``ephemeral`` root guard (``tid != root_conversation_id``), and separates Phase 1 close
    markers, Phase 2 atomic ``(msg, messageCount)`` bundles, and Phase 3 remaining settlements
    so callers can commit in a single batch (``<= 512 KiB``) or resumable ``<= 512 KiB`` batches.
    """
    conv = session.get_conversation(tid)
    if conv is None:
        return {
            "phase1_close_change": None,
            "phase2_msg_bundle": None,
            "phase3_settlements": [],
            "cancelled_hitl": [],
            "had_business_settlement": False,
            "became_closed": False,
            "reclaimed_pds": [],
            "cancelled_running_tids": [],
        }

    root_id = session.root_conversation_id()
    was_closed = conv.get("lifecycle") == "closed"
    will_be_closed = (
        was_closed
        or closing
        or (conv.get("retention") == "ephemeral" and tid != root_id)
    )
    became_closed = (not was_closed) and will_be_closed

    phase3: list[dict[str, Any]] = []
    msg_changes: list[dict[str, Any]] = []
    cancelled_hitl: list[dict[str, Any]] = []
    had_business_settlement = False
    reclaimed_pds: list[dict[str, Any]] = []
    cancelled_running_tids: list[str] = []

    h_ch, h_recs = session.interactions.build_cancel_changes_for_conversation(tid)
    if h_ch:
        phase3.extend(h_ch)
        cancelled_hitl.extend(h_recs)
        had_business_settlement = True

    for pd in load_pending_directives(session.journal.records, tid, only_queued=True):
        phase3.append(
            pending_directive_change(
                build_cancelled_pending_directive_tombstone(pd, cancelled_at=stamp)
            )
        )
        reclaimed_pds.append(pd)
        had_business_settlement = True

    if will_be_closed:
        for im in load_queued_inbox(session.journal.records, tid):
            phase3.append(
                inbox_change(tid, build_cancelled_inbox_tombstone(im, cancelled_at=stamp))
            )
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
            cancelled_running_tids.append(t["turnId"])
            phase3.append(turn_change({**t, "status": "cancelled", "finishedAt": stamp}))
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
                phase3.append(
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
                phase3.append(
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
            dispatched = bool(val.get("dispatchStarted", False))
            if not dispatched:
                rc = error_content("cancelled", "Tool call cancelled before execution started.")
                settled_calls[val["callRef"]] = {
                    **val,
                    "status": "not-executed",
                    "error": {"code": "cancelled"},
                    "receiptContent": rc,
                    "receiptIsError": True,
                    "finishedAt": stamp,
                }
            elif is_call_idempotent(session.surface, val.get("name", "")):
                rc = error_content("cancelled", "Conversation was cancelled.")
                settled_calls[val["callRef"]] = {
                    **val,
                    "status": "failed",
                    "error": {"code": "cancelled"},
                    "receiptContent": rc,
                    "receiptIsError": True,
                    "finishedAt": stamp,
                }
            else:
                uncertain_msg = (
                    "Tool call was cancelled after dispatch started; external side effect is uncertain."
                )
                rc = error_content("result-unknown", uncertain_msg)
                settled_calls[val["callRef"]] = {
                    **val,
                    "status": "failed",
                    "effectUncertain": True,
                    "error": {
                        "code": "result-unknown",
                        "message": uncertain_msg,
                        "effectUncertain": True,
                    },
                    "receiptContent": rc,
                    "receiptIsError": True,
                    "finishedAt": stamp,
                }
            had_business_settlement = True

    upd = clone(conv)
    start_cursor = int(upd["messageCount"])
    cursor = start_cursor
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
                    msg_changes.append(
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
        phase3.append(call_change(sc_rec))

    staged = list(upd.get("stagedEvents") or [])
    had_staged = bool(staged)
    if will_be_closed:
        drv = session.drivers.get(tid)
        if drv is not None:
            drv._steer_queue.clear()
            drv._interrupt_queue.clear()
            drv._interrupt_event.clear()
            drv._inbox_wake_pending = False

    phase1_close_change: dict[str, Any] | None = None
    phase2_msg_bundle: tuple[dict[str, Any], list[dict[str, Any]], int, str] | None = None

    if was_closed:
        upd["stagedEvents"] = []
        upd.pop("activeTurnId", None)
        upd["updatedAt"] = stamp
        if msg_changes:
            phase2_msg_bundle = (clone(upd), msg_changes, start_cursor, stamp)
        elif had_staged or "activeTurnId" in conv:
            phase3.append(conversation_change(upd))
        if had_staged:
            had_business_settlement = True
    else:
        if conv.get("lifecycle") in ("active", "paused"):
            had_business_settlement = True
        upd.pop("pauseReason", None)
        upd.pop("pauseNote", None)
        upd.pop("activeTurnId", None)
        if will_be_closed:
            if had_staged:
                had_business_settlement = True
            upd["stagedEvents"] = []
            upd["lifecycle"] = "closed"
            upd["closedAt"] = stamp
            upd["updatedAt"] = stamp
            phase1_close_change = conversation_change(clone(upd))
            if msg_changes:
                phase2_msg_bundle = (clone(upd), msg_changes, start_cursor, stamp)
        else:
            # Global invariant: lifecycle == "idle" => stagedEvents == [].
            if staged:
                se_ch, cursor = materialize_staged_events_locked(
                    tid,
                    staged,
                    start_index=cursor,
                    turn_id=active_turn_id or "cancelled",
                    request_id=active_req_id or "cancelled",
                )
                msg_changes.extend(se_ch)
                had_business_settlement = True
            upd["stagedEvents"] = []
            upd["lifecycle"] = "idle"
            upd["updatedAt"] = stamp
            if msg_changes:
                phase2_msg_bundle = (clone(upd), msg_changes, start_cursor, stamp)
            else:
                phase3.append(conversation_change(upd))

    return {
        "phase1_close_change": phase1_close_change,
        "phase2_msg_bundle": phase2_msg_bundle,
        "phase3_settlements": phase3,
        "cancelled_hitl": cancelled_hitl,
        "had_business_settlement": had_business_settlement,
        "became_closed": became_closed,
        "reclaimed_pds": reclaimed_pds,
        "cancelled_running_tids": cancelled_running_tids,
    }


def settle_conversation_for_stop_locked(
    session: Any,
    tid: str,
    *,
    closing: bool,
    stamp: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], bool, bool, list[dict[str, Any]], list[str]]:
    """Flat compatibility wrapper over ``collect_conversation_stop_settlement_locked``."""
    info = collect_conversation_stop_settlement_locked(
        session, tid, closing=closing, stamp=stamp
    )
    changes: list[dict[str, Any]] = []
    if info["phase1_close_change"] is not None:
        changes.append(info["phase1_close_change"])
    if info["phase2_msg_bundle"] is not None:
        final_conv, msg_chs, start_cursor, b_stamp = info["phase2_msg_bundle"]
        changes.extend(msg_chs)
        upd_c = clone(final_conv)
        upd_c["messageCount"] = start_cursor + len(msg_chs)
        upd_c["updatedAt"] = b_stamp
        changes.append(conversation_change(upd_c))
    changes.extend(info["phase3_settlements"])
    return (
        changes,
        info["cancelled_hitl"],
        info["had_business_settlement"],
        info["became_closed"],
        info["reclaimed_pds"],
        info["cancelled_running_tids"],
    )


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
            phase1_prio: list[dict[str, Any]] = []
            phase1_rest: list[dict[str, Any]] = []
            phase2_bundles: list[tuple[dict[str, Any], list[dict[str, Any]], int, str]] = []
            phase3: list[dict[str, Any]] = []
            final_recs: list[dict[str, Any]] = []
            cancelled_convs: list[str] = []
            closed_ephemeral: set[str] = set()
            all_reclaimed_pds: list[dict[str, Any]] = []
            cancelled_turns_by_cid: list[tuple[str, str]] = []

            for tid in all_ids:
                t_conv = session.get_conversation(tid)
                was_closed = t_conv is None or t_conv.get("lifecycle") == "closed"
                info = collect_conversation_stop_settlement_locked(
                    session, tid, closing=False, stamp=stamp
                )
                has_any_change = bool(
                    info["phase1_close_change"] is not None
                    or info["phase2_msg_bundle"] is not None
                    or info["phase3_settlements"]
                )
                if info["phase1_close_change"] is not None:
                    if tid == cid:
                        phase1_prio.append(info["phase1_close_change"])
                    else:
                        phase1_rest.append(info["phase1_close_change"])
                if info["phase2_msg_bundle"] is not None:
                    phase2_bundles.append(info["phase2_msg_bundle"])
                phase3.extend(info["phase3_settlements"])
                cancelled_hitl.extend(info["cancelled_hitl"])
                all_reclaimed_pds.extend(info["reclaimed_pds"])
                for rt_id in info["cancelled_running_tids"]:
                    cancelled_turns_by_cid.append((tid, rt_id))
                if not was_closed or has_any_change:
                    cancelled_convs.append(tid)
                if info["became_closed"]:
                    closed_ephemeral.add(tid)

            # Settle delegations atomically in exact precedence order:
            # 1. Cancelled running turns -> status "cancelled" (real terminal outcome beats ephemeral close).
            settled_del_refs: set[str] = set()
            wg_remove_refs: list[str] = []
            cancel_outcome = build_cancelled_delegation_outcome("Target turn was cancelled.")
            for tid, rt_id in cancelled_turns_by_cid:
                t_del_ch, t_wg = build_turn_terminal_delegation_settlements(
                    session.journal.records,
                    target_cid=tid,
                    target_turn_id=rt_id,
                    status="cancelled",
                    outcome=cancel_outcome,
                    also_closing_target=False,
                    stamp=stamp,
                )
                for ch in t_del_ch:
                    dref = ch["id"][len("delegation:"):]
                    if dref not in settled_del_refs:
                        settled_del_refs.add(dref)
                        phase3.append(ch)
                wg_remove_refs.extend(t_wg)

            # 2. Ephemeral targets auto-closing -> remaining open delegations -> "closed".
            if closed_ephemeral:
                c_del_ch, c_wg = build_close_delegation_settlements(
                    session.journal.records,
                    closing_cids=closed_ephemeral,
                    stamp=stamp,
                    already_settled_refs=settled_del_refs,
                )
                for ch in c_del_ch:
                    dref = ch["id"][len("delegation:"):]
                    if dref not in settled_del_refs:
                        settled_del_refs.add(dref)
                        phase3.append(ch)
                wg_remove_refs.extend(c_wg)

            # 3. Remaining reclaimed queued delegation PDs on persistent targets -> "cancelled".
            if all_reclaimed_pds:
                r_del_ch, r_wg = build_reclaimed_queued_delegation_settlements(
                    session.journal.records,
                    all_reclaimed_pds,
                    stamp=stamp,
                    already_settled_refs=settled_del_refs,
                )
                for ch in r_del_ch:
                    dref = ch["id"][len("delegation:"):]
                    if dref not in settled_del_refs:
                        settled_del_refs.add(dref)
                        phase3.append(ch)
                wg_remove_refs.extend(r_wg)

            if closed_ephemeral:
                ephemeral_closed_ids.extend(closed_ephemeral)
                fg_ch = maybe_reset_foreground_on_close(
                    session.journal.records, closed_ephemeral, stamp=stamp
                )
                if fg_ch is not None:
                    phase1_prio.append(fg_ch)

            final_receipt_builder = None
            if request_id is not None:
                fp = (
                    fingerprint
                    if fingerprint is not None
                    else canonical_directive_fingerprint("cancel", [], {"cascadeChildren": cascade_children})
                )

                def _build_cancel_receipt(commit_seq: int) -> list[dict[str, Any]]:
                    return [
                        directive_change({
                            "conversationId": cid,
                            "requestId": request_id,
                            "control": "cancel",
                            "fingerprint": fp,
                            "commitSeq": commit_seq,
                            "createdAt": stamp,
                        })
                    ]

                final_receipt_builder = _build_cancel_receipt

            if phase1_prio or phase1_rest or phase2_bundles or phase3 or final_recs or final_receipt_builder is not None:
                seq = commit_bounded_settlement_batches(
                    session,
                    phase1_priority=phase1_prio,
                    phase1_rest=phase1_rest,
                    phase2_per_conv_messages=phase2_bundles,
                    phase3_settlements=phase3,
                    final_receipt_changes=final_recs,
                    final_receipt_builder=final_receipt_builder,
                    emit_safe_point=True,
                    kind="conversation-turn",
                )
            else:
                seq = session.journal.seq
            if wg_remove_refs:
                session.wait_graph.remove_delegations(list(dict.fromkeys(wg_remove_refs)))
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
