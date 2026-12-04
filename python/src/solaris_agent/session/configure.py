"""Safe-boundary model/effort/maxOutputTokens configuration shared by host configure() and conversation_configure."""

import asyncio
from typing import Any

from ..errors import ServiceError
from ..records.conversation import (
    conversation_change,
    load_pending_directives,
    pending_directive_change,
)
from ..runtime.context.selection import (
    UNSET_BINDING_FIELD,
    resolve_effective_binding,
)
from ..runtime.execution.boundary import project_and_validate_binding_with_fallback
from ..surface.binding_fallback import DEFAULT_BINDING_FALLBACK
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now
from .drain_resume import drain_one_follow_up


def parse_configure_patch(
    patch: dict[str, Any] | None = None,
    *,
    model: Any = UNSET_BINDING_FIELD,
    effort: Any = UNSET_BINDING_FIELD,
    max_output_tokens: Any = UNSET_BINDING_FIELD,
) -> tuple[list[dict[str, Any]], int | None]:
    """Strictly parse host ``configure()`` patch / keyword args into binding behaviors."""
    has_model = False
    model_val: Any = None
    has_effort = False
    effort_val: Any = None
    has_max_out = False
    max_out_val: Any = None

    if patch is not None:
        if not isinstance(patch, dict):
            raise ServiceError("invalid-arguments", 400)
        allowed = {"model", "effort", "maxOutputTokens", "max_output_tokens"}
        extra = set(patch) - allowed
        if extra:
            raise ServiceError("invalid-arguments", 400, {"unknownFields": sorted(extra)})
        if "maxOutputTokens" in patch and "max_output_tokens" in patch:
            raise ServiceError("invalid-arguments", 400, {"field": "maxOutputTokens"})
        if "model" in patch:
            has_model = True
            model_val = patch["model"]
        if "effort" in patch:
            has_effort = True
            effort_val = patch["effort"]
        if "maxOutputTokens" in patch:
            has_max_out = True
            max_out_val = patch["maxOutputTokens"]
        elif "max_output_tokens" in patch:
            has_max_out = True
            max_out_val = patch["max_output_tokens"]

    if model is not UNSET_BINDING_FIELD:
        if has_model:
            raise ServiceError("invalid-arguments", 400, {"field": "model"})
        has_model = True
        model_val = model
    if effort is not UNSET_BINDING_FIELD:
        if has_effort:
            raise ServiceError("invalid-arguments", 400, {"field": "effort"})
        has_effort = True
        effort_val = effort
    if max_output_tokens is not UNSET_BINDING_FIELD:
        if has_max_out:
            raise ServiceError("invalid-arguments", 400, {"field": "maxOutputTokens"})
        has_max_out = True
        max_out_val = max_output_tokens

    if not has_model and not has_effort and not has_max_out:
        raise ServiceError("invalid-arguments", 400, {"reason": "at-least-one-field-required"})

    behaviors: list[dict[str, Any]] = []
    explicit_max_out: int | None = None
    if has_model:
        if not isinstance(model_val, str) or not model_val:
            raise ServiceError("invalid-arguments", 400, {"field": "model"})
        behaviors.append({"type": "model", "model": model_val})
    if has_effort:
        if effort_val is not None and not isinstance(effort_val, str):
            raise ServiceError("invalid-arguments", 400, {"field": "effort"})
        behaviors.append({"type": "effort", "effort": effort_val})
    if has_max_out:
        if max_out_val is not None and type(max_out_val) is not int:
            raise ServiceError("invalid-arguments", 400, {"field": "maxOutputTokens"})
        if type(max_out_val) is int:
            explicit_max_out = max_out_val
        behaviors.append({"type": "maxOutputTokens", "maxOutputTokens": max_out_val})
    return behaviors, explicit_max_out


def _resolve_configure_receipt_fields(
    profile: Any,
    binding: dict[str, Any],
    providers: dict[str, dict[str, Any]],
    target_entry: dict[str, Any] | None = None,
) -> tuple[str, str | None, int | None]:
    eff_model, eff_effort, eff_max = resolve_effective_binding(profile, binding, providers)
    if eff_max is None and profile is not None:
        prof_max = profile.models.get("maxOutputTokens")
        if type(prof_max) is int:
            if target_entry is not None and type(target_entry.get("maxOutputTokens")) is int:
                eff_max = min(prof_max, int(target_entry["maxOutputTokens"]))
            else:
                eff_max = prof_max
    return eff_model, eff_effort, eff_max


def format_host_configure_receipt(res: dict[str, Any]) -> dict[str, Any]:
    """Format the frozen Pre-1.0 host ``configure()`` receipt (omitting unset/cleared ``effort`` & ``maxOutputTokens``)."""
    out: dict[str, Any] = {
        "conversation": res["record"],
        "applied": res["applied"],
        "model": res["model"],
    }
    if res.get("effort") is not None:
        out["effort"] = res["effort"]
    if res.get("maxOutputTokens") is not None:
        out["maxOutputTokens"] = res["maxOutputTokens"]
    return out


async def configure_conversation(
    session: Any,
    conversation_id: str,
    behaviors: list[dict[str, Any]],
    *,
    explicit_max_out: int | None = None,
    required_ancestor: str | None = None,
) -> dict[str, Any]:
    """Atomic safe-boundary model/effort/maxOutputTokens update shared by host ``configure()`` and ``conversation_configure``."""
    session.ensure_compatible()
    should_drain_after_commit = False
    pending_unwinding_task: asyncio.Task[Any] | None = None

    def _commit() -> dict[str, Any] | None:
        nonlocal should_drain_after_commit, pending_unwinding_task
        session.ensure_compatible()
        conv = session.get_conversation(conversation_id)
        if conv is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})
        if required_ancestor is not None:
            if not session.conversations.is_descendant(required_ancestor, conversation_id):
                raise ServiceError(
                    "not-descendant",
                    403,
                    {"callerId": required_ancestor, "targetId": conversation_id},
                )
        if conv.get("lifecycle") == "closed" or session.is_closing(conversation_id):
            if required_ancestor is not None:
                details: dict[str, Any] = {
                    "conversationId": conversation_id,
                    "retention": conv.get("retention", "persistent"),
                    "canAsk": True,
                }
                closed_at = conv.get("closedAt")
                if isinstance(closed_at, str) and closed_at:
                    details["closedAt"] = closed_at
                raise ServiceError("target-closed", 409, details)
            raise ServiceError("conversation-closed", 409, {"conversationId": conversation_id})

        if conv.get("lifecycle") == "paused":
            drv_existing = session.drivers.get(conversation_id)
            if drv_existing is not None and drv_existing.is_running and drv_existing._turn_task is not None:
                pending_unwinding_task = drv_existing._turn_task
                return None

        live_profile = session.get_profile(conv["profileKey"])
        live_surface = session._surface
        policy = getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK)
        drv = session._driver_for(conversation_id)
        pending_q = load_pending_directives(session._journal.records, conversation_id, only_queued=True)
        stamp = now()

        # 1. Active conversation: dual-surface validate + enqueue pure-config steer
        if conv.get("lifecycle") == "active":
            active_q_lists: list[list[dict[str, Any]]] = []
            for pd in pending_q:
                if pd.get("control") == "interrupt" and (pd.get("behaviors") or []):
                    active_q_lists.append(list(pd["behaviors"]))
            for pd in pending_q:
                if pd.get("control") == "steer" and (pd.get("behaviors") or []):
                    active_q_lists.append(list(pd["behaviors"]))

            pinned = drv._pinned_core if (drv.is_running and drv._pinned_core is not None) else None
            pinned_target: tuple[str, str | None, int | None] | None = None
            if pinned is not None:
                pinned_prof = pinned.profiles.get(conv["profileKey"]) or live_profile
                pinned_proj, _, pinned_entry, _, _ = project_and_validate_binding_with_fallback(
                    base_binding=conv["activeBinding"],
                    queued_behavior_lists=active_q_lists,
                    incoming_behaviors=behaviors,
                    profile=pinned_prof,
                    surface=pinned,
                    binding_fallback=policy,
                    session_id=session.session_id,
                    conversation_id=conversation_id,
                    explicit_max_out=explicit_max_out,
                )
                pinned_target = _resolve_configure_receipt_fields(
                    pinned_prof, pinned_proj, pinned.providers, pinned_entry
                )
            live_proj, _, live_entry, _, _ = project_and_validate_binding_with_fallback(
                base_binding=conv["activeBinding"],
                queued_behavior_lists=active_q_lists,
                incoming_behaviors=behaviors,
                profile=live_profile,
                surface=live_surface,
                binding_fallback=policy,
                session_id=session.session_id,
                conversation_id=conversation_id,
                explicit_max_out=explicit_max_out,
            )
            live_target = _resolve_configure_receipt_fields(
                live_profile, live_proj, live_surface.providers, live_entry
            )
            eff_model, eff_effort, eff_max = pinned_target if pinned_target is not None else live_target

            if pending_q:
                max_seq = max(int(d.get("sequence", 0)) for d in pending_q)
                if session._pending_directive_seq < max_seq:
                    session._pending_directive_seq = max_seq
            session._pending_directive_seq += 1
            req_id = f"cfg_{new_ref()[:12]}"
            pd_rec: dict[str, Any] = {
                "conversationId": conversation_id,
                "requestId": req_id,
                "control": "steer",
                "behaviors": clone(behaviors),
                "options": {"cancelRunningTools": False, "cascadeChildren": True},
                "hasMessage": False,
                "status": "queued",
                "sequence": session._pending_directive_seq,
                "createdAt": stamp,
            }
            session.commit_changes([pending_directive_change(pd_rec)])
            drv.enqueue_steer({
                "request_id": req_id,
                "behaviors": clone(behaviors),
                "has_message": False,
            })
            return {
                "record": clone(conv),
                "applied": "queued",
                "model": eff_model,
                "effort": eff_effort,
                "maxOutputTokens": eff_max,
            }

        # 2. Paused conversation: in-place silent update, NEVER wake or alter pauseReason/pauseNote
        if conv.get("lifecycle") == "paused":
            upd_binding, _, target_entry, _, fb_r = project_and_validate_binding_with_fallback(
                base_binding=conv["activeBinding"],
                queued_behavior_lists=[],
                incoming_behaviors=behaviors,
                profile=live_profile,
                surface=live_surface,
                binding_fallback=policy,
                session_id=session.session_id,
                conversation_id=conversation_id,
                explicit_max_out=explicit_max_out,
            )
            eff_model, eff_effort, eff_max = _resolve_configure_receipt_fields(
                live_profile, upd_binding, live_surface.providers, target_entry
            )
            upd_conv = clone(conv)
            upd_conv["activeBinding"] = upd_binding
            upd_conv["updatedAt"] = stamp
            changes: list[dict[str, Any]] = [conversation_change(upd_conv)]
            if upd_binding.get("model") != conv["activeBinding"].get("model"):
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            session.commit_changes(
                changes,
                fallback_reasons=({conversation_id: fb_r} if fb_r else None),
            )
            return {
                "record": clone(upd_conv),
                "applied": "immediate",
                "model": eff_model,
                "effort": eff_effort,
                "maxOutputTokens": eff_max,
            }

        # 3. Idle conversation:
        #    (a) no pending queue -> in-place update + safePoint, remain idle
        #    (b) pending queue is pure-config -> single-batch FIFO fold + absorb + safePoint, remain idle
        #    (c) pending queue has any message followUp -> FIFO tail enqueue + trigger drain
        if not pending_q:
            upd_binding, _, target_entry, _, fb_r = project_and_validate_binding_with_fallback(
                base_binding=conv["activeBinding"],
                queued_behavior_lists=[],
                incoming_behaviors=behaviors,
                profile=live_profile,
                surface=live_surface,
                binding_fallback=policy,
                session_id=session.session_id,
                conversation_id=conversation_id,
                explicit_max_out=explicit_max_out,
            )
            eff_model, eff_effort, eff_max = _resolve_configure_receipt_fields(
                live_profile, upd_binding, live_surface.providers, target_entry
            )
            upd_conv = clone(conv)
            upd_conv["activeBinding"] = upd_binding
            upd_conv["updatedAt"] = stamp
            changes = [conversation_change(upd_conv)]
            if upd_binding.get("model") != conv["activeBinding"].get("model"):
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            session.commit_with_timeline_point(
                changes,
                kind="conversation-turn",
                fallback_reasons=({conversation_id: fb_r} if fb_r else None),
            )
            return {
                "record": clone(upd_conv),
                "applied": "immediate",
                "model": eff_model,
                "effort": eff_effort,
                "maxOutputTokens": eff_max,
            }

        has_any_msg = any(
            pd.get("kind") == "delegation"
            or bool(pd.get("delegationRef"))
            or bool(pd.get("hasMessage"))
            or any(isinstance(b, dict) and b.get("type") == "message" for b in (pd.get("behaviors") or ()))
            for pd in pending_q
        )
        idle_q_lists = [list(pd["behaviors"]) for pd in pending_q if pd.get("behaviors")]
        projected, _, target_entry, _, fb_r = project_and_validate_binding_with_fallback(
            base_binding=conv["activeBinding"],
            queued_behavior_lists=idle_q_lists,
            incoming_behaviors=behaviors,
            profile=live_profile,
            surface=live_surface,
            binding_fallback=policy,
            session_id=session.session_id,
            conversation_id=conversation_id,
            explicit_max_out=explicit_max_out,
        )
        eff_model, eff_effort, eff_max = _resolve_configure_receipt_fields(
            live_profile, projected, live_surface.providers, target_entry
        )

        if not has_any_msg:
            changes = []
            absorbed_ids: set[str] = set()
            for pd in pending_q:
                changes.append(pending_directive_change({**pd, "status": "absorbed", "absorbedAt": stamp}))
                pd_rid = pd.get("requestId")
                if isinstance(pd_rid, str) and pd_rid:
                    absorbed_ids.add(pd_rid)
            upd_conv = clone(conv)
            upd_conv["activeBinding"] = projected
            upd_conv["updatedAt"] = stamp
            changes.append(conversation_change(upd_conv))
            if projected.get("model") != conv["activeBinding"].get("model"):
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            session.commit_with_timeline_point(
                changes,
                kind="conversation-turn",
                fallback_reasons=({conversation_id: fb_r} if fb_r else None),
            )
            if absorbed_ids:
                drv._steer_queue[:] = [
                    it for it in drv._steer_queue if it.get("request_id") not in absorbed_ids
                ]
                drv._interrupt_queue[:] = [
                    it for it in drv._interrupt_queue if it.get("request_id") not in absorbed_ids
                ]
                if not drv._interrupt_queue:
                    drv._interrupt_event.clear()
            return {
                "record": clone(upd_conv),
                "applied": "immediate",
                "model": eff_model,
                "effort": eff_effort,
                "maxOutputTokens": eff_max,
            }

        max_seq = max(int(d.get("sequence", 0)) for d in pending_q)
        if session._pending_directive_seq < max_seq:
            session._pending_directive_seq = max_seq
        session._pending_directive_seq += 1
        req_id = f"cfg_{new_ref()[:12]}"
        pd_rec = {
            "conversationId": conversation_id,
            "requestId": req_id,
            "control": "followUp",
            "behaviors": clone(behaviors),
            "options": {"cancelRunningTools": False, "cascadeChildren": True},
            "hasMessage": False,
            "status": "queued",
            "sequence": session._pending_directive_seq,
            "createdAt": stamp,
        }
        session.commit_changes([pending_directive_change(pd_rec)])
        should_drain_after_commit = True
        return {
            "record": clone(conv),
            "applied": "queued",
            "model": eff_model,
            "effort": eff_effort,
            "maxOutputTokens": eff_max,
        }

    while True:
        should_drain_after_commit = False
        pending_unwinding_task = None
        res = await session.run_with_commit_lock(_commit)
        if pending_unwinding_task is not None:
            await asyncio.gather(asyncio.shield(pending_unwinding_task), return_exceptions=True)
            session._ensure_open()
            continue
        assert res is not None
        break
    if should_drain_after_commit:
        await drain_one_follow_up(session, conversation_id)
    session.notify_state_change()
    return res
