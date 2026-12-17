"""BoundaryCommit funnel: inbox/stagedEvents/delegation_settled/late-result drain, interrupt/steer absorption, WUNTRACED, and Tier 3 quota pause."""

from typing import Any

from ...definitions.provider import model_binding_hash
from ...errors import ServiceError
from ...records.conversation import (
    build_cancelled_pending_directive_tombstone,
    conversation_change,
    load_active_window_messages,
    load_compaction_view,
    load_pending_directives,
    message_change,
    pending_directive_change,
)
from ...records.delegation import (
    delegation_change,
    load_unseen_settled_delegations_for_turn,
)
from ...records.runtime_event import (
    build_delegation_settled_event,
    build_route_handoff_event,
    materialize_runtime_event,
)
from ...surface.binding_fallback import (
    DEFAULT_BINDING_FALLBACK,
    BindingFallbackPolicy,
    materialize_resolved_binding,
    raise_for_binding_fallback_failure,
    resolve_binding_with_fallback,
)
from ...util.json_copy import clone
from ...util.time import now
from ..collaboration.inbox import claim_inbox_changes_and_events
from ..collaboration.settlement import (
    build_pause_delegation_settlements,
    build_reclaimed_queued_delegation_settlements,
)
from ..context.schedule_projection import materialize_late_scheduling_results
from ..context.selection import (
    allowed_models_for_profile,
    lookup_catalog_model,
    resolve_effective_effort,
    validate_model_for_profile,
)
from ..context.units import project_effective_messages


class CallbackContext(dict[str, Any]):
    """Read-friendly dict supporting both ``ctx["key"]`` and ``ctx.key`` attribute access."""

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name) from None


def conv_meta_pair(conv: dict[str, Any] | None) -> dict[str, Any]:
    has_meta = isinstance(conv, dict) and isinstance(conv.get("metadata"), dict)
    return {
        "conversation_metadata": clone(conv["metadata"]) if has_meta and conv is not None else None,
        "conversationMetadata": clone(conv["metadata"]) if has_meta and conv is not None else None,
    }


def apply_binding_behaviors(
    binding: dict[str, Any],
    behaviors: list[dict[str, Any]],
    *,
    providers: dict[str, dict[str, Any]] | None = None,
    profile: Any = None,
) -> dict[str, Any]:
    """Merge validated non-message behaviors into a copy of ``activeBinding``."""
    next_binding = clone(binding)
    prev_model = binding.get("model") or (profile.models.get("default") if profile is not None else None)
    has_model = False
    has_effort = False
    has_max_out = False
    clear_max_out = False

    for b in behaviors:
        btype = b.get("type")
        if btype == "model":
            next_binding["model"] = b["model"]
            has_model = True
        elif btype == "effort":
            next_binding["effort"] = b.get("effort")
            has_effort = True
        elif btype == "maxOutputTokens":
            val = b.get("maxOutputTokens")
            if val is None:
                next_binding.pop("maxOutputTokens", None)
                clear_max_out = True
            else:
                next_binding["maxOutputTokens"] = val
                clear_max_out = False
            has_max_out = True
        elif btype == "instructions":
            if "preset" in b:
                preset_val = b["preset"]
                if preset_val is None:
                    next_binding.pop("instructionPreset", None)
                    next_binding.pop("instructions", None)
                else:
                    next_binding["instructionPreset"] = preset_val
                    next_binding.pop("instructions", None)
            elif "instructions" in b:
                next_binding["instructions"] = b["instructions"]
                next_binding.pop("instructionPreset", None)
        elif btype == "tools":
            if b.get("tools") is None:
                next_binding.pop("tools", None)
            else:
                next_binding["tools"] = list(b["tools"])
        elif btype == "allowAskUser":
            next_binding["allowAskUser"] = bool(b["allowAskUser"])
        elif btype == "skills":
            next_binding["loadedSkills"] = list(b["skills"])
        elif btype == "timeout":
            next_binding["turnDurationMs"] = b["turnDurationMs"]
        elif btype == "settlePolicy":
            next_binding["settlePreset"] = b["preset"]

    target_entry: dict[str, Any] | None = None
    eff_model = next_binding.get("model") or (profile.models.get("default") if profile is not None else None)
    if providers is not None and isinstance(eff_model, str) and eff_model:
        try:
            _prov, target_entry = lookup_catalog_model(providers, eff_model)
        except ServiceError:
            target_entry = None

    if has_max_out and clear_max_out:
        prof_max = profile.models.get("maxOutputTokens") if profile is not None else None
        if type(prof_max) is int:
            if target_entry is not None:
                next_binding["maxOutputTokens"] = min(prof_max, int(target_entry["maxOutputTokens"]))
            else:
                next_binding["maxOutputTokens"] = prof_max

    if has_model and target_entry is not None and next_binding.get("model") != prev_model:
        if not has_effort:
            cur_eff = resolve_effective_effort(next_binding)
            supported = target_entry.get("reasoningEfforts") or ()
            if cur_eff is not None and cur_eff not in supported:
                next_binding["effort"] = None
        if not has_max_out:
            entry_max = int(target_entry["maxOutputTokens"])
            cur_max = next_binding.get("maxOutputTokens")
            if type(cur_max) is int:
                if cur_max > entry_max:
                    next_binding["maxOutputTokens"] = entry_max
            elif cur_max is None and profile is not None:
                prof_max = profile.models.get("maxOutputTokens")
                if type(prof_max) is int:
                    next_binding["maxOutputTokens"] = min(prof_max, entry_max)
    return next_binding


def project_and_validate_binding_with_fallback(
    *,
    base_binding: dict[str, Any],
    queued_behavior_lists: list[list[dict[str, Any]]],
    incoming_behaviors: list[dict[str, Any]],
    profile: Any,
    surface: Any,
    binding_fallback: BindingFallbackPolicy = DEFAULT_BINDING_FALLBACK,
    session_id: str = "",
    conversation_id: str = "",
    explicit_max_out: int | None = None,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], int, str | None]:
    """Project persisted ``activeBinding`` + queued directives with ``binding_fallback``, then strictly validate incoming behaviors.

    Persisted/inherited fields that became invalid after a surface change are resolved via
    ``resolve_binding_with_fallback(..., phase="execution")``. Explicit invalid caller fields
    in ``incoming_behaviors`` NEVER fall back and always fail with ``400``.
    """
    providers = surface.providers
    explicit_model = any(b.get("type") == "model" for b in incoming_behaviors)
    explicit_effort = any(b.get("type") == "effort" for b in incoming_behaviors)
    explicit_max = explicit_max_out is not None or any(
        b.get("type") == "maxOutputTokens" for b in incoming_behaviors
    )

    proj = clone(base_binding)
    fallback_reason: str | None = None

    def _resolve_persisted(binding_in: dict[str, Any]) -> tuple[dict[str, Any], str | None]:
        res = resolve_binding_with_fallback(
            surface=surface,
            policy=binding_fallback,
            phase="execution",
            session_id=session_id,
            conversation_id=conversation_id,
            profile_id=profile.id,
            current_binding=binding_in,
        )
        if not res["ok"]:
            raise_for_binding_fallback_failure(
                res,
                phase="execution",
                session_id=session_id,
                conversation_id=conversation_id,
                profile_id=profile.id,
            )
        mat_b, _changed, fb_r = materialize_resolved_binding(binding_in, res)
        return mat_b, fb_r

    if queued_behavior_lists:
        proj, fb_r = _resolve_persisted(proj)
        if fb_r is not None:
            fallback_reason = fb_r
        for q_beh in queued_behavior_lists:
            if not q_beh:
                continue
            proj = apply_binding_behaviors(proj, q_beh, providers=providers, profile=profile)
            proj, fb_r = _resolve_persisted(proj)
            if fb_r is not None:
                fallback_reason = fb_r
        proj = apply_binding_behaviors(proj, incoming_behaviors, providers=providers, profile=profile)
        if explicit_model:
            fallback_reason = None
        elif explicit_effort and fallback_reason == "effort-unsupported":
            fallback_reason = None
    else:
        if explicit_model:
            proj = apply_binding_behaviors(proj, incoming_behaviors, providers=providers, profile=profile)
        elif explicit_effort:
            cur_m = proj.get("model", profile.models["default"])
            model_available = cur_m in allowed_models_for_profile(profile)
            if model_available:
                try:
                    lookup_catalog_model(providers, cur_m)
                except ServiceError:
                    model_available = False
            if not model_available:
                proj, fb_r = _resolve_persisted(proj)
                if fb_r is not None:
                    fallback_reason = fb_r
            proj = apply_binding_behaviors(proj, incoming_behaviors, providers=providers, profile=profile)
        else:
            proj, fb_r = _resolve_persisted(proj)
            if fb_r is not None:
                fallback_reason = fb_r
            proj = apply_binding_behaviors(proj, incoming_behaviors, providers=providers, profile=profile)

    eff_model = proj.get("model", profile.models["default"])
    if not explicit_max and type(proj.get("maxOutputTokens")) is int:
        try:
            _p_chk, e_chk = lookup_catalog_model(providers, eff_model)
            e_max = int(e_chk["maxOutputTokens"])
            if proj["maxOutputTokens"] > e_max:
                proj["maxOutputTokens"] = e_max
        except ServiceError:
            pass

    eff_effort = "" if proj.get("effort") == "" else resolve_effective_effort(proj)
    check_max = explicit_max_out if explicit_max_out is not None else proj.get("maxOutputTokens")
    target_prov, target_entry, resolved_max_out = validate_model_for_profile(
        profile,
        providers,
        eff_model,
        effort=eff_effort,
        max_output_tokens=check_max,
    )
    return proj, target_prov, target_entry, resolved_max_out, fallback_reason


async def run_boundary_commit(
    driver: Any,
    *,
    turn_id: str,
    request_id: str,
    pinned_profile: Any = None,
) -> dict[str, Any]:
    """Single-writer funnel: absorb inbox, stagedEvents, delegation_settled, late results, steer/interrupt, and Tier 3 quota."""
    host = driver.host
    cid = driver.cid
    state_changed = False

    def _commit() -> dict[str, Any]:
        nonlocal state_changed
        if driver._cancel_event.is_set() or host.is_closing(cid):
            return {"action": "cancelled"}
        conv = host.get_conversation(cid)
        if conv is None or conv["lifecycle"] == "closed":
            return {"action": "cancelled"}

        profile = pinned_profile if pinned_profile is not None else host.get_profile(conv["profileKey"])
        boundary_surface = (
            driver._pinned_core
            if getattr(driver, "_pinned_core", None) is not None
            else host._surface
        )
        boundary_providers = boundary_surface.providers
        policy = getattr(host, "binding_fallback", DEFAULT_BINDING_FALLBACK)
        limits = host.effective_limits(profile)
        updated = clone(conv)
        changes: list[dict[str, Any]] = []
        cursor = updated["messageCount"]
        stamp = now()
        wait_refs_to_remove: list[str] = []
        fallback_reason: str | None = None

        def _resolve_updated_binding() -> None:
            nonlocal fallback_reason
            res = resolve_binding_with_fallback(
                surface=boundary_surface,
                policy=policy,
                phase="execution",
                session_id=host.session_id,
                conversation_id=cid,
                profile_id=conv["profileKey"],
                current_binding=updated["activeBinding"],
            )
            if not res["ok"]:
                raise_for_binding_fallback_failure(
                    res,
                    phase="execution",
                    session_id=host.session_id,
                    conversation_id=cid,
                    profile_id=conv["profileKey"],
                )
            next_b, changed, fb_r = materialize_resolved_binding(updated["activeBinding"], res)
            if changed:
                updated["activeBinding"] = next_b
            if fb_r is not None:
                fallback_reason = fb_r

        _resolve_updated_binding()

        # 1. Claim queued inbox messages (and post_to_inbox deliveries) as native role: "event" messages
        driver._inbox_wake_pending = False
        inbox_ch, inbox_events = claim_inbox_changes_and_events(host._journal.records, cid)
        if inbox_ch:
            changes.extend(inbox_ch)
            for ev in inbox_events:
                msg = materialize_runtime_event(
                    ev, index=cursor, turn_id=turn_id, request_id=request_id
                )
                changes.append(message_change(cid, msg))
                cursor += 1

        # 2. Drain stagedEvents (from sideband / conversation_ask)
        staged = list(updated.get("stagedEvents") or [])
        if staged:
            for ev in staged:
                msg = materialize_runtime_event(
                    ev, index=cursor, turn_id=turn_id, request_id=request_id
                )
                changes.append(message_change(cid, msg))
                cursor += 1
            updated["stagedEvents"] = []

        # 2.2. QNX-guarded delegation_settled delivery for (cid, turn_id)
        if (
            updated.get("lifecycle") == "active"
            and (updated.get("activeTurnId") in (None, turn_id))
        ):
            unseen_dels = load_unseen_settled_delegations_for_turn(host._journal.records, cid, turn_id)
            for d in unseen_dels:
                ev = build_delegation_settled_event(delegation=d, created_at=stamp)
                msg = materialize_runtime_event(
                    ev, index=cursor, turn_id=turn_id, request_id=request_id
                )
                changes.append(message_change(cid, msg))
                changes.append(delegation_change({**d, "deliveredToDelegator": True}))
                cursor += 1

        # 2.5. Durably materialize any undelivered late-settled scheduled tool results
        sched_call_ch, sched_msgs, cursor = materialize_late_scheduling_results(
            host._journal.records,
            conversation_id=cid,
            turn_id=turn_id,
            request_id=request_id,
            next_msg_index=cursor,
        )
        if sched_call_ch:
            changes.extend(sched_call_ch)
            for sm in sched_msgs:
                changes.append(message_change(cid, sm))

        # 3. Drain active interrupt directives (takes precedence over steer)
        should_pause_interrupt = False
        reclaim_queued_inputs = False
        absorbed_pd_keys: set[str] = set()
        if driver._interrupt_queue:
            pending_ints = list(driver._interrupt_queue)
            driver._interrupt_queue.clear()
            driver._interrupt_event.clear()
            for item in pending_ints:
                if item.get("reclaim_queued_inputs"):
                    reclaim_queued_inputs = True
                behaviors = item.get("behaviors") or []
                if not behaviors:
                    should_pause_interrupt = True
                else:
                    should_pause_interrupt = False
                    updated["activeBinding"] = apply_binding_behaviors(
                        updated["activeBinding"],
                        behaviors,
                        providers=boundary_providers,
                        profile=profile,
                    )
                    _resolve_updated_binding()
                    for b in behaviors:
                        if b.get("type") == "message":
                            changes.append(
                                message_change(
                                    cid,
                                    {
                                        "index": cursor,
                                        "role": "user",
                                        "content": b["content"],
                                        **({"parts": b["parts"]} if b.get("parts") else {}),
                                        "turnId": turn_id,
                                        "requestId": item["request_id"],
                                        "createdAt": stamp,
                                    },
                                )
                            )
                            cursor += 1
                pd_key = f"conv:{cid}:pending-directive:{item['request_id']}"
                pd = host._journal.records.get(pd_key)
                if isinstance(pd, dict) and pd.get("status") == "queued":
                    changes.append(pending_directive_change({**pd, "status": "absorbed", "absorbedAt": stamp}))
                    absorbed_pd_keys.add(pd_key)

        if reclaim_queued_inputs:
            driver._steer_queue.clear()
            reclaimed_pds: list[dict[str, Any]] = []
            for pd in load_pending_directives(host._journal.records, cid, only_queued=True):
                pd_key = f"conv:{cid}:pending-directive:{pd['requestId']}"
                if pd_key in absorbed_pd_keys:
                    continue
                changes.append(
                    pending_directive_change(
                        build_cancelled_pending_directive_tombstone(pd, cancelled_at=stamp)
                    )
                )
                reclaimed_pds.append(pd)
            if reclaimed_pds:
                del_ch, del_refs = build_reclaimed_queued_delegation_settlements(
                    host._journal.records, reclaimed_pds, stamp=stamp
                )
                if del_ch:
                    changes.extend(del_ch)
                    wait_refs_to_remove.extend(del_refs)
                    state_changed = True

        # 4. Drain steer directives (never drain followUpQueue mid-Turn)
        if driver._steer_queue and not should_pause_interrupt:
            pending_steers = list(driver._steer_queue)
            driver._steer_queue.clear()
            for item in pending_steers:
                behaviors = item.get("behaviors") or []
                updated["activeBinding"] = apply_binding_behaviors(
                    updated["activeBinding"],
                    behaviors,
                    providers=boundary_providers,
                    profile=profile,
                )
                _resolve_updated_binding()
                for b in behaviors:
                    if b.get("type") == "message":
                        changes.append(
                            message_change(
                                cid,
                                {
                                    "index": cursor,
                                    "role": "user",
                                    "content": b["content"],
                                    **({"parts": b["parts"]} if b.get("parts") else {}),
                                    "turnId": turn_id,
                                    "requestId": item["request_id"],
                                    "createdAt": stamp,
                                },
                            )
                        )
                        cursor += 1
                pd_key = f"conv:{cid}:pending-directive:{item['request_id']}"
                pd = host._journal.records.get(pd_key)
                if isinstance(pd, dict) and pd.get("status") == "queued":
                    changes.append(pending_directive_change({**pd, "status": "absorbed", "absorbedAt": stamp}))
                    absorbed_pd_keys.add(pd_key)

        def _append_binding_reconciliation() -> None:
            if updated["activeBinding"].get("model") != conv["activeBinding"].get("model"):
                if hasattr(host, "build_binding_reconciliation_change"):
                    b_ch = host.build_binding_reconciliation_change(changes, stamp=stamp)
                    if b_ch is not None:
                        changes.append(b_ch)

        def _dedup_changes_last_wins(ch_list: list[dict[str, Any]]) -> list[dict[str, Any]]:
            # Preserve order while deduplicating by record id (last write wins).
            last_idx: dict[str, int] = {}
            for idx_c, ch in enumerate(ch_list):
                last_idx[ch["id"]] = idx_c
            return [ch for idx_c, ch in enumerate(ch_list) if last_idx[ch["id"]] == idx_c]

        # 5. Check pause from empty interrupt([]) -> POSIX WUNTRACED
        if should_pause_interrupt:
            driver.clear_cancelled_partial_output()
            updated["messageCount"] = cursor
            updated["lifecycle"] = "paused"
            updated["activeTurnId"] = turn_id
            updated["pauseReason"] = "user_interrupt"
            updated.pop("pauseNote", None)
            updated["updatedAt"] = stamp
            pause_del_ch, pause_del_refs = build_pause_delegation_settlements(
                host._journal.records,
                target_cid=cid,
                pause_reason="user_interrupt",
                stamp=stamp,
            )
            if pause_del_ch:
                # Filter out already-settled queued delegations if reclaim_queued_inputs already cancelled them
                existing_ids = {c["id"] for c in changes}
                for pch in pause_del_ch:
                    if pch["id"] not in existing_ids:
                        changes.append(pch)
            if pause_del_refs:
                wait_refs_to_remove.extend(pause_del_refs)
            changes.append(conversation_change(updated))
            _append_binding_reconciliation()
            fb_map = {cid: fallback_reason} if fallback_reason is not None else None
            host.commit_changes(_dedup_changes_last_wins(changes), fallback_reasons=fb_map)
            if wait_refs_to_remove:
                host.wait_graph.remove_delegations(wait_refs_to_remove)
            state_changed = True
            return {"action": "pause", "conv": updated}

        # 6. Check Tier 3 cumulative maxSessionTokens confirmed lower bound -> Paused(quota_paused) + WUNTRACED
        max_sess_tok = limits.get("maxSessionTokens")
        if max_sess_tok is not None:
            usage_now = host.confirmed_session_tokens_lower_bound()
            if usage_now >= max_sess_tok:
                driver.clear_cancelled_partial_output()
                updated["messageCount"] = cursor
                updated["lifecycle"] = "paused"
                updated["activeTurnId"] = turn_id
                updated["pauseReason"] = "quota_paused"
                updated.pop("pauseNote", None)
                updated["updatedAt"] = stamp
                pause_del_ch, pause_del_refs = build_pause_delegation_settlements(
                    host._journal.records,
                    target_cid=cid,
                    pause_reason="quota_paused",
                    stamp=stamp,
                )
                if pause_del_ch:
                    existing_ids = {c["id"] for c in changes}
                    for pch in pause_del_ch:
                        if pch["id"] not in existing_ids:
                            changes.append(pch)
                if pause_del_refs:
                    wait_refs_to_remove.extend(pause_del_refs)
                changes.append(conversation_change(updated))
                _append_binding_reconciliation()
                fb_map = {cid: fallback_reason} if fallback_reason is not None else None
                host.commit_changes(_dedup_changes_last_wins(changes), fallback_reasons=fb_map)
                if wait_refs_to_remove:
                    host.wait_graph.remove_delegations(wait_refs_to_remove)
                state_changed = True
                return {"action": "pause", "conv": updated}

        appended_messages = cursor > conv["messageCount"]

        # 7. Route handoff: append ONE non-authorizing role: "event" route_handoff iff
        #    no new user/event messages were appended in this BoundaryCommit, we are not
        #    immediately settling a completed candidate, the active window ends with a real
        #    role: "tool", and its immediately preceding assistant(toolCalls) came from a
        #    different actual route (model or modelBindingHash).
        if (
            not appended_messages
            and getattr(driver, "_accepted_contract_output", None) is None
            and getattr(driver, "_pending_reply_candidate", None) is None
        ):
            comp_view = load_compaction_view(host._journal.records, cid)
            raw_msgs = load_active_window_messages(host._journal.records, cid, comp_view)
            eff_msgs = project_effective_messages(raw_msgs, comp_view)
            if eff_msgs and eff_msgs[-1].get("role") == "tool":
                idx = len(eff_msgs) - 1
                while idx >= 0 and eff_msgs[idx].get("role") == "tool":
                    idx -= 1
                if idx >= 0:
                    last_asst = eff_msgs[idx]
                    if last_asst.get("role") == "assistant" and bool(last_asst.get("toolCalls")):
                        active_model_key = updated["activeBinding"].get(
                            "model", profile.models["default"]
                        )
                        active_binding_hash: str | None = None
                        try:
                            target_prov, target_entry = lookup_catalog_model(
                                boundary_providers, active_model_key
                            )
                            active_binding_hash = model_binding_hash(
                                active_model_key, target_prov, target_entry
                            )
                        except ServiceError:
                            active_binding_hash = None
                        from_model = last_asst.get("model")
                        last_hash = last_asst.get("modelBindingHash")
                        route_changed = (
                            isinstance(from_model, str)
                            and bool(from_model)
                            and (
                                from_model != active_model_key
                                or (
                                    isinstance(last_hash, str)
                                    and bool(last_hash)
                                    and isinstance(active_binding_hash, str)
                                    and bool(active_binding_hash)
                                    and last_hash != active_binding_hash
                                )
                            )
                        )
                        if route_changed:
                            ev = build_route_handoff_event(
                                from_model=from_model,
                                to_model=active_model_key,
                                created_at=stamp,
                            )
                            ev_msg = materialize_runtime_event(
                                ev,
                                index=cursor,
                                turn_id=turn_id,
                                request_id=request_id,
                            )
                            changes.append(message_change(cid, ev_msg))
                            cursor += 1

        cleared_pause = False
        if "pauseReason" in updated or "pauseNote" in updated:
            updated.pop("pauseReason", None)
            updated.pop("pauseNote", None)
            cleared_pause = True
        if updated.get("activeTurnId") != turn_id:
            updated["activeTurnId"] = turn_id
            cleared_pause = True
        binding_changed = updated["activeBinding"] != conv["activeBinding"]
        if changes or cleared_pause or binding_changed:
            updated["messageCount"] = cursor
            updated["updatedAt"] = stamp
            changes.append(conversation_change(updated))
            _append_binding_reconciliation()
            fb_map = {cid: fallback_reason} if fallback_reason is not None else None
            host.commit_changes(_dedup_changes_last_wins(changes), fallback_reasons=fb_map)
            if wait_refs_to_remove:
                host.wait_graph.remove_delegations(wait_refs_to_remove)

        return {"action": "continue", "conv": updated, "appended_messages": appended_messages}

    res = await host.run_with_commit_lock(_commit)
    if state_changed:
        host.notify_state_change()
    return res
