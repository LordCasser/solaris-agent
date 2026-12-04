"""BoundaryCommit funnel: inbox/backfill/late-result drain, interrupt/steer absorption, and Tier 3 quota pause."""

from typing import Any

from ...definitions.provider import model_binding_hash
from ...errors import ServiceError
from ...records.conversation import (
    conversation_change,
    load_active_window_messages,
    load_compaction_view,
    message_change,
    pending_directive_change,
)
from ...records.synthetic import build_route_handoff_exchange, materialize_synthetic_pair
from ...util.json_copy import clone
from ...util.time import now
from ..collaboration.inbox import claim_inbox_changes_and_exchanges
from ..context.schedule_projection import materialize_late_scheduling_results
from ..context.selection import lookup_catalog_model, resolve_effective_effort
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
    """Merge validated non-message behaviors into a copy of ``activeBinding``.

    When ``behaviors`` switches ``model`` without explicitly setting ``effort`` or
    ``maxOutputTokens``, and the target catalog model is resolvable via ``providers``,
    incompatible inherited/profile-default ``effort`` is explicitly cleared to ``None``
    and inherited/profile-default ``maxOutputTokens`` exceeding the new model's limit
    is clamped to ``model_entry["maxOutputTokens"]``.
    """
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
            # Preserve explicit None so cleared effort does NOT fall back to profile.models.defaultEffort.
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


async def run_boundary_commit(
    driver: Any,
    *,
    turn_id: str,
    request_id: str,
    pinned_profile: Any = None,
) -> dict[str, Any]:
    """Single-writer funnel: absorb stagedBackfills, inbox, late results, steer, interrupt, and Tier 3 token check."""
    host = driver.host
    cid = driver.cid

    def _commit() -> dict[str, Any]:
        if driver._cancel_event.is_set() or host.is_closing(cid):
            return {"action": "cancelled"}
        conv = host.get_conversation(cid)
        if conv is None or conv["lifecycle"] == "closed":
            return {"action": "cancelled"}

        profile = pinned_profile if pinned_profile is not None else host.get_profile(conv["profileKey"])
        boundary_providers = (
            driver._pinned_core.providers
            if getattr(driver, "_pinned_core", None) is not None
            else host.providers
        )
        limits = host.effective_limits(profile)
        updated = clone(conv)
        changes: list[dict[str, Any]] = []
        cursor = updated["messageCount"]
        stamp = now()

        # 1. Claim queued inbox messages (and post_event deliveries) as paired synthetic exchanges
        driver._inbox_wake_pending = False
        inbox_ch, inbox_ex = claim_inbox_changes_and_exchanges(host.records, cid)
        if inbox_ch:
            changes.extend(inbox_ch)
            for ex in inbox_ex:
                a_msg, t_msg = materialize_synthetic_pair(
                    ex, start_index=cursor, turn_id=turn_id, request_id=request_id
                )
                changes.append(message_change(cid, a_msg))
                changes.append(message_change(cid, t_msg))
                cursor += 2

        # 2. Drain stagedBackfills (from sideband / conversation_ask)
        staged = list(updated.get("stagedBackfills") or [])
        if staged:
            for ex in staged:
                a_msg, t_msg = materialize_synthetic_pair(
                    ex, start_index=cursor, turn_id=turn_id, request_id=request_id
                )
                changes.append(message_change(cid, a_msg))
                changes.append(message_change(cid, t_msg))
                cursor += 2
            updated["stagedBackfills"] = []

        # 2.5. Durably materialize any undelivered late-settled scheduled tool results
        sched_call_ch, sched_msgs, cursor = materialize_late_scheduling_results(
            host.records,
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
        if driver._interrupt_queue:
            pending_ints = list(driver._interrupt_queue)
            driver._interrupt_queue.clear()
            driver._interrupt_event.clear()
            for item in pending_ints:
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
                pd = host.records.get(pd_key)
                if isinstance(pd, dict) and pd.get("status") == "queued":
                    changes.append(pending_directive_change({**pd, "status": "absorbed", "absorbedAt": stamp}))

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
                pd = host.records.get(pd_key)
                if isinstance(pd, dict) and pd.get("status") == "queued":
                    changes.append(pending_directive_change({**pd, "status": "absorbed", "absorbedAt": stamp}))

        def _append_binding_reconciliation() -> None:
            if updated["activeBinding"].get("model") != conv["activeBinding"].get("model"):
                if hasattr(host, "build_binding_reconciliation_change"):
                    b_ch = host.build_binding_reconciliation_change(changes, stamp=stamp)
                    if b_ch is not None:
                        changes.append(b_ch)

        # 5. Check pause from empty interrupt([])
        if should_pause_interrupt:
            updated["messageCount"] = cursor
            updated["lifecycle"] = "paused"
            updated["pauseReason"] = "user_interrupt"
            updated.pop("pauseNote", None)
            updated["updatedAt"] = stamp
            changes.append(conversation_change(updated))
            _append_binding_reconciliation()
            host.commit_changes(changes)
            return {"action": "pause", "conv": updated}

        # 6. Check Tier 3 cumulative maxSessionTokens watermark -> Paused(quota_paused)
        max_sess_tok = limits.get("maxSessionTokens")
        if max_sess_tok is not None:
            usage_now = host.total_session_tokens()
            if usage_now >= max_sess_tok:
                updated["messageCount"] = cursor
                updated["lifecycle"] = "paused"
                updated["pauseReason"] = "quota_paused"
                updated.pop("pauseNote", None)
                updated["updatedAt"] = stamp
                changes.append(conversation_change(updated))
                _append_binding_reconciliation()
                host.commit_changes(changes)
                return {"action": "pause", "conv": updated}

        appended_messages = cursor > conv["messageCount"]

        # 7. Route handoff: append ONE non-authorizing synthetic route_handoff pair iff
        #    no new user/synthetic messages were appended in this BoundaryCommit, we are not
        #    immediately settling a completed candidate, the active window ends with a real
        #    non-synthetic role: "tool", and its immediately preceding real assistant(toolCalls)
        #    came from a different actual route (model or modelBindingHash).
        if (
            not appended_messages
            and getattr(driver, "_accepted_contract_output", None) is None
            and getattr(driver, "_pending_reply_candidate", None) is None
        ):
            comp_view = load_compaction_view(host.records, cid)
            raw_msgs = load_active_window_messages(host.records, cid, comp_view)
            eff_msgs = project_effective_messages(raw_msgs, comp_view)
            if (
                eff_msgs
                and eff_msgs[-1].get("role") == "tool"
                and eff_msgs[-1].get("synthetic") is not True
            ):
                idx = len(eff_msgs) - 1
                while (
                    idx >= 0
                    and eff_msgs[idx].get("role") == "tool"
                    and eff_msgs[idx].get("synthetic") is not True
                ):
                    idx -= 1
                if idx >= 0:
                    last_asst = eff_msgs[idx]
                    if (
                        last_asst.get("role") == "assistant"
                        and last_asst.get("synthetic") is not True
                        and bool(last_asst.get("toolCalls"))
                    ):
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
                            ex = build_route_handoff_exchange(
                                from_model=from_model,
                                to_model=active_model_key,
                                created_at=stamp,
                            )
                            a_msg, t_msg = materialize_synthetic_pair(
                                ex,
                                start_index=cursor,
                                turn_id=turn_id,
                                request_id=request_id,
                            )
                            changes.append(message_change(cid, a_msg))
                            changes.append(message_change(cid, t_msg))
                            cursor += 2

        cleared_pause = False
        if "pauseReason" in updated or "pauseNote" in updated:
            updated.pop("pauseReason", None)
            updated.pop("pauseNote", None)
            cleared_pause = True
        if changes or cleared_pause:
            updated["messageCount"] = cursor
            updated["updatedAt"] = stamp
            changes.append(conversation_change(updated))
            _append_binding_reconciliation()
            host.commit_changes(changes)

        return {"action": "continue", "conv": updated, "appended_messages": appended_messages}

    return await host.run_with_commit_lock(_commit)
