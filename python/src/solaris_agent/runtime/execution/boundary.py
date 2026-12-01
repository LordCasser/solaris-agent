"""BoundaryCommit funnel: inbox/backfill/late-result drain, interrupt/steer absorption, and Tier 3 quota pause."""

from typing import Any

from ...records.conversation import (
    conversation_change,
    message_change,
    pending_directive_change,
)
from ...records.synthetic import materialize_synthetic_pair
from ...util.json_copy import clone
from ...util.time import now
from ..collaboration.inbox import claim_inbox_changes_and_exchanges
from ..context.schedule_projection import materialize_late_scheduling_results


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


def apply_binding_behaviors(binding: dict[str, Any], behaviors: list[dict[str, Any]]) -> dict[str, Any]:
    """Merge validated non-message behaviors into a copy of ``activeBinding``."""
    next_binding = clone(binding)
    for b in behaviors:
        btype = b.get("type")
        if btype == "model":
            next_binding["model"] = b["model"]
        elif btype == "effort":
            # Preserve explicit None so cleared effort does NOT fall back to profile.models.defaultEffort.
            next_binding["effort"] = b.get("effort")
        elif btype == "maxOutputTokens":
            next_binding["maxOutputTokens"] = b["maxOutputTokens"]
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
        if driver._cancel_event.is_set():
            return {"action": "cancelled"}
        conv = host.get_conversation(cid)
        if conv is None or conv["lifecycle"] == "closed":
            return {"action": "cancelled"}

        profile = pinned_profile if pinned_profile is not None else host.get_profile(conv["profileKey"])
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
                    updated["activeBinding"] = apply_binding_behaviors(updated["activeBinding"], behaviors)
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
                updated["activeBinding"] = apply_binding_behaviors(updated["activeBinding"], behaviors)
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
