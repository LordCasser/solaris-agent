"""Single-flight selective unit compaction runner (background 0.75 + blocking 0.95 + manual with focus)."""

import asyncio
from dataclasses import dataclass
from typing import Any

from ...definitions.config_options import is_reasoning_effort
from ...definitions.profile import DEFAULT_RECALL_SPINE_MAX_BYTES, resolve_recall_options
from ...errors import ModelError, ServiceError
from ...records.conversation import message_key
from ...surface.binding_fallback import (
    DEFAULT_BINDING_FALLBACK,
    raise_for_binding_fallback_failure,
    resolve_binding_with_fallback,
)
from ...util.time import now
from ..context.compaction_plan import (
    COMPACTION_PLAN_SCHEMA,
    format_compaction_directive,
    slice_compaction_view_for_prefix,
    validate_and_materialize_compaction_plan,
)
from ..context.selection import (
    allowed_models_for_profile,
    default_compaction_max_output_tokens,
    lookup_catalog_model,
)
from ..context.units import build_logical_units
from ..sideband import run_sideband

_NOOP_REASONS: frozenset[str] = frozenset({
    "no-units",
    "already-covered",
    "no-compact-span",
    "no-net-token-reduction",
    "cas-stale",
})


@dataclass
class _InFlightCompaction:
    task: asyncio.Task[dict[str, Any] | None]
    trigger: str
    focus: str | None = None
    prompt: str | None = None
    model: str | None = None
    tools_mode: str | None = None
    max_output_tokens: int | None = None
    effort: str | None = None
    cancel_requested: bool = False


class ConversationCompactor:
    """Single-flight per-conversation selective compaction coordinator (Layer 4)."""

    def __init__(self) -> None:
        self._in_flight: dict[str, _InFlightCompaction] = {}

    def is_running(self, conversation_id: str) -> bool:
        entry = self._in_flight.get(conversation_id)
        return entry is not None and not entry.task.done()

    def running_task(self, conversation_id: str) -> asyncio.Task[Any] | None:
        entry = self._in_flight.get(conversation_id)
        if entry is not None and not entry.task.done():
            return entry.task
        return None

    def all_running_tasks(self) -> list[asyncio.Task[Any]]:
        return [
            entry.task
            for entry in list(self._in_flight.values())
            if not entry.task.done()
        ]

    async def _execute_once(
        self,
        host: Any,
        conversation_id: str,
        *,
        trigger: str,
        focus: str | None = None,
        prompt: str | None = None,
        model: str | None = None,
        tools_mode: str | None = None,
        max_output_tokens: int | None = None,
        effort: str | None = None,
    ) -> dict[str, Any] | None:
        # P1-6: Capture units and build compaction directive atomically inside run_sideband's SINGLE commit lock!
        def _peek_config() -> tuple[str | None, str, bool]:
            conv = host.get_conversation(conversation_id)
            if conv is None or conv["lifecycle"] == "closed" or host.is_closing(conversation_id):
                return model, (tools_mode if tools_mode is not None else "inherit"), True
            profile = host.get_profile(conv["profileKey"])
            comp_cfg = (profile.context or {}).get("compaction") or {}
            eff_model = model if model is not None else comp_cfg.get("model")
            eff_tools_mode = (
                tools_mode
                if tools_mode is not None
                else comp_cfg.get("toolsMode", "inherit")
            )
            return eff_model, eff_tools_mode, False

        captured_model, captured_tools_mode, blocked_before_start = await host.run_with_commit_lock(_peek_config)
        if blocked_before_start:
            return None
        started_emitted = False
        settle_status = "noop"
        settle_reason = "no-units"
        observed_stop_reason: str | None = None
        selected_covered_seq: int | None = None
        selected_suffix_entries: list[dict[str, Any]] = []
        original_view_snapshot: dict[str, Any] | None = None
        captured_spine_max_bytes: int = DEFAULT_RECALL_SPINE_MAX_BYTES

        def _build_directive(snap_ctx: dict[str, Any]) -> str | dict[str, Any] | None:
            nonlocal started_emitted, settle_status, settle_reason
            nonlocal selected_covered_seq, selected_suffix_entries, original_view_snapshot
            nonlocal captured_spine_max_bytes
            conv = snap_ctx["conv"]
            if conv["lifecycle"] == "closed" or host.is_closing(conversation_id):
                return None
            profile = snap_ctx["profile"]
            _, captured_spine_max_bytes = resolve_recall_options(getattr(profile, "context", None))
            closed_msgs = snap_ctx["closed_msgs"]
            existing_view = snap_ctx["comp_view"]
            units, _, _ = build_logical_units(
                closed_msgs,
                existing_view,
                spine_max_bytes=captured_spine_max_bytes,
            )
            started_emitted = True
            host.emit_watch({
                "type": "compaction_started",
                "conversationId": conversation_id,
                "trigger": trigger,
                "snapshotSeq": snap_ctx["snapshot_seq"],
                **({"focus": focus} if focus else {}),
            })
            if len(units) == 0:
                settle_status = "noop"
                settle_reason = "no-units"
                return None
            comp_cfg = (profile.context or {}).get("compaction") or {}
            effective_prompt = prompt if prompt is not None else comp_cfg.get("prompt")
            available_budget = int(snap_ctx["budget"]["availableInputTokens"])
            estimate_tokens = snap_ctx["estimate_tokens"]

            full_directive = format_compaction_directive(
                units,
                custom_prompt=effective_prompt,
                focus=focus,
            )
            full_est = estimate_tokens(
                closed_msgs, full_directive, existing_view, use_default_view=False
            )
            if full_est <= available_budget:
                selected_covered_seq = snap_ctx["snapshot_seq"]
                selected_suffix_entries = []
                original_view_snapshot = existing_view
                return full_directive

            def _slice_k(k: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any] | None, list[dict[str, Any]], str]:
                p_units = units[:k]
                end_idx = p_units[-1]["endMsgIndex"]
                p_msgs = [m for m in closed_msgs if m["index"] <= end_idx]
                p_view, s_entries = slice_compaction_view_for_prefix(existing_view, end_idx)
                p_dir = format_compaction_directive(
                    p_units,
                    custom_prompt=effective_prompt,
                    focus=focus,
                )
                return p_units, p_msgs, p_view, s_entries, p_dir

            u1_units, u1_msgs, u1_view, u1_suffix, u1_dir = _slice_k(1)
            u1_est = estimate_tokens(u1_msgs, u1_dir, u1_view, use_default_view=False)
            if u1_est > available_budget:
                settle_status = "failed"
                settle_reason = "compaction-input-too-large"
                return None

            best_k = 1
            best_tuple = (u1_units, u1_msgs, u1_view, u1_suffix, u1_dir)
            lo, hi = 2, len(units) - 1
            while lo <= hi:
                mid = (lo + hi) // 2
                cand = _slice_k(mid)
                cand_est = estimate_tokens(cand[1], cand[4], cand[2], use_default_view=False)
                if cand_est <= available_budget:
                    best_k = mid
                    best_tuple = cand
                    lo = mid + 1
                else:
                    hi = mid - 1

            prefix_units, prefix_msgs, prefix_view, suffix_entries, prefix_dir = best_tuple
            end_idx = prefix_units[-1]["endMsgIndex"]
            sec = getattr(host._journal, "secondary_meta", None)
            end_seq = (
                sec.latest_non_null_seq.get(message_key(conversation_id, end_idx))
                if sec is not None
                else None
            )
            selected_covered_seq = (
                int(end_seq)
                if type(end_seq) is int and end_seq > 0
                else int(snap_ctx["snapshot_seq"])
            )
            selected_suffix_entries = suffix_entries
            original_view_snapshot = existing_view
            return {
                "prompt": prefix_dir,
                "closed_msgs": prefix_msgs,
                "comp_view": prefix_view,
            }

        committed_view: dict[str, Any] | None = None

        def _on_complete(result: dict[str, Any], commit: Any) -> None:
            nonlocal committed_view, settle_status, settle_reason, observed_stop_reason
            stop_val = result.get("stop")
            if isinstance(stop_val, str) and stop_val:
                observed_stop_reason = stop_val
            plan = result.get("output")
            view, reason = validate_and_materialize_compaction_plan(
                plan=plan,
                messages=result["closedMessages"],
                existing_view=result["existingCompactionView"],
                snapshot_seq=result["snapshotSeq"],
                created_at=now(),
                covered_through_seq=selected_covered_seq,
                preserved_suffix_entries=selected_suffix_entries or None,
                original_existing_view=original_view_snapshot,
                spine_max_bytes=captured_spine_max_bytes,
            )
            if view is not None:
                committed_view = view
                commit.commit_compaction_view(view)
            elif reason:
                if reason in _NOOP_REASONS:
                    settle_status = "noop"
                    settle_reason = reason
                else:
                    settle_status = "failed"
                    settle_reason = "stop-length" if observed_stop_reason == "length" else reason

        try:
            res = await run_sideband(
                host=host,
                conversation_id=conversation_id,
                directive_prompt=_build_directive,
                purpose="compaction",
                model=captured_model,
                effort=effort,
                max_output_tokens=max_output_tokens,
                output_schema=COMPACTION_PLAN_SCHEMA,
                tools_mode=captured_tools_mode,
                on_complete=_on_complete,
            )
        except asyncio.CancelledError:
            if started_emitted:
                host.emit_watch({
                    "type": "compaction_settled",
                    "conversationId": conversation_id,
                    "trigger": trigger,
                    "compacted": False,
                    "status": "cancelled",
                    "reason": "cancelled",
                })
            raise
        except ModelError as exc:
            if started_emitted:
                err_reason = "context-overflow" if exc.code == "context-overflow" else "model-error"
                host.emit_watch({
                    "type": "compaction_settled",
                    "conversationId": conversation_id,
                    "trigger": trigger,
                    "compacted": False,
                    "status": "failed",
                    "reason": err_reason,
                })
            raise
        except ServiceError as exc:
            if started_emitted:
                det = exc.details if isinstance(exc.details, dict) else {}
                stop_r = det.get("stopReason")
                if exc.code == "invalid-output":
                    if stop_r == "length":
                        err_reason = "stop-length"
                    elif det.get("reason") == "sideband-json-parse-failed":
                        err_reason = "invalid-json"
                    else:
                        err_reason = "invalid-spans"
                else:
                    err_reason = "context-overflow" if exc.code == "context-overflow" else "model-error"
                ev: dict[str, Any] = {
                    "type": "compaction_settled",
                    "conversationId": conversation_id,
                    "trigger": trigger,
                    "compacted": False,
                    "status": "failed",
                    "reason": err_reason,
                }
                if isinstance(stop_r, str) and stop_r:
                    ev["stopReason"] = stop_r
                host.emit_watch(ev)
            raise
        except Exception:
            if started_emitted:
                host.emit_watch({
                    "type": "compaction_settled",
                    "conversationId": conversation_id,
                    "trigger": trigger,
                    "compacted": False,
                    "status": "failed",
                    "reason": "model-error",
                })
            raise

        if res is None:
            if started_emitted:
                host.emit_watch({
                    "type": "compaction_settled",
                    "conversationId": conversation_id,
                    "trigger": trigger,
                    "compacted": False,
                    "status": settle_status,
                    "reason": settle_reason,
                })
            return None

        stop_extra = {"stopReason": observed_stop_reason} if observed_stop_reason else {}
        if committed_view is not None and "committedSeq" in res:
            host.emit_watch({
                "type": "compaction_settled",
                "conversationId": conversation_id,
                "trigger": trigger,
                "compacted": True,
                "status": "committed",
                "commitSeq": res["committedSeq"],
                "viewId": committed_view.get("viewId") or f"cv_{committed_view['generation']}",
                "coveredThroughSeq": committed_view.get("coveredThroughSeq", committed_view["snapshotSeq"]),
                "beforeTokens": committed_view["beforeTokens"],
                "afterTokens": committed_view["afterTokens"],
                **stop_extra,
            })
            return committed_view

        if committed_view is not None and "committedSeq" not in res:
            settle_status = "noop"
            settle_reason = "cas-stale"

        if started_emitted:
            host.emit_watch({
                "type": "compaction_settled",
                "conversationId": conversation_id,
                "trigger": trigger,
                "compacted": False,
                "status": settle_status,
                "reason": settle_reason,
                **stop_extra,
            })
        return None

    def _start(
        self,
        host: Any,
        conversation_id: str,
        *,
        trigger: str,
        focus: str | None = None,
        prompt: str | None = None,
        model: str | None = None,
        tools_mode: str | None = None,
        max_output_tokens: int | None = None,
        effort: str | None = None,
    ) -> _InFlightCompaction:
        async def _guarded() -> dict[str, Any] | None:
            try:
                return await self._execute_once(
                    host,
                    conversation_id,
                    trigger=trigger,
                    focus=focus,
                    prompt=prompt,
                    model=model,
                    tools_mode=tools_mode,
                    max_output_tokens=max_output_tokens,
                    effort=effort,
                )
            finally:
                cur = self._in_flight.get(conversation_id)
                if cur is entry:
                    self._in_flight.pop(conversation_id, None)
                if hasattr(host, "notify_state_change"):
                    host.notify_state_change()

        task: asyncio.Task[dict[str, Any] | None] = asyncio.create_task(_guarded())
        entry = _InFlightCompaction(
            task=task,
            trigger=trigger,
            focus=focus,
            prompt=prompt,
            model=model,
            tools_mode=tools_mode,
            max_output_tokens=max_output_tokens,
            effort=effort,
        )
        self._in_flight[conversation_id] = entry
        return entry

    def _start_or_join(
        self,
        host: Any,
        conversation_id: str,
        *,
        trigger: str,
    ) -> asyncio.Task[dict[str, Any] | None]:
        existing = self._in_flight.get(conversation_id)
        if existing is not None and not existing.task.done():
            return existing.task
        return self._start(host, conversation_id, trigger=trigger).task

    def trigger_background(self, host: Any, conversation_id: str) -> None:
        """Launch detached soft-watermark compaction; failures are 100% fault-isolated."""
        conv = host.get_conversation(conversation_id)
        if conv is None or conv.get("lifecycle") == "closed" or host.is_closing(conversation_id):
            return
        if self.is_running(conversation_id):
            return
        task = self._start_or_join(host, conversation_id, trigger="background")

        def _swallow(t: asyncio.Task[Any]) -> None:
            if not t.cancelled():
                _ = t.exception()

        task.add_done_callback(_swallow)

    async def run_blocking(
        self,
        host: Any,
        conversation_id: str,
        *,
        cancel_event: asyncio.Event,
        interrupt_event: asyncio.Event,
    ) -> dict[str, Any] | None:
        """Single-flight await or run blocking compaction; abortable by interrupt/cancel and fault-tolerant."""
        task = self._start_or_join(host, conversation_id, trigger="blocking")
        cancel_wait = asyncio.create_task(cancel_event.wait())
        int_wait = asyncio.create_task(interrupt_event.wait())
        try:
            done, pending = await asyncio.wait(
                {task, cancel_wait, int_wait},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for p in pending:
                if p is not task:
                    p.cancel()
            if task in done:
                try:
                    return task.result()
                except Exception:
                    # P0-10: Degrade gracefully if compaction fails; never crash the foreground turn!
                    return None
            # Interrupted or cancelled while waiting on BlockingCompact!
            return None
        finally:
            cancel_wait.cancel()
            int_wait.cancel()

    async def run_manual(
        self,
        host: Any,
        conversation_id: str,
        *,
        focus: str | None = None,
        prompt: str | None = None,
        model: str | None = None,
        tools_mode: str | None = None,
        max_output_tokens: int | None = None,
        effort: str | None = None,
    ) -> dict[str, Any] | None:
        """Explicit host-triggered compaction with strict pre-validation BEFORE preemption & compaction_started."""
        if focus is not None and (not isinstance(focus, str) or not focus.strip()):
            raise ServiceError("invalid-arguments", 400, {"field": "focus"})
        if prompt is not None and (not isinstance(prompt, str) or not prompt.strip()):
            raise ServiceError("invalid-arguments", 400, {"field": "prompt"})
        if tools_mode is not None and tools_mode not in ("inherit", "disabled"):
            raise ServiceError("invalid-arguments", 400, {"field": "toolsMode", "value": tools_mode})
        if model is not None and (not isinstance(model, str) or not model):
            raise ServiceError("invalid-arguments", 400, {"field": "model"})
        if effort is not None and not isinstance(effort, str):
            raise ServiceError("invalid-arguments", 400, {"field": "effort"})
        if max_output_tokens is not None and type(max_output_tokens) is not int:
            raise ServiceError("invalid-arguments", 400, {"field": "maxOutputTokens"})

        clean_focus = focus.strip() if isinstance(focus, str) else None
        clean_prompt = prompt.strip() if isinstance(prompt, str) else None

        def _verify_and_prevalidate() -> dict[str, Any]:
            conv = host.get_conversation(conversation_id)
            if conv is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})
            if conv.get("lifecycle") == "closed" or host.is_closing(conversation_id):
                raise ServiceError("conversation-closed", 409, {"conversationId": conversation_id})
            profile = host.get_profile(conv["profileKey"])
            comp_cfg = (profile.context or {}).get("compaction") or {}
            comp_override_model = comp_cfg.get("model")
            active_binding = conv["activeBinding"]
            policy = getattr(host, "binding_fallback", DEFAULT_BINDING_FALLBACK)

            def _resolve_inherited_model() -> tuple[str, dict[str, Any]]:
                res_b = resolve_binding_with_fallback(
                    surface=host._surface,
                    policy=policy,
                    phase="execution",
                    session_id=host.session_id,
                    conversation_id=conversation_id,
                    profile_id=conv["profileKey"],
                    current_binding=active_binding,
                )
                if not res_b["ok"]:
                    raise_for_binding_fallback_failure(
                        res_b,
                        phase="execution",
                        session_id=host.session_id,
                        conversation_id=conversation_id,
                        profile_id=conv["profileKey"],
                    )
                return res_b["model"], res_b["entry"]

            if model is not None:
                eff_model = model
                if isinstance(comp_override_model, str) and eff_model == comp_override_model:
                    _prov, entry = lookup_catalog_model(host._surface.providers, eff_model)
                else:
                    allowed_models = allowed_models_for_profile(profile)
                    if eff_model not in allowed_models:
                        raise ServiceError(
                            "model-not-allowed",
                            400,
                            {"model": eff_model, "allowedModels": allowed_models},
                        )
                    _prov, entry = lookup_catalog_model(host._surface.providers, eff_model)
            elif isinstance(comp_override_model, str) and comp_override_model:
                eff_model = comp_override_model
                _prov, entry = lookup_catalog_model(host._surface.providers, eff_model)
            else:
                eff_model, entry = _resolve_inherited_model()

            supported_efforts = list(entry.get("reasoningEfforts") or ())
            if effort is not None:
                if not is_reasoning_effort(effort) or effort not in supported_efforts:
                    raise ServiceError(
                        "effort-not-allowed",
                        400,
                        {
                            "effort": effort,
                            "model": eff_model,
                            "supportedEfforts": supported_efforts,
                        },
                    )

            entry_max = int(entry["maxOutputTokens"])
            if max_output_tokens is not None:
                if max_output_tokens < 1 or max_output_tokens > entry_max:
                    raise ServiceError(
                        "invalid-sampling",
                        400,
                        {"maxOutputTokens": max_output_tokens, "limit": entry_max},
                    )

            # Compute default background values so we preempt whenever ANY explicit override differs.
            if isinstance(comp_override_model, str) and comp_override_model:
                bg_model = comp_override_model
                bg_eff_model_entry = entry if bg_model == eff_model else lookup_catalog_model(host._surface.providers, bg_model)[1]
            elif model is None:
                bg_model = eff_model
                bg_eff_model_entry = entry
            else:
                bg_model, bg_eff_model_entry = _resolve_inherited_model()
            bg_tools_mode = comp_cfg.get("toolsMode", "inherit")
            bg_prompt = comp_cfg.get("prompt")
            bg_entry_max = int(bg_eff_model_entry["maxOutputTokens"])
            bg_max_out = (
                min(int(comp_cfg["maxOutputTokens"]), bg_entry_max)
                if type(comp_cfg.get("maxOutputTokens")) is int
                else default_compaction_max_output_tokens(bg_eff_model_entry)
            )
            bg_supported = list(bg_eff_model_entry.get("reasoningEfforts") or ())
            prof_comp_eff = comp_cfg.get("effort")
            bg_effort = (
                prof_comp_eff
                if isinstance(prof_comp_eff, str) and prof_comp_eff in bg_supported
                else None
            )
            return {
                "bg_model": bg_model,
                "bg_tools_mode": bg_tools_mode,
                "bg_prompt": bg_prompt,
                "bg_max_out": bg_max_out,
                "bg_effort": bg_effort,
            }

        bg_defaults = await host.run_with_commit_lock(_verify_and_prevalidate)
        existing = self._in_flight.get(conversation_id)
        if existing is not None and not existing.task.done():
            ex_model = existing.model if existing.model is not None else bg_defaults["bg_model"]
            ex_tools = existing.tools_mode if existing.tools_mode is not None else bg_defaults["bg_tools_mode"]
            ex_prompt = existing.prompt if existing.prompt is not None else bg_defaults["bg_prompt"]
            ex_max_out = (
                existing.max_output_tokens
                if existing.max_output_tokens is not None
                else bg_defaults["bg_max_out"]
            )
            ex_effort = existing.effort if existing.effort is not None else bg_defaults["bg_effort"]
            should_preempt = (
                existing.trigger == "background"
                and (
                    (clean_focus is not None and existing.focus != clean_focus)
                    or (clean_prompt is not None and ex_prompt != clean_prompt)
                    or (model is not None and ex_model != model)
                    or (tools_mode is not None and ex_tools != tools_mode)
                    or (max_output_tokens is not None and ex_max_out != max_output_tokens)
                    or (effort is not None and ex_effort != effort)
                )
            )
            if should_preempt:
                if not existing.cancel_requested:
                    existing.cancel_requested = True
                    existing.task.cancel()
                await asyncio.gather(existing.task, return_exceptions=True)
                if self._in_flight.get(conversation_id) is existing and existing.task.done():
                    self._in_flight.pop(conversation_id, None)
                await host.run_with_commit_lock(_verify_and_prevalidate)
                existing_after = self._in_flight.get(conversation_id)
                if existing_after is not None and not existing_after.task.done():
                    return await existing_after.task
            else:
                return await existing.task

        entry = self._start(
            host,
            conversation_id,
            trigger="manual",
            focus=clean_focus,
            prompt=clean_prompt,
            model=model,
            tools_mode=tools_mode,
            max_output_tokens=max_output_tokens,
            effort=effort,
        )
        return await entry.task

    async def cancel_conversation(self, conversation_id: str) -> None:
        """Cancel and settle any in-flight compaction task for ``conversation_id`` (P2-8)."""
        entry = self._in_flight.get(conversation_id)
        if entry is not None:
            if not entry.task.done():
                if not entry.cancel_requested:
                    entry.cancel_requested = True
                    entry.task.cancel()
                await asyncio.gather(entry.task, return_exceptions=True)
            if self._in_flight.get(conversation_id) is entry and entry.task.done():
                self._in_flight.pop(conversation_id, None)

    async def close(self) -> None:
        entries = list(self._in_flight.items())
        tasks = [e.task for _, e in entries]
        for _, entry in entries:
            if not entry.task.done() and not entry.cancel_requested:
                entry.cancel_requested = True
                entry.task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for cid, entry in entries:
            if self._in_flight.get(cid) is entry and entry.task.done():
                self._in_flight.pop(cid, None)
