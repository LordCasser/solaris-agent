"""Conversation-level non-intrusive sideband sampling primitive and SidebandCommit collector (Layer 3).

Guarantees:
1. 100% Prefix KV Cache parity: reuses exact system prompt, ``provider_tool_receipt_messages``
   projection, and ``lockedTools`` + ``toolChoice: "none"`` (omitting ``toolChoice`` when
   ``lockedTools`` is empty), or omits tools cleanly when ``tools_mode="disabled"``.
2. Captures closed boundary ``snapshotSeq``, ``activeBranchId``, ``closed_msgs``, and
   ``stagedEvents`` in ONE atomic commit-lock acquisition (zero TOCTOU race with compaction).
3. Enforces ``profile.models.allowed`` & ``reasoningEfforts`` on optional overrides while
   allowing ``profile.context.compaction.model`` from the provider catalog for compaction.
4. Persists attempt usage BEFORE schema validation so schema errors never lose usage.
5. Executes ``on_complete`` OUTSIDE ``commit_lock``, seals immediately, then CAS-commits
   strictly checking ``branchId``, ``activeBranchId``, ``lifecycle != "closed"``,
   ``generation``, ``snapshotSeq``, and ``coveredThroughMsgIndex < messageCount``.
"""

import asyncio
import inspect
import json
from typing import Any, Callable

from ..definitions.config_options import is_reasoning_effort
from ..definitions.profile import resolve_model_retry, resolve_recall_options
from ..definitions.provider import (
    model_binding_hash,
    model_supports_image,
    resolve_effective_provider,
    strip_model_transport_overrides,
)
from ..errors import ModelError, ServiceError
from ..llm.attempt import (
    build_attempt_retry_event,
    run_model_attempt,
)
from ..llm.estimate import estimate_input_tokens
from ..llm.transport_diagnostics import public_diagnostics
from ..records.attempt import attempt_change, request_change
from ..records.closure import closed_boundary_index
from ..records.conversation import (
    compaction_change,
    conversation_change,
    load_active_window_messages,
    load_compaction_view,
    load_conversation_messages,
    load_session_overrides,
    message_change,
)
from ..records.runtime_event import (
    materialize_runtime_event,
    validate_persistent_runtime_event,
)
from ..surface.binding_fallback import (
    DEFAULT_BINDING_FALLBACK,
    raise_for_binding_fallback_failure,
    resolve_binding_with_fallback,
)
from ..surface.skills import load_active_skills
from ..surface.snapshot import compose_turn_surface
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now
from .context.messages import assemble_system_prompt, build_model_messages, fold_tool_history_to_text
from .context.request import build_request_record, build_wire_payload
from .context.selection import (
    allowed_models_for_profile,
    default_compaction_max_output_tokens,
    lookup_catalog_model,
    resolve_context_budget,
    resolve_effective_effort,
    validate_model_for_profile,
)
from .context.tool_assembly import assemble_conversation_tools
from .model_error_policy import DEFAULT_MODEL_ERROR_POLICY, evaluate_model_error_policy
from .tools.evidence import has_delivered_inbox_artifacts, has_own_persisted_artifacts
from .tools.schema import argument_violation


class SidebandCommit:
    """Bounded mutation collector handed to ``sideband`` ``on_complete`` callbacks.

    Callbacks run OUTSIDE the session commit lock. Any recorded mutations are
    queued on this handle and CAS-flushed atomically inside ``commit_lock`` only
    after ``on_complete`` returns and ``seal()`` is called. Late async calls
    after ``seal()`` fail deterministically with ``409 sideband-sealed``.
    """

    def __init__(
        self,
        *,
        target_closed: bool,
        is_target_blocked: Callable[[], bool] | None = None,
    ) -> None:
        self._target_closed = target_closed
        self._is_target_blocked = is_target_blocked
        self._sealed = False
        self.events: list[dict[str, Any]] = []
        self.compaction_view: dict[str, Any] | None = None
        self.meta_updates: dict[str, Any] = {}

    def _is_blocked(self) -> bool:
        if self._target_closed:
            return True
        return bool(self._is_target_blocked is not None and self._is_target_blocked())

    def seal(self) -> None:
        self._sealed = True

    def record_event(self, spec: dict[str, Any]) -> None:
        if self._sealed:
            raise ServiceError("sideband-sealed", 409)
        validated = validate_persistent_runtime_event(spec, allow_created_at=False)
        if self._is_blocked():
            return
        self.events.append(validated)

    def commit_compaction_view(self, view: dict[str, Any]) -> None:
        if self._sealed:
            raise ServiceError("sideband-sealed", 409)
        if self._is_blocked():
            return
        self.compaction_view = view

    def set_conversation_meta(self, key: str, value: Any) -> None:
        if self._sealed:
            raise ServiceError("sideband-sealed", 409)
        if not isinstance(key, str) or not key:
            raise ServiceError("invalid-metadata", 400)
        if self._is_blocked():
            return
        self.meta_updates[key] = value


def _extract_json_candidate(text: str) -> Any:
    trimmed = text.strip()
    if trimmed.startswith("```"):
        lines = trimmed.splitlines()
        if len(lines) >= 2 and lines[-1].strip().startswith("```"):
            trimmed = "\n".join(lines[1:-1]).strip()
    return json.loads(trimmed)


def _has_compact_span(comp_view: dict[str, Any] | None) -> bool:
    if not isinstance(comp_view, dict):
        return False
    return any(e.get("kind") == "compact" for e in comp_view.get("entries") or ())


async def run_sideband(
    *,
    host: Any,
    conversation_id: str,
    directive_prompt: str | Callable[[dict[str, Any]], str | dict[str, Any] | None],
    purpose: str = "sideband",
    model: str | None = None,
    effort: str | None = None,
    max_output_tokens: int | None = None,
    output_schema: dict[str, Any] | None = None,
    tools_mode: str = "inherit",
    on_complete: Callable[[dict[str, Any], SidebandCommit], Any] | None = None,
) -> dict[str, Any] | None:
    """Execute one sideband model call against ``conversation_id``'s latest closed snapshot."""
    if isinstance(directive_prompt, str) and not directive_prompt.strip():
        raise ServiceError("invalid-sideband", 400, {"field": "directivePrompt"})
    if not isinstance(directive_prompt, str) and not callable(directive_prompt):
        raise ServiceError("invalid-sideband", 400, {"field": "directivePrompt"})
    if purpose not in ("sideband", "probe", "compaction"):
        raise ServiceError("invalid-sideband", 400, {"field": "purpose", "value": purpose})
    if tools_mode not in ("inherit", "disabled"):
        raise ServiceError("invalid-sideband", 400, {"field": "toolsMode", "value": tools_mode})

    def _capture() -> dict[str, Any] | None:
        conv = host.get_conversation(conversation_id)
        if conv is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})
        profile = host.get_profile(conv["profileKey"])
        active_binding = conv["activeBinding"]
        comp_cfg = (profile.context or {}).get("compaction") or {}
        comp_override_model = comp_cfg.get("model")
        policy = getattr(host, "binding_fallback", DEFAULT_BINDING_FALLBACK)

        if purpose == "compaction":
            if model is not None:
                chosen_model = model
                is_compaction_override = (
                    isinstance(comp_override_model, str) and chosen_model == comp_override_model
                )
                if is_compaction_override:
                    provider, entry = lookup_catalog_model(host._surface.providers, chosen_model)
                else:
                    allowed_models = allowed_models_for_profile(profile)
                    if chosen_model not in allowed_models:
                        raise ServiceError(
                            "model-not-allowed",
                            400,
                            {"model": chosen_model, "allowedModels": allowed_models},
                        )
                    provider, entry = lookup_catalog_model(host._surface.providers, chosen_model)
            elif isinstance(comp_override_model, str) and comp_override_model:
                chosen_model = comp_override_model
                provider, entry = lookup_catalog_model(host._surface.providers, chosen_model)
            else:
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
                chosen_model = res_b["model"]
                provider = res_b["provider"]
                entry = res_b["entry"]

            supported_efforts = list(entry.get("reasoningEfforts") or ())
            if effort is not None:
                if not is_reasoning_effort(effort) or effort not in supported_efforts:
                    raise ServiceError(
                        "effort-not-allowed",
                        400,
                        {
                            "effort": effort,
                            "model": chosen_model,
                            "supportedEfforts": supported_efforts,
                        },
                    )
                chosen_effort: str | None = effort
            else:
                prof_comp_effort = comp_cfg.get("effort")
                if isinstance(prof_comp_effort, str) and prof_comp_effort in supported_efforts:
                    chosen_effort = prof_comp_effort
                else:
                    # Never blindly inherit main conversation effort; auto-degrade unsupported profile compaction effort.
                    chosen_effort = None

            entry_max = int(entry["maxOutputTokens"])
            if max_output_tokens is not None:
                if (
                    type(max_output_tokens) is not int
                    or max_output_tokens < 1
                    or max_output_tokens > entry_max
                ):
                    raise ServiceError(
                        "invalid-sampling",
                        400,
                        {"maxOutputTokens": max_output_tokens, "limit": entry_max},
                    )
                resolved_max_out = max_output_tokens
            elif type(comp_cfg.get("maxOutputTokens")) is int:
                resolved_max_out = min(int(comp_cfg["maxOutputTokens"]), entry_max)
            else:
                resolved_max_out = default_compaction_max_output_tokens(entry)
        elif model is None:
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
            chosen_model = res_b["model"]
            provider = res_b["provider"]
            entry = res_b["entry"]
            if effort is not None:
                validate_model_for_profile(
                    profile,
                    host._surface.providers,
                    chosen_model,
                    effort=effort,
                )
                chosen_effort = effort
            else:
                chosen_effort = res_b["effort"]
            if max_output_tokens is not None:
                _, _, resolved_max_out = validate_model_for_profile(
                    profile,
                    host._surface.providers,
                    chosen_model,
                    max_output_tokens=max_output_tokens,
                )
            else:
                resolved_max_out = res_b["resolvedMaxOutputTokens"]
        else:
            chosen_model = model
            provider, entry, _ = validate_model_for_profile(
                profile,
                host._surface.providers,
                chosen_model,
            )
            entry_max = int(entry["maxOutputTokens"])
            if effort is not None:
                chosen_effort = effort
            else:
                inh_eff = resolve_effective_effort(active_binding)
                allowed_efforts = entry.get("reasoningEfforts") or ()
                chosen_effort = (
                    inh_eff
                    if isinstance(inh_eff, str) and inh_eff in allowed_efforts
                    else None
                )

            if max_output_tokens is not None:
                chosen_max_out: int | None = max_output_tokens
            else:
                raw_inh_max = active_binding.get("maxOutputTokens")
                chosen_max_out = (
                    min(int(raw_inh_max), entry_max)
                    if type(raw_inh_max) is int and raw_inh_max > 0
                    else None
                )
            provider, entry, resolved_max_out = validate_model_for_profile(
                profile,
                host._surface.providers,
                chosen_model,
                effort=chosen_effort,
                max_output_tokens=chosen_max_out,
            )

        chosen_binding_hash = model_binding_hash(chosen_model, provider, entry)

        drv = getattr(host, "drivers", {}).get(conversation_id)
        pinned_core = (
            drv._pinned_core
            if (drv is not None and drv.is_running and getattr(drv, "_pinned_core", None) is not None)
            else None
        )
        eff_surface = (
            compose_turn_surface(pinned_core, host._surface)
            if pinned_core is not None
            else host._surface
        )
        eff_profile = eff_surface.profiles.get(conv["profileKey"]) or profile
        _, spine_max_bytes = resolve_recall_options(getattr(eff_profile, "context", None))

        budget = resolve_context_budget(profile, entry, resolved_max_out)
        comp_view = load_compaction_view(host._journal.records, conversation_id)
        raw_msgs = load_active_window_messages(
            host._journal.records,
            conversation_id,
            comp_view,
            include_compacted=(
                purpose == "compaction" or (_has_compact_span(comp_view) and spine_max_bytes > 0)
            ),
        )
        closed_end = closed_boundary_index(
            host._journal.records, conversation_id, raw_msgs, compaction_view=comp_view
        )
        closed_msgs = [m for m in raw_msgs if m["index"] < closed_end]
        staged = list(conv.get("stagedEvents") or [])
        cur_branch = (host._journal.records.get("current") or {}).get("branchId")

        loaded_skills = load_active_skills(
            active_binding.get("loadedSkills") or [],
            profile=eff_profile,
            surface=eff_surface,
        )

        if tools_mode == "disabled":
            system_prompt = assemble_system_prompt(
                profile=eff_profile,
                active_binding=active_binding,
                active_tool_defs=[],
                workspace_instructions=eff_surface.workspace_instructions,
                loaded_skills=loaded_skills,
                skill_catalog_text=None,
            )
            wire_tools: list[dict[str, Any]] | None = None
            wire_tool_choice: str | None = None
        else:
            assembled = assemble_conversation_tools(
                profile=eff_profile,
                conv_record=conv,
                surface=eff_surface,
                memory_overrides=host._memory_overrides,
                session_overrides=load_session_overrides(host._journal.records),
                journal=host._journal,
                has_compaction_view=_has_compact_span(comp_view),
                has_inbox_artifacts=has_delivered_inbox_artifacts(host._journal.records, conversation_id),
                has_own_persisted_artifacts=has_own_persisted_artifacts(host._journal.records, conversation_id),
                has_active_background_tasks=host.background_tasks.has_active_for_conversation(conversation_id),
            )
            catalog_text = assembled["skill_disclosure"]["catalog_text"]
            system_prompt = assemble_system_prompt(
                profile=eff_profile,
                active_binding=active_binding,
                active_tool_defs=assembled["tools"],
                workspace_instructions=eff_surface.workspace_instructions,
                loaded_skills=loaded_skills,
                skill_catalog_text=catalog_text,
                has_delegation=assembled["flags"]["has_delegation"],
                can_spawn=assembled["flags"]["can_spawn"],
                can_configure=assembled["flags"]["can_configure"],
                can_manage_children=assembled["flags"]["can_manage_children"],
                can_comm=assembled["flags"]["can_comm"],
                has_submit_output=assembled["flags"]["has_submit_output"],
                has_ask_user=assembled["flags"]["has_ask_user"],
                has_task_board=assembled["flags"]["has_task_board"],
                has_recall_context=assembled["flags"]["has_recall_context"],
                deferred_catalog_text=assembled["deferred_catalog_text"],
                scheduling_limit=assembled["flags"]["scheduling_limit"],
            )
            raw_wt = assembled["wire_tools"]
            wire_tools = raw_wt if raw_wt else None
            wire_tool_choice = "none" if raw_wt else None

        response_format = None
        if output_schema is not None:
            response_format = {
                "type": "json_schema",
                "json_schema": {
                    "name": f"sideband_{purpose}",
                    "strict": True,
                    "schema": clone(output_schema),
                },
            }

        def _build_payload_for(
            msgs_subset: list[dict[str, Any]],
            text: str,
            view_for_payload: dict[str, Any] | None,
        ) -> dict[str, Any]:
            wm = build_model_messages(
                system_prompt=system_prompt,
                raw_messages=msgs_subset,
                compaction_view=view_for_payload,
                staged_events=staged,
                supports_image=model_supports_image(entry),
                artifacts_dir=host.artifacts_dir,
                target_model_key=chosen_model,
                target_model_binding_hash=chosen_binding_hash,
                spine_max_bytes=spine_max_bytes,
            )
            if tools_mode == "disabled":
                wm = fold_tool_history_to_text(wm)
            wm.append({"role": "user", "content": text})
            return build_wire_payload(
                model_entry=entry,
                messages=wm,
                tools=wire_tools,
                max_output_tokens=resolved_max_out,
                reasoning_effort=chosen_effort,
                tool_choice=wire_tool_choice,
                response_format=response_format,
                active_model_key=chosen_model,
                active_model_binding_hash=chosen_binding_hash,
            )

        eff_provider = resolve_effective_provider(provider, entry)
        stripped_entry = strip_model_transport_overrides(entry)

        def _estimate_payload_tokens(
            msgs_subset: list[dict[str, Any]],
            text: str,
            view_override: dict[str, Any] | None = None,
            *,
            use_default_view: bool = True,
        ) -> int:
            pl = _build_payload_for(
                msgs_subset,
                text,
                comp_view if use_default_view else view_override,
            )
            return estimate_input_tokens(pl, eff_provider.get("type"))

        selected_closed_msgs = closed_msgs
        selected_comp_view = comp_view
        if callable(directive_prompt):
            built = directive_prompt({
                "conv": clone(conv),
                "profile": eff_profile,
                "closed_msgs": clone(closed_msgs),
                "comp_view": clone(comp_view) if comp_view is not None else None,
                "snapshot_seq": host._journal.seq,
                "budget": dict(budget),
                "estimate_tokens": _estimate_payload_tokens,
            })
            if built is None:
                return None
            if isinstance(built, dict):
                raw_p = built.get("prompt")
                if not isinstance(raw_p, str) or not raw_p.strip():
                    raise ServiceError("invalid-sideband", 400, {"field": "directivePrompt"})
                prompt_text = raw_p
                if "closed_msgs" in built and isinstance(built["closed_msgs"], list):
                    selected_closed_msgs = built["closed_msgs"]
                if "comp_view" in built:
                    selected_comp_view = built["comp_view"]
            elif isinstance(built, str) and built.strip():
                prompt_text = built
            else:
                raise ServiceError("invalid-sideband", 400, {"field": "directivePrompt"})
        else:
            prompt_text = directive_prompt

        payload = _build_payload_for(selected_closed_msgs, prompt_text, selected_comp_view)
        eff_limits = host.effective_limits(eff_profile) if hasattr(host, "effective_limits") else eff_profile.limits
        return {
            "conv": clone(conv),
            "closed_msgs": clone(selected_closed_msgs),
            "comp_view": clone(selected_comp_view) if selected_comp_view is not None else None,
            "branch_id": cur_branch,
            "active_branch_id": conv.get("activeBranchId"),
            "profile": eff_profile,
            "provider": eff_provider,
            "entry": stripped_entry,
            "model_key": chosen_model,
            "model_binding_hash": chosen_binding_hash,
            "budget": budget,
            "payload": payload,
            "snapshot_seq": host._journal.seq,
            "closed_end": closed_end,
            "target_closed": (
                conv["lifecycle"] == "closed"
                or (hasattr(host, "is_closing") and host.is_closing(conversation_id))
            ),
            "stream_idle_timeout_ms": eff_limits.get("streamIdleTimeoutMs"),
            "model_retry": resolve_model_retry(eff_limits),
        }

    snap = await host.run_with_commit_lock(_capture)
    if snap is None:
        return None

    req_ref = new_ref()
    cred_ref = snap["provider"]["auth"]["credentialRef"]
    retry_policy = snap["model_retry"]
    max_attempts = int(retry_policy["maxAttempts"])
    attempt_number = 1
    started_at = ""
    outcome: dict[str, Any] | None = None

    def _is_closed_for_policy(conv_closed: bool | None = None) -> bool:
        if getattr(host, "_closed", False) or getattr(host, "_resources_closed", False):
            return True
        if snap["target_closed"]:
            return False
        if conv_closed is not None:
            return conv_closed
        if hasattr(host, "is_closing") and host.is_closing(conversation_id):
            return True
        live_c = host.get_conversation(conversation_id)
        return live_c is None or live_c.get("lifecycle") == "closed"

    while True:
        secret = await host.resolve_credential_value(cred_ref)
        started_at = now()
        in_flight_pending = False
        last_model_error: ModelError | None = None

        def _record_pending(
            _num: int = attempt_number,
            _started: str = started_at,
        ) -> None:
            nonlocal in_flight_pending
            att_rec = {
                "requestRef": req_ref,
                "number": _num,
                "status": "pending",
                "conversationId": conversation_id,
                "purpose": purpose,
                "model": snap["model_key"],
                "createdAt": _started,
            }
            if _num == 1:
                req_rec = build_request_record(
                    request_ref=req_ref,
                    purpose=purpose,
                    owner={"conversationId": conversation_id, "snapshotSeq": snap["snapshot_seq"]},
                    model_key=snap["model_key"],
                    provider_id=snap["provider"]["id"],
                    payload=snap["payload"],
                    budget=snap["budget"],
                    created_at=_started,
                    model_binding_hash=snap.get("model_binding_hash"),
                    provider_type=snap["provider"].get("type"),
                )
                host.commit_accounting_changes([request_change(req_rec), attempt_change(att_rec)])
            else:
                host.commit_accounting_changes([attempt_change(att_rec)])
            in_flight_pending = True

        stream_usage: dict[str, Any] = {}
        stream_final_fields: list[str] = []

        def _on_sb_event(ev: dict[str, Any]) -> None:
            if ev.get("type") == "usage":
                if isinstance(ev.get("usage"), dict):
                    stream_usage.update(ev["usage"])
                if isinstance(ev.get("finalFields"), list):
                    for f in ev["finalFields"]:
                        if isinstance(f, str) and f not in stream_final_fields:
                            stream_final_fields.append(f)

        retry_delay_ms: int | None = None
        try:
            await host.run_with_commit_lock(_record_pending)
            outcome = await run_model_attempt(
                protocol=host.protocol,
                provider=snap["provider"],
                model_entry=snap["entry"],
                payload=snap["payload"],
                secret=secret,
                stream_idle_timeout_ms=snap["stream_idle_timeout_ms"],
                on_event=_on_sb_event,
            )
            in_flight_pending = False
        except asyncio.CancelledError:
            if in_flight_pending:
                in_flight_pending = False

                def _record_cancel(
                    _num: int = attempt_number,
                    _started: str = started_at,
                ) -> None:
                    rec: dict[str, Any] = {
                        "requestRef": req_ref,
                        "number": _num,
                        "status": "cancelled",
                        "conversationId": conversation_id,
                        "purpose": purpose,
                        "model": snap["model_key"],
                        "error": {"code": "cancelled"},
                        "createdAt": _started,
                        "finishedAt": now(),
                    }
                    if stream_usage:
                        rec["usage"] = dict(stream_usage)
                    if stream_final_fields:
                        rec["finalFields"] = list(stream_final_fields)
                    host.commit_accounting_changes([attempt_change(rec)])

                try:
                    await host.run_with_commit_lock(_record_cancel)
                except Exception:
                    pass
            raise
        except ModelError as exc:
            in_flight_pending = False
            sanitized_details = public_diagnostics(exc.code, exc.details)

            def _record_model_fail(
                _num: int = attempt_number,
                _started: str = started_at,
                _code: str = exc.code,
                _det: dict[str, Any] | None = sanitized_details,
            ) -> tuple[int, bool]:
                err_obj: dict[str, Any] = {"code": _code}
                if isinstance(_det, dict) and _det:
                    err_obj["details"] = clone(_det)
                rec: dict[str, Any] = {
                    "requestRef": req_ref,
                    "number": _num,
                    "status": "failed",
                    "conversationId": conversation_id,
                    "purpose": purpose,
                    "model": snap["model_key"],
                    "error": err_obj,
                    "createdAt": _started,
                    "finishedAt": now(),
                }
                if stream_usage:
                    rec["usage"] = dict(stream_usage)
                if stream_final_fields:
                    rec["finalFields"] = list(stream_final_fields)
                cseq = int(host.commit_accounting_changes([attempt_change(rec)]))
                live_after_fail = host.get_conversation(conversation_id)
                conv_closed_or_closing = (
                    live_after_fail is None
                    or live_after_fail.get("lifecycle") == "closed"
                    or (hasattr(host, "is_closing") and host.is_closing(conversation_id))
                )
                return cseq, conv_closed_or_closing

            commit_seq, conv_closed_or_closing = await host.run_with_commit_lock(_record_model_fail)

            if _is_closed_for_policy(conv_closed_or_closing):
                raise

            policy_outcome = evaluate_model_error_policy(
                policy=getattr(host, "model_error_policy", DEFAULT_MODEL_ERROR_POLICY),
                session_id=host.session_id,
                conversation_id=conversation_id,
                turn_id=None,
                profile_id=snap["profile"].id,
                purpose=purpose,  # type: ignore[arg-type]
                request_ref=req_ref,
                model=snap["model_key"],
                provider_id=snap["provider"]["id"],
                protocol=snap["provider"].get("type", "chat-completions"),
                attempt_number=attempt_number,
                retry_policy=retry_policy,
                had_delta=False,
                overflow_compacted=False,
                compaction_configured=False,
                has_model_call_budget=True,
                get_remaining_turn_ms=None,
                error=exc,
            )

            if policy_outcome.action == "policy_error":
                assert policy_outcome.policy_error is not None
                raise policy_outcome.policy_error from None

            if policy_outcome.action == "retry" and not _is_closed_for_policy():
                last_model_error = exc
                retry_delay_ms = int(policy_outcome.delay_ms or 0)
                host.emit_watch(
                    build_attempt_retry_event(
                        commit_seq=commit_seq,
                        conversation_id=conversation_id,
                        turn_id=None,
                        request_ref=req_ref,
                        purpose=purpose,
                        model=snap["model_key"],
                        failed_attempt=attempt_number,
                        next_attempt=attempt_number + 1,
                        max_attempts=max_attempts,
                        delay_ms=retry_delay_ms,
                        code=exc.code,
                        had_delta=False,
                        details=sanitized_details,
                    )
                )
            else:
                raise
        except Exception as exc:
            if in_flight_pending:
                in_flight_pending = False

                def _record_fail(
                    _num: int = attempt_number,
                    _started: str = started_at,
                    _exc: Exception = exc,
                ) -> None:
                    rec: dict[str, Any] = {
                        "requestRef": req_ref,
                        "number": _num,
                        "status": "failed",
                        "conversationId": conversation_id,
                        "purpose": purpose,
                        "model": snap["model_key"],
                        "error": {"code": getattr(_exc, "code", "model-error")},
                        "createdAt": _started,
                        "finishedAt": now(),
                    }
                    if stream_usage:
                        rec["usage"] = dict(stream_usage)
                    if stream_final_fields:
                        rec["finalFields"] = list(stream_final_fields)
                    host.commit_accounting_changes([attempt_change(rec)])

                await host.run_with_commit_lock(_record_fail)
            raise

        if retry_delay_ms is not None:
            # Outside run_model_attempt guard (in_flight_pending is False): cancellation
            # during backoff sleep never overwrites committed :k or writes phantom :(k+1).
            if retry_delay_ms > 0:
                await asyncio.sleep(retry_delay_ms / 1000.0)
            if getattr(host, "_closed", False) or getattr(host, "_resources_closed", False):
                raise ServiceError("session-closed", 503)
            if _is_closed_for_policy() and last_model_error is not None:
                raise last_model_error
            attempt_number += 1
            continue
        break

    assert outcome is not None
    finished_at = now()

    def _record_success() -> None:
        existing_req = host._journal.records.get(f"request:{req_ref}")
        req_val = dict(existing_req) if isinstance(existing_req, dict) else {}
        req_val["result"] = {
            "text": outcome["text"],
            "blocks": outcome["blocks"],
            "stop": outcome["stop"],
        }
        host.commit_accounting_changes([
            request_change(req_val),
            attempt_change({
                "requestRef": req_ref,
                "number": attempt_number,
                "status": "succeeded",
                "responseRef": req_ref,
                "conversationId": conversation_id,
                "purpose": purpose,
                "model": snap["model_key"],
                "text": outcome["text"],
                "blocks": outcome["blocks"],
                "stop": outcome["stop"],
                "usage": outcome["usage"],
                **({"finalFields": outcome["finalFields"]} if outcome.get("finalFields") else {}),
                "createdAt": started_at,
                "finishedAt": finished_at,
            }),
        ])

    await host.run_with_commit_lock(_record_success)

    parsed_output: Any = None
    if output_schema is not None:
        stop_val = outcome.get("stop")
        try:
            parsed_output = _extract_json_candidate(outcome["text"])
        except (ValueError, TypeError):
            det: dict[str, Any] = {"reason": "sideband-json-parse-failed"}
            if isinstance(stop_val, str) and stop_val:
                det["stopReason"] = stop_val
            raise ServiceError("invalid-output", 400, det) from None
        violation = argument_violation(output_schema, parsed_output, "output", "$")
        if violation is not None:
            v_det = dict(violation)
            if isinstance(stop_val, str) and stop_val:
                v_det["stopReason"] = stop_val
            raise ServiceError("invalid-output", 400, v_det)

    result_obj: dict[str, Any] = {
        "requestRef": req_ref,
        "snapshotSeq": snap["snapshot_seq"],
        "closedMessageCount": snap["closed_end"],
        "closedMessages": snap["closed_msgs"],
        "existingCompactionView": snap["comp_view"],
        "text": outcome["text"],
        "blocks": outcome["blocks"],
        "stop": outcome["stop"],
        "usage": outcome["usage"],
        **({"output": parsed_output} if output_schema is not None else {}),
    }

    def _is_target_blocked() -> bool:
        if hasattr(host, "is_closing") and host.is_closing(conversation_id):
            return True
        live_c = host.get_conversation(conversation_id)
        return live_c is None or live_c.get("lifecycle") == "closed"

    commit = SidebandCommit(
        target_closed=snap["target_closed"],
        is_target_blocked=_is_target_blocked,
    )
    if on_complete is not None:
        try:
            maybe = on_complete(result_obj, commit)
            if inspect.isawaitable(maybe):
                await maybe
        finally:
            commit.seal()
    else:
        commit.seal()

    committed_seq: int | None = None
    if commit.events or commit.compaction_view is not None or commit.meta_updates:
        def _flush_sideband_mutations() -> None:
            nonlocal committed_seq
            live_branch = (host._journal.records.get("current") or {}).get("branchId")
            if live_branch != snap["branch_id"]:
                return
            live = host.get_conversation(conversation_id)
            if (
                live is None
                or live["lifecycle"] == "closed"
                or (hasattr(host, "is_closing") and host.is_closing(conversation_id))
            ):
                return
            if live.get("activeBranchId") != snap["active_branch_id"]:
                return
            changes: list[dict[str, Any]] = []
            updated_conv: dict[str, Any] | None = None
            if commit.events or commit.meta_updates:
                updated_conv = clone(live)
                if commit.events:
                    if live.get("lifecycle") == "idle":
                        # Global invariant: lifecycle == "idle" => len(stagedEvents) == 0.
                        # Materialize directly into durable role: "event" history!
                        cursor = int(updated_conv.get("messageCount", 0))
                        existing_staged = list(updated_conv.get("stagedEvents") or [])
                        for ev in (*existing_staged, *commit.events):
                            msg = materialize_runtime_event(ev, index=cursor)
                            changes.append(message_change(conversation_id, msg))
                            cursor += 1
                        updated_conv["messageCount"] = cursor
                        updated_conv["stagedEvents"] = []
                    else:
                        staged_list = list(updated_conv.get("stagedEvents") or [])
                        staged_list.extend(commit.events)
                        updated_conv["stagedEvents"] = staged_list
                if commit.meta_updates:
                    meta_obj = dict(updated_conv.get("meta") or {})
                    meta_obj.update(commit.meta_updates)
                    updated_conv["meta"] = meta_obj
                updated_conv["updatedAt"] = now()
                changes.append(conversation_change(updated_conv))
            if commit.compaction_view is not None:
                current_view = load_compaction_view(host._journal.records, conversation_id)
                cur_gen = int(current_view.get("generation", 0)) if current_view else 0
                cur_snap = int(current_view.get("snapshotSeq", 0)) if current_view else 0
                new_gen = int(commit.compaction_view.get("generation", 1))
                new_snap = int(commit.compaction_view.get("snapshotSeq", 0))
                covered_idx = int(commit.compaction_view.get("coveredThroughMsgIndex", -1))
                eff_msg_count = (
                    int(updated_conv.get("messageCount", 0))
                    if updated_conv is not None
                    else int(live.get("messageCount", 0))
                )
                if (
                    new_gen > cur_gen
                    and new_snap >= cur_snap
                    and 0 <= covered_idx < eff_msg_count
                ):
                    changes.append(compaction_change(conversation_id, commit.compaction_view))
            if changes:
                committed_seq = host.commit_changes(changes)

        await host.run_with_commit_lock(_flush_sideband_mutations)
    if committed_seq is not None:
        result_obj["committedSeq"] = committed_seq

    result_obj.pop("closedMessages", None)
    result_obj.pop("existingCompactionView", None)
    return result_obj


__all__ = ["SidebandCommit", "run_sideband"]
