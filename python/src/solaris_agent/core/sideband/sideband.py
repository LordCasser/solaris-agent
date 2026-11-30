"""Conversation-level non-intrusive sideband sampling primitive (Layer 3).

Guarantees:
1. 100% Prefix KV Cache parity: reuses exact system prompt, ``provider_tool_receipt_messages``
   projection, and ``lockedTools`` + ``toolChoice: "none"`` (omitting ``toolChoice`` when
   ``lockedTools`` is empty).
2. Captures closed boundary ``snapshotSeq``, ``activeBranchId``, ``closed_msgs``, and
   ``stagedBackfills`` in ONE atomic commit-lock acquisition (zero TOCTOU race with compaction).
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

from ...definitions.provider import model_supports_image
from ...errors import ServiceError
from ...records.attempt import attempt_change, request_change
from ...records.closure import closed_boundary_index
from ...records.conversation import (
    compaction_change,
    conversation_change,
    load_compaction_view,
    load_conversation_messages,
    load_session_overrides,
)
from ...util.ids import new_ref
from ...util.json_copy import clone
from ...util.time import now
from ..context.messages import assemble_system_prompt, build_model_messages, fold_tool_history_to_text
from ..model.attempt import run_model_attempt
from ..model.request import build_request_record, build_wire_payload
from ..model.selection import (
    lookup_catalog_model,
    resolve_context_budget,
    validate_model_for_profile,
)
from ..model.skill_catalog import load_active_skills, render_skill_catalog
from ..tool.evidence import has_delivered_inbox_artifacts
from ..tool.registry import assemble_conversation_tools
from ..tool.schema import argument_violation
from .commit import SidebandCommit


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
    directive_prompt: str | Callable[[dict[str, Any]], str | None],
    purpose: str = "sideband",
    model: str | None = None,
    effort: str | None = None,
    max_output_tokens: int | None = None,
    output_schema: dict[str, Any] | None = None,
    tools_mode: str = "inherit",
    on_complete: Callable[[dict[str, Any], SidebandCommit], Any] | None = None,
) -> dict[str, Any] | None:
    """Execute one sideband model call against ``conversation_id``'s latest closed snapshot.

    If ``directive_prompt`` is a callable, it is invoked synchronously inside the same atomic
    snapshot capture lock with ``snapshot_context``; returning ``None`` aborts cleanly before
    any model call (eliminating compaction TOCTOU races).
    """
    if isinstance(directive_prompt, str) and not directive_prompt.strip():
        raise ServiceError("invalid-sideband", 400, {"field": "directivePrompt"})
    if not isinstance(directive_prompt, str) and not callable(directive_prompt):
        raise ServiceError("invalid-sideband", 400, {"field": "directivePrompt"})
    if tools_mode not in ("inherit", "disabled"):
        raise ServiceError("invalid-sideband", 400, {"field": "toolsMode", "value": tools_mode})

    # 1. Capture consistent closed snapshot synchronously in ONE commit lock acquisition!
    def _capture() -> dict[str, Any] | None:
        conv = host.get_conversation(conversation_id)
        if conv is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})
        profile = host.get_profile(conv["profileKey"])
        active_binding = conv["activeBinding"]
        comp_cfg = (profile.context or {}).get("compaction") or {}
        comp_override_model = comp_cfg.get("model")

        chosen_model = model if model is not None else active_binding.get("model", profile.models["default"])
        is_compaction_override = (
            purpose == "compaction"
            and isinstance(comp_override_model, str)
            and chosen_model == comp_override_model
        )

        # P1-4: Respect explicit None in activeBinding["effort"]; P1-5: don't inherit incompatible effort onto compaction model!
        if effort is not None:
            chosen_effort = effort
        elif is_compaction_override:
            chosen_effort = None
        elif "effort" in active_binding:
            chosen_effort = active_binding["effort"]
        else:
            chosen_effort = profile.models.get("defaultEffort")

        if purpose == "compaction" and max_output_tokens is None:
            chosen_max_out = None
        else:
            chosen_max_out = max_output_tokens if max_output_tokens is not None else active_binding.get("maxOutputTokens")

        if is_compaction_override:
            # P1-5: Compaction's dedicated model comes from the provider catalog, independent of profile.models.allowed!
            provider, entry = lookup_catalog_model(host.providers, chosen_model)
            entry_max = int(entry.get("maxOutputTokens", 4096))
            resolved_max_out = min(
                int(chosen_max_out if chosen_max_out is not None else (profile.models.get("maxOutputTokens") or entry_max)),
                entry_max,
            )
            if chosen_effort is not None:
                supported_efforts = entry.get("reasoningEfforts") or ()
                if chosen_effort not in supported_efforts:
                    raise ServiceError("effort-not-allowed", 400, {"effort": chosen_effort, "model": chosen_model})
        else:
            provider, entry, resolved_max_out = validate_model_for_profile(
                profile,
                host.providers,
                chosen_model,
                effort=chosen_effort,
                max_output_tokens=chosen_max_out,
            )

        if purpose == "compaction" and max_output_tokens is None:
            resolved_max_out = min(4096, int(entry.get("maxOutputTokens", 4096)))

        budget = resolve_context_budget(profile, entry, resolved_max_out)
        comp_view = load_compaction_view(host.records, conversation_id)
        raw_msgs = load_conversation_messages(host.records, conversation_id)
        closed_end = closed_boundary_index(host.records, conversation_id, raw_msgs)
        closed_msgs = [m for m in raw_msgs if m["index"] < closed_end]
        staged = list(conv.get("stagedBackfills") or [])
        cur_branch = (host.records.get("current") or {}).get("branchId")

        if callable(directive_prompt):
            built = directive_prompt({
                "conv": clone(conv),
                "profile": profile,
                "closed_msgs": clone(closed_msgs),
                "comp_view": clone(comp_view) if comp_view is not None else None,
                "snapshot_seq": host.journal.seq,
            })
            if built is None:
                return None
            if not isinstance(built, str) or not built.strip():
                raise ServiceError("invalid-sideband", 400, {"field": "directivePrompt"})
            prompt_text = built
        else:
            prompt_text = directive_prompt

        loaded_skills = load_active_skills(
            profile,
            active_binding.get("loadedSkills") or [],
            skill_snapshot=host.skill_snapshot,
        )
        catalog_text = render_skill_catalog(profile)

        if tools_mode == "disabled":
            system_prompt = assemble_system_prompt(
                profile=profile,
                active_binding=active_binding,
                active_tool_defs=[],
                workspace_instructions=host.workspace_instructions,
                loaded_skills=loaded_skills,
                skill_catalog_text=catalog_text,
            )
            wire_messages = build_model_messages(
                system_prompt=system_prompt,
                raw_messages=closed_msgs,
                compaction_view=comp_view,
                staged_backfills=staged,
                supports_image=model_supports_image(entry),
                artifacts_dir=host.artifacts_dir,
                target_model_key=chosen_model,
            )
            wire_messages = fold_tool_history_to_text(wire_messages)
            wire_messages.append({"role": "user", "content": prompt_text})
            wire_tools: list[dict[str, Any]] | None = None
            wire_tool_choice: str | None = None
        else:
            assembled = assemble_conversation_tools(
                profile=profile,
                conv_record=conv,
                surface=host.surface,
                memory_overrides=host._memory_overrides,
                session_overrides=load_session_overrides(host.records),
                journal=host.journal,
                has_compaction_view=_has_compact_span(comp_view),
                has_inbox_artifacts=has_delivered_inbox_artifacts(host.records, conversation_id),
                has_active_background_tasks=host.background_tasks.has_active_for_conversation(conversation_id),
            )
            system_prompt = assemble_system_prompt(
                profile=profile,
                active_binding=active_binding,
                active_tool_defs=assembled["tools"],
                workspace_instructions=host.workspace_instructions,
                loaded_skills=loaded_skills,
                skill_catalog_text=catalog_text,
                has_delegation=assembled["flags"]["has_delegation"],
                can_spawn=assembled["flags"]["can_spawn"],
                can_comm=assembled["flags"]["can_comm"],
                has_submit_output=assembled["flags"]["has_submit_output"],
                has_ask_user=assembled["flags"]["has_ask_user"],
                has_task_board=assembled["flags"]["has_task_board"],
                has_search_tools=assembled["flags"]["has_search_tools"],
                scheduling_limit=assembled["flags"]["scheduling_limit"],
            )
            # Build exact Prefix KV Cache message list (ZERO Layer 7 notices), then append directivePrompt!
            wire_messages = build_model_messages(
                system_prompt=system_prompt,
                raw_messages=closed_msgs,
                compaction_view=comp_view,
                staged_backfills=staged,
                supports_image=model_supports_image(entry),
                artifacts_dir=host.artifacts_dir,
                target_model_key=chosen_model,
            )
            wire_messages.append({"role": "user", "content": prompt_text})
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

        payload = build_wire_payload(
            model_entry=entry,
            messages=wire_messages,
            tools=wire_tools,
            max_output_tokens=resolved_max_out,
            reasoning_effort=chosen_effort,
            tool_choice=wire_tool_choice,
            response_format=response_format,
        )
        eff_limits = host.effective_limits(profile) if hasattr(host, "effective_limits") else profile.limits
        return {
            "conv": clone(conv),
            "closed_msgs": clone(closed_msgs),
            "comp_view": clone(comp_view) if comp_view is not None else None,
            "branch_id": cur_branch,
            "active_branch_id": conv.get("activeBranchId"),
            "profile": profile,
            "provider": provider,
            "entry": entry,
            "model_key": chosen_model,
            "budget": budget,
            "payload": payload,
            "snapshot_seq": host.journal.seq,
            "closed_end": closed_end,
            "target_closed": conv["lifecycle"] == "closed",
            "stream_idle_timeout_ms": eff_limits.get("streamIdleTimeoutMs"),
        }

    snap = await host.run_with_commit_lock(_capture)
    if snap is None:
        return None

    # 2. Execute model call OUTSIDE commit_lock!
    req_ref = new_ref()
    cred_ref = snap["provider"]["auth"]["credentialRef"]
    secret = await host.resolve_credential_value(cred_ref)
    started_at = now()

    def _record_pending() -> None:
        req_rec = build_request_record(
            request_ref=req_ref,
            purpose=purpose,
            owner={"conversationId": conversation_id, "snapshotSeq": snap["snapshot_seq"]},
            model_key=snap["model_key"],
            provider_id=snap["provider"]["id"],
            payload=snap["payload"],
            budget=snap["budget"],
            created_at=started_at,
        )
        att_rec = {
            "requestRef": req_ref,
            "number": 1,
            "status": "pending",
            "conversationId": conversation_id,
            "purpose": purpose,
            "model": snap["model_key"],
            "createdAt": started_at,
        }
        host.commit_accounting_changes([request_change(req_rec), attempt_change(att_rec)])

    await host.run_with_commit_lock(_record_pending)

    try:
        outcome = await run_model_attempt(
            protocol=host.protocol,
            provider=snap["provider"],
            model_entry=snap["entry"],
            payload=snap["payload"],
            secret=secret,
            stream_idle_timeout_ms=snap["stream_idle_timeout_ms"],
        )
    except asyncio.CancelledError:
        # R2-P2-1: Persist cancelled terminal attempt via accounting append so no attempt stays permanently pending!
        def _record_cancel() -> None:
            host.commit_accounting_changes([
                attempt_change({
                    "requestRef": req_ref,
                    "number": 1,
                    "status": "cancelled",
                    "conversationId": conversation_id,
                    "purpose": purpose,
                    "model": snap["model_key"],
                    "error": {"code": "cancelled"},
                    "createdAt": started_at,
                    "finishedAt": now(),
                })
            ])

        try:
            await host.run_with_commit_lock(_record_cancel)
        except Exception:
            pass
        raise
    except Exception as exc:
        def _record_fail() -> None:
            host.commit_accounting_changes([
                attempt_change({
                    "requestRef": req_ref,
                    "number": 1,
                    "status": "failed",
                    "conversationId": conversation_id,
                    "purpose": purpose,
                    "model": snap["model_key"],
                    "error": {"code": getattr(exc, "code", "model-error")},
                    "createdAt": started_at,
                    "finishedAt": now(),
                })
            ])

        await host.run_with_commit_lock(_record_fail)
        raise

    finished_at = now()

    # P1-11 / R2-P1-1: Persist completed attempt + usage via accounting append (never mutates branch head!) BEFORE schema check!
    def _record_success() -> None:
        existing_req = host.records.get(f"request:{req_ref}")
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
                "number": 1,
                "status": "succeeded",
                "responseRef": req_ref,
                "conversationId": conversation_id,
                "purpose": purpose,
                "model": snap["model_key"],
                "text": outcome["text"],
                "blocks": outcome["blocks"],
                "stop": outcome["stop"],
                "usage": outcome["usage"],
                "createdAt": started_at,
                "finishedAt": finished_at,
            }),
        ])

    await host.run_with_commit_lock(_record_success)

    parsed_output: Any = None
    if output_schema is not None:
        try:
            parsed_output = _extract_json_candidate(outcome["text"])
        except (ValueError, TypeError):
            raise ServiceError("invalid-output", 400, {"reason": "sideband-json-parse-failed"}) from None
        violation = argument_violation(output_schema, parsed_output, "output", "$")
        if violation is not None:
            raise ServiceError("invalid-output", 400, violation)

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

    # 3. Invoke on_complete OUTSIDE commit_lock, seal immediately, then strict CAS-commit!
    commit = SidebandCommit(target_closed=snap["target_closed"])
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
    if commit.synthetic_exchanges or commit.compaction_view is not None or commit.meta_updates:
        def _flush_sideband_mutations() -> None:
            nonlocal committed_seq
            # P0-5: Strict branch & lifecycle CAS — NEVER contaminate a rewound branch or closed conversation!
            live_branch = (host.records.get("current") or {}).get("branchId")
            if live_branch != snap["branch_id"]:
                return
            live = host.get_conversation(conversation_id)
            if live is None or live["lifecycle"] == "closed":
                return
            if live.get("activeBranchId") != snap["active_branch_id"]:
                return
            changes: list[dict[str, Any]] = []
            updated_conv: dict[str, Any] | None = None
            if commit.synthetic_exchanges or commit.meta_updates:
                updated_conv = clone(live)
                if commit.synthetic_exchanges:
                    staged_list = list(updated_conv.get("stagedBackfills") or [])
                    staged_list.extend(commit.synthetic_exchanges)
                    updated_conv["stagedBackfills"] = staged_list
                if commit.meta_updates:
                    meta_obj = dict(updated_conv.get("meta") or {})
                    meta_obj.update(commit.meta_updates)
                    updated_conv["meta"] = meta_obj
                updated_conv["updatedAt"] = now()
                changes.append(conversation_change(updated_conv))
            if commit.compaction_view is not None:
                current_view = load_compaction_view(host.records, conversation_id)
                cur_gen = int(current_view.get("generation", 0)) if current_view else 0
                cur_snap = int(current_view.get("snapshotSeq", 0)) if current_view else 0
                new_gen = int(commit.compaction_view.get("generation", 1))
                new_snap = int(commit.compaction_view.get("snapshotSeq", 0))
                covered_idx = int(commit.compaction_view.get("coveredThroughMsgIndex", -1))
                if (
                    new_gen > cur_gen
                    and new_snap >= cur_snap
                    and 0 <= covered_idx < int(live.get("messageCount", 0))
                ):
                    changes.append(compaction_change(conversation_id, commit.compaction_view))
            if changes:
                committed_seq = host.commit_changes(changes)

        await host.run_with_commit_lock(_flush_sideband_mutations)
    if committed_seq is not None:
        result_obj["committedSeq"] = committed_seq

    # Strip internal-only snapshot keys from public sideband return shape
    result_obj.pop("closedMessages", None)
    result_obj.pop("existingCompactionView", None)
    return result_obj
