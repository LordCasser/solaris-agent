"""Read-only tool facts, tool value, activity, response, context, and session views."""

import math
from pathlib import Path
from typing import Any

from ..definitions.profile import resolve_recall_options
from ..definitions.provider import model_binding_hash, model_supports_image, resolve_effective_provider
from ..errors import ServiceError
from ..llm.estimate import estimate_input_tokens
from ..records.closure import closed_boundary_index
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    SESSION_SCHEMA_VERSION,
    conversation_key,
    load_active_window_messages,
    load_compaction_view,
    load_conversation_messages,
    load_conversation_turns,
    load_session_overrides,
    resolve_root_conversation_id,
    turn_key,
)
from ..records.interaction import load_interactions
from ..records.summary import extract_root_profile_id
from ..records.task_board import load_task_board
from ..records.timeline import checked_timeline
from ..runtime.context.messages import assemble_system_prompt, build_model_messages
from ..runtime.context.request import append_layer7_notices, build_wire_payload, collect_layer7_notices
from ..runtime.context.selection import (
    lookup_catalog_model,
    resolve_context_budget,
    resolve_effective_binding,
    resolve_effective_effort,
    resolve_input_token_calibration_ratio,
)
from ..runtime.context.units import build_logical_units
from ..runtime.tools.evidence import (
    has_own_persisted_artifacts,
    has_transferred_artifacts,
    load_evidence_value,
)
from ..runtime.context.tool_assembly import assemble_conversation_tools
from ..surface.binding_fallback import (
    DEFAULT_BINDING_FALLBACK,
    raise_for_binding_fallback_failure,
    resolve_binding_with_fallback,
)
from ..surface.skills import load_active_skills
from ..util.json_copy import clone
from .indexed_reads import format_tool_fact


def project_tool_facts(
    records: dict[str, Any],
    *,
    conversation_id: str | None = None,
    turn_id: str | None = None,
    limit: int | None = None,
    cursor: int = 0,
    branch_id: str | None = None,
    include_arguments: bool = False,
    artifacts_dir: Path | None = None,
) -> list[dict[str, Any]]:
    """Return committed tool call fact summaries in journal order (branch-aware, lazy pread of target slice)."""
    if branch_id is not None and (not isinstance(branch_id, str) or not branch_id):
        raise ServiceError("invalid-arguments", 400, {"field": "branchId"})
    if type(include_arguments) is not bool:
        raise ServiceError("invalid-arguments", 400, {"field": "includeArguments"})
    journal = getattr(records, "_journal", None)
    if journal is not None and hasattr(journal, "resolve_branch_seqs"):
        _resolved_branch, branch_seqs, _tl = journal.resolve_branch_seqs(branch_id)
        sec = journal.secondary_meta
        matching_keys: list[tuple[str, int]] = []
        if branch_seqs is None:
            for key in sec.key_order:
                if not key.startswith("call:"):
                    continue
                cref = key[len("call:"):]
                entry = sec.active_calls.get(cref)
                if entry is None:
                    continue
                seq, c_meta = entry
                if conversation_id is not None and c_meta.get("conversationId") != conversation_id:
                    continue
                if turn_id is not None and c_meta.get("turnId") != turn_id:
                    continue
                matching_keys.append((cref, seq))
        else:
            for key in sec.key_order:
                if not key.startswith("call:"):
                    continue
                cref = key[len("call:"):]
                seq = sec.latest_seq_in(key, branch_seqs)
                if seq is None or not sec.is_non_null_at(key, seq):
                    continue
                c_meta = sec.calls_meta_at.get((cref, seq))
                if c_meta is not None:
                    if conversation_id is not None and c_meta.get("conversationId") != conversation_id:
                        continue
                    if turn_id is not None and c_meta.get("turnId") != turn_id:
                        continue
                matching_keys.append((cref, seq))
        sliced_keys = matching_keys[cursor:]
        if limit is not None:
            sliced_keys = sliced_keys[:limit]
        items: list[dict[str, Any]] = []
        for cref, seq in sliced_keys:
            val = journal.read_record_at_seq(f"call:{cref}", seq)
            if isinstance(val, dict):
                items.append(
                    format_tool_fact(
                        val,
                        fallback_call_ref=cref,
                        include_arguments=include_arguments,
                        artifacts_dir=artifacts_dir,
                    )
                )
        return items

    items = []
    for key in records:
        if not key.startswith("call:"):
            continue
        val = records.get(key)
        if not isinstance(val, dict):
            continue
        if conversation_id is not None and val.get("conversationId") != conversation_id:
            continue
        if turn_id is not None and val.get("turnId") != turn_id:
            continue
        items.append(
            format_tool_fact(
                val,
                fallback_call_ref=key[len("call:"):],
                include_arguments=include_arguments,
                artifacts_dir=artifacts_dir,
            )
        )
    sliced = items[cursor:]
    if limit is not None:
        sliced = sliced[:limit]
    return sliced


def project_tool_value(
    records: dict[str, Any],
    artifacts_dir: Path,
    call_ref: str,
    *,
    branch_id: str | None = None,
) -> Any:
    journal = getattr(records, "_journal", None)
    if branch_id is not None:
        if not isinstance(branch_id, str) or not branch_id:
            raise ServiceError("invalid-arguments", 400, {"field": "branchId"})
        if journal is not None and hasattr(journal, "resolve_branch_seqs"):
            _rb, branch_seqs, _tl = journal.resolve_branch_seqs(branch_id)
            raw = journal.read_record_in_branch(f"call:{call_ref}", branch_seqs)
        else:
            raw = records.get(f"call:{call_ref}")
    else:
        raw = records.get(f"call:{call_ref}")
    if not isinstance(raw, dict):
        return None
    return load_evidence_value(raw.get("evidence"), artifacts_dir)


def _project_conversation_summaries(records: dict[str, Any]) -> list[dict[str, Any]]:
    convs: list[dict[str, Any]] = []
    journal = getattr(records, "_journal", None)
    conv_keys = (
        sorted(journal.secondary_meta.active_conversation_keys)
        if journal is not None and hasattr(journal, "secondary_meta")
        else [k for k in records if k.startswith(CONVERSATION_PREFIX)]
    )
    for key in conv_keys:
        val = records.get(key)
        if not isinstance(val, dict):
            continue
        board = load_task_board(records, val["conversationId"])
        convs.append({
            "conversationId": val["conversationId"],
            "parentId": val.get("parentId"),
            "depth": val["depth"],
            "remainingDepth": val["remainingDepth"],
            "profileKey": val["profileKey"],
            "retention": val["retention"],
            "lifecycle": val["lifecycle"],
            **({"pauseReason": val["pauseReason"]} if "pauseReason" in val else {}),
            **({"pauseNote": val["pauseNote"]} if "pauseNote" in val else {}),
            **({"metadata": clone(val["metadata"])} if "metadata" in val else {}),
            "activeHeadline": board["activeHeadline"] if board is not None else None,
            **({"taskBoard": clone(board["summary"])} if board is not None else {}),
            "messageCount": val["messageCount"],
        })
    return convs


def project_session_view(
    *,
    records: dict[str, Any],
    implementation_info: dict[str, Any] | None,
    session_id: str,
) -> dict[str, Any]:
    meta = records.get(SESSION_META_KEY) or {}
    tl = checked_timeline(records)
    branch = tl.get("current")
    convs = _project_conversation_summaries(records)
    pending_interactions = load_interactions(records, status="pending")
    journal = getattr(records, "_journal", None)
    updated_at = (
        journal.compute_active_summary()["updatedAt"]
        if journal is not None and hasattr(journal, "compute_active_summary")
        else meta.get("updatedAt")
    )
    root_cid = resolve_root_conversation_id(records)
    return {
        "sessionId": session_id,
        "rootProfileId": meta.get("rootProfileId"),
        "foregroundConversationId": meta.get("foregroundConversationId") or root_cid,
        **({"metadata": clone(meta["metadata"])} if isinstance(meta.get("metadata"), dict) else {}),
        "updatedAt": updated_at,
        "maxSessionTokens": (meta.get("limitOverrides") or {}).get("maxSessionTokens")
        if isinstance(meta.get("limitOverrides"), dict)
        else None,
        "branch": branch,
        "conversations": convs,
        "pendingInteractionCount": len(pending_interactions),
        "implementation": implementation_info,
    }


def project_inspector_session_view(
    *,
    journal: Any,
    session_id: str,
) -> dict[str, Any]:
    """Build the dedicated 11-field read-only ``InspectorSessionView`` (omits ``implementation``)."""
    records = journal.records
    meta = records.get(SESSION_META_KEY) or {}
    tl = checked_timeline(records)
    branch = tl.get("current")
    summary = journal.compute_active_summary()
    convs = _project_conversation_summaries(records)
    pending_interactions = load_interactions(records, status="pending")
    root_cid = resolve_root_conversation_id(records)
    root_conv = records.get(conversation_key(root_cid))
    root_profile_id = extract_root_profile_id(
        meta if isinstance(meta, dict) else None,
        root_conv if isinstance(root_conv, dict) else None,
    )
    return {
        "sessionId": session_id,
        "schemaVersion": SESSION_SCHEMA_VERSION,
        "rootProfileId": root_profile_id,
        "foregroundConversationId": summary["foregroundConversationId"],
        "createdAt": summary["createdAt"],
        "updatedAt": summary["updatedAt"],
        "commitSeq": journal.seq,
        "branch": clone(branch) if isinstance(branch, dict) else None,
        "metadata": clone(meta["metadata"]) if isinstance(meta.get("metadata"), dict) else None,
        "conversations": convs,
        "pendingInteractionCount": len(pending_interactions),
    }


def project_conversation_activity(
    records: dict[str, Any],
    conversation_id: str,
    *,
    live_phase: str | None = None,
) -> dict[str, Any]:
    conv = records.get(f"{CONVERSATION_PREFIX}{conversation_id}") or {}
    journal = getattr(records, "_journal", None)
    if journal is not None and hasattr(journal, "active_running_turn_id"):
        active_turn_id = journal.active_running_turn_id(conversation_id)
    else:
        turns = load_conversation_turns(records, conversation_id)
        active_turn = next((t for t in reversed(turns) if t.get("status") == "running"), None)
        active_turn_id = active_turn["turnId"] if active_turn else None
    pending = load_interactions(records, conversation_id=conversation_id, status="pending")
    board = load_task_board(records, conversation_id)
    lc = conv.get("lifecycle", "idle")
    default_phase = (
        "Closed" if lc == "closed"
        else "Paused" if lc == "paused"
        else "Sampling" if lc == "active"
        else "Idle"
    )
    return {
        "conversationId": conversation_id,
        "lifecycle": lc,
        **({"pauseReason": conv["pauseReason"]} if "pauseReason" in conv else {}),
        **({"pauseNote": conv["pauseNote"]} if "pauseNote" in conv else {}),
        "phase": live_phase or default_phase,
        "activeTurnId": active_turn_id,
        "pendingInteractions": [p["interactionId"] for p in pending],
        "activeHeadline": board["activeHeadline"] if board is not None else None,
        **({"taskBoard": clone(board["summary"])} if board is not None else {}),
    }


def project_watch_snapshot(
    *,
    records: dict[str, Any],
    session_id: str,
    commit_seq: int,
    drivers: dict[str, Any],
    conversation_id: str | None = None,
    profiles: dict[str, Any] | None = None,
    providers: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build the initial ``snapshot`` event delivered immediately upon ``watch()`` subscription."""
    convs: list[dict[str, Any]] = []
    total_pending = 0
    journal = getattr(records, "_journal", None)
    conv_keys = (
        [f"{CONVERSATION_PREFIX}{conversation_id}"]
        if conversation_id is not None
        else (
            sorted(journal.secondary_meta.active_conversation_keys)
            if journal is not None and hasattr(journal, "secondary_meta")
            else [k for k in records if k.startswith(CONVERSATION_PREFIX)]
        )
    )
    for key in conv_keys:
        val = records.get(key)
        if not isinstance(val, dict):
            continue
        cid = val["conversationId"]
        if conversation_id is not None and cid != conversation_id:
            continue
        if journal is not None and hasattr(journal, "active_running_turn_id"):
            active_turn_id = journal.active_running_turn_id(cid)
        else:
            turns = load_conversation_turns(records, cid)
            active_turn = next((t for t in reversed(turns) if t.get("status") == "running"), None)
            active_turn_id = active_turn["turnId"] if active_turn else None
        pending = load_interactions(records, conversation_id=cid, status="pending")
        total_pending += len(pending)
        board = load_task_board(records, cid)
        drv = drivers.get(cid)
        lc = val.get("lifecycle", "idle")
        default_phase = (
            "Closed" if lc == "closed"
            else "Paused" if lc == "paused"
            else "Sampling" if lc == "active"
            else "Idle"
        )
        phase = drv.phase if (drv is not None and drv.is_running) else default_phase
        prof = profiles.get(val["profileKey"]) if isinstance(profiles, dict) else None
        eff_model, eff_effort, _ = resolve_effective_binding(
            prof, val.get("activeBinding"), providers
        )
        convs.append({
            "conversationId": cid,
            "parentId": val.get("parentId"),
            "profileKey": val["profileKey"],
            "depth": val["depth"],
            "lifecycle": lc,
            "model": eff_model,
            **({"effort": eff_effort} if eff_effort is not None else {}),
            **({"pauseReason": val["pauseReason"]} if "pauseReason" in val else {}),
            **({"pauseNote": val["pauseNote"]} if "pauseNote" in val else {}),
            "phase": phase,
            "activeTurnId": active_turn_id,
            "pendingInteractions": len(pending),
            "activeHeadline": board["activeHeadline"] if board is not None else None,
            **({"taskBoard": clone(board["summary"])} if board is not None else {}),
        })

    if conversation_id is not None and not convs:
        raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})

    return {
        "type": "snapshot",
        "sessionId": session_id,
        "commitSeq": commit_seq,
        "conversations": convs,
        "pendingInteractionCount": total_pending,
    }


def project_live_conversation_budget_and_context(
    *,
    session: Any,
    conversation_id: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Compute zero-side-effect real-time window budget snapshot and full context view."""
    conv = session.get_conversation(conversation_id)
    if conv is None:
        raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})
    profile = session.get_profile(conv["profileKey"])
    active_binding = conv["activeBinding"]

    res_b = resolve_binding_with_fallback(
        surface=session._surface,
        policy=getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK),
        phase="execution",
        session_id=session.session_id,
        conversation_id=conversation_id,
        profile_id=conv["profileKey"],
        current_binding=active_binding,
    )
    if not res_b["ok"]:
        raise_for_binding_fallback_failure(
            res_b,
            phase="execution",
            session_id=session.session_id,
            conversation_id=conversation_id,
            profile_id=conv["profileKey"],
        )
    model_key = res_b["model"]
    effort = res_b["effort"]
    _provider = res_b["provider"]
    model_entry = res_b["entry"]
    resolved_max_out = res_b["resolvedMaxOutputTokens"]
    raw_budget = resolve_context_budget(profile, model_entry, resolved_max_out)

    comp_view = load_compaction_view(session._journal.records, conversation_id)
    _, spine_max_bytes = resolve_recall_options(getattr(profile, "context", None))
    has_compacted_span = bool(
        isinstance(comp_view, dict)
        and any(e.get("kind") == "compact" for e in comp_view.get("entries") or ())
    )
    raw_msgs = load_active_window_messages(
        session._journal.records,
        conversation_id,
        comp_view,
        include_compacted=has_compacted_span and spine_max_bytes > 0,
    )
    assembled = assemble_conversation_tools(
        profile=profile,
        conv_record=conv,
        surface=session._surface,
        memory_overrides=session._memory_overrides,
        session_overrides=load_session_overrides(session._journal.records),
        journal=session._journal,
        has_compaction_view=has_compacted_span,
        has_inbox_artifacts=has_transferred_artifacts(session._journal.records, conversation_id),
        has_own_persisted_artifacts=has_own_persisted_artifacts(session._journal.records, conversation_id),
        has_active_background_tasks=session.background_tasks.has_active_for_conversation(conversation_id),
    )
    loaded_skills = load_active_skills(
        active_binding.get("loadedSkills") or [],
        profile=profile,
        surface=session._surface,
    )
    catalog_text = assembled["skill_disclosure"]["catalog_text"]
    sys_prompt = assemble_system_prompt(
        profile=profile,
        active_binding=active_binding,
        active_tool_defs=assembled["tools"],
        workspace_instructions=session.workspace_instructions,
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
    active_binding_hash = model_binding_hash(model_key, _provider, model_entry)
    wire_msgs = build_model_messages(
        system_prompt=sys_prompt,
        raw_messages=raw_msgs,
        compaction_view=comp_view,
        staged_events=list(conv.get("stagedEvents") or []),
        supports_image=model_supports_image(model_entry),
        artifacts_dir=session.artifacts_dir,
        hydrate_artifacts=False,
        target_model_key=model_key,
        target_model_binding_hash=active_binding_hash,
        spine_max_bytes=spine_max_bytes,
    )
    layer7_notices = collect_layer7_notices(
        records=session._journal.records,
        conversation_id=conversation_id,
        profile=profile,
        raw_messages=raw_msgs,
        active_compaction_view=comp_view,
        announced_tool_pool=assembled["announced_tool_pool"],
        has_search_tools=assembled["flags"]["has_search_tools"],
    )
    append_layer7_notices(wire_msgs, layer7_notices)
    wire_tools = assembled["wire_tools"]
    payload = build_wire_payload(
        model_entry=model_entry,
        messages=wire_msgs,
        tools=wire_tools if wire_tools else None,
        max_output_tokens=resolved_max_out,
        reasoning_effort=effort,
        active_model_key=model_key,
        active_model_binding_hash=active_binding_hash,
    )
    eff_provider = resolve_effective_provider(_provider, model_entry)
    raw_est = estimate_input_tokens(payload, eff_provider.get("type"))
    cal_ratio = resolve_input_token_calibration_ratio(
        session._journal,
        conversation_id,
        model_key,
        active_binding_hash,
        comp_view,
    )
    est_tokens = math.ceil(raw_est * cal_ratio) if cal_ratio > 1.0 else raw_est
    avail = raw_budget["availableInputTokens"]
    rem = avail - est_tokens
    ratio = (est_tokens / avail) if avail > 0 else 1.0

    budget_snapshot: dict[str, Any] = {
        "contextTokens": raw_budget["contextTokens"],
        "headroomTokens": raw_budget["headroomTokens"],
        "reservedOutputTokens": resolved_max_out,
        "availableInputBudget": avail,
        "estimatedInputTokens": est_tokens,
        "remainingInputTokens": rem,
        "ratio": ratio,
        "softTriggerTokens": raw_budget["softTriggerTokens"],
        "blockingTriggerTokens": raw_budget["blockingTriggerTokens"],
    }

    closed_end = closed_boundary_index(
        session._journal.records, conversation_id, raw_msgs, compaction_view=comp_view
    )
    closed_msgs = [m for m in raw_msgs if m["index"] < closed_end]
    units, _, _ = build_logical_units(closed_msgs, comp_view, spine_max_bytes=spine_max_bytes)
    closed_units_view = [
        {
            "unitId": u["unitId"],
            "kind": u["kind"],
            "startMsgIndex": u["startMsgIndex"],
            "endMsgIndex": u["endMsgIndex"],
            **({"summaryId": u["summaryId"], "summary": u["summary"]} if u["kind"] == "compact" else {}),
        }
        for u in units
    ]

    total_msg_count = int(conv.get("messageCount", len(raw_msgs)))
    context_view: dict[str, Any] = {
        "conversationId": conversation_id,
        "commitSeq": session._journal.seq,
        "messageCount": total_msg_count,
        "compaction": clone(comp_view) if comp_view is not None else None,
        "closedUnits": closed_units_view,
        "budget": clone(budget_snapshot),
        **clone(budget_snapshot),
    }
    return clone(budget_snapshot), context_view


def project_conversation_context(records: dict[str, Any], conversation_id: str) -> dict[str, Any]:
    journal = getattr(records, "_journal", None)
    if journal is not None and hasattr(journal, "get_conversation_message_slots"):
        msg_count = len(journal.get_conversation_message_slots(conversation_id, None))
    else:
        msg_count = len(load_conversation_messages(records, conversation_id))
    comp = load_compaction_view(records, conversation_id)
    return {
        "conversationId": conversation_id,
        "messageCount": msg_count,
        "compaction": comp,
    }


def project_last_response(records: dict[str, Any], conversation_id: str) -> dict[str, Any] | None:
    journal = getattr(records, "_journal", None)
    if journal is not None and hasattr(journal, "latest_turn_id"):
        tid = journal.latest_turn_id(conversation_id, status="completed")
        if tid is None:
            return None
        t = records.get(turn_key(conversation_id, tid))
        if isinstance(t, dict) and t.get("status") == "completed":
            return {
                "turnId": t["turnId"],
                "requestId": t.get("requestId"),
                "output": t.get("output"),
                "responseRef": t.get("responseRef"),
                "finishedAt": t.get("finishedAt"),
            }
        return None
    turns = load_conversation_turns(records, conversation_id)
    for t in reversed(turns):
        if t.get("status") == "completed":
            return {
                "turnId": t["turnId"],
                "requestId": t.get("requestId"),
                "output": t.get("output"),
                "responseRef": t.get("responseRef"),
                "finishedAt": t.get("finishedAt"),
            }
    return None
