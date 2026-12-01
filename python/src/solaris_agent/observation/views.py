"""Read-only tool facts, tool value, activity, response, context, and session views."""

from pathlib import Path
from typing import Any

from ..definitions.provider import model_supports_image
from ..errors import ServiceError
from ..llm.chat_completions import estimate_input_tokens
from ..records.closure import closed_boundary_index
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    load_compaction_view,
    load_conversation_messages,
    load_conversation_turns,
    load_session_overrides,
)
from ..records.interaction import load_interactions
from ..records.task_board import load_task_board
from ..records.timeline import checked_timeline
from ..runtime.context.messages import assemble_system_prompt, build_model_messages
from ..runtime.context.request import append_layer7_notices, build_wire_payload, collect_layer7_notices
from ..runtime.context.selection import lookup_catalog_model, resolve_context_budget
from ..runtime.context.units import build_logical_units
from ..runtime.tools.evidence import (
    has_delivered_inbox_artifacts,
    has_own_persisted_artifacts,
    load_evidence_value,
)
from ..runtime.context.tool_assembly import assemble_conversation_tools
from ..surface.skills import load_active_skills
from ..util.json_copy import clone


def project_tool_facts(
    records: dict[str, Any],
    *,
    conversation_id: str | None = None,
    turn_id: str | None = None,
    limit: int | None = None,
    cursor: int = 0,
) -> list[dict[str, Any]]:
    """Return committed tool call fact summaries in journal order."""
    items: list[dict[str, Any]] = []
    for key, val in records.items():
        if not key.startswith("call:") or not isinstance(val, dict):
            continue
        if conversation_id is not None and val.get("conversationId") != conversation_id:
            continue
        if turn_id is not None and val.get("turnId") != turn_id:
            continue
        fact: dict[str, Any] = {
            "callRef": val.get("callRef"),
            "conversationId": val.get("conversationId"),
            "name": val.get("name"),
            "status": val.get("status"),
            "turnId": val.get("turnId"),
            "requestId": val.get("requestId"),
            "dispatchStarted": bool(val.get("dispatchStarted", False)),
        }
        if "interactionId" in val:
            fact["interactionId"] = val["interactionId"]
        if "error" in val:
            fact["error"] = val["error"]
        if "evidence" in val and isinstance(val["evidence"], dict):
            fact["evidenceBytes"] = val["evidence"].get("bytes")
            if "artifactRef" in val["evidence"]:
                fact["artifactRef"] = val["evidence"]["artifactRef"]
        if isinstance(val.get("continuation"), dict):
            fact["continuation"] = clone(val["continuation"])
            if "artifactRef" not in fact and isinstance(val["continuation"].get("p1"), str):
                fact["artifactRef"] = val["continuation"]["p1"]
        items.append(fact)
    sliced = items[cursor:]
    if limit is not None:
        sliced = sliced[:limit]
    return sliced


def project_tool_value(records: dict[str, Any], artifacts_dir: Path, call_ref: str) -> Any:
    raw = records.get(f"call:{call_ref}")
    if not isinstance(raw, dict):
        return None
    return load_evidence_value(raw.get("evidence"), artifacts_dir)


def project_session_view(
    *,
    records: dict[str, Any],
    implementation_info: dict[str, Any] | None,
    session_id: str,
) -> dict[str, Any]:
    meta = records.get(SESSION_META_KEY) or {}
    tl = checked_timeline(records)
    branch = tl.get("current")
    convs: list[dict[str, Any]] = []
    for key, val in records.items():
        if key.startswith(CONVERSATION_PREFIX) and isinstance(val, dict):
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
    pending_interactions = load_interactions(records, status="pending")
    return {
        "sessionId": session_id,
        "rootProfileId": meta.get("rootProfileId"),
        "foregroundConversationId": meta.get("foregroundConversationId", "main"),
        **({"metadata": clone(meta["metadata"])} if isinstance(meta.get("metadata"), dict) else {}),
        "maxSessionTokens": (meta.get("limitOverrides") or {}).get("maxSessionTokens")
        if isinstance(meta.get("limitOverrides"), dict)
        else None,
        "branch": branch,
        "conversations": convs,
        "pendingInteractionCount": len(pending_interactions),
        "implementation": implementation_info,
    }


def project_conversation_activity(
    records: dict[str, Any],
    conversation_id: str,
    *,
    live_phase: str | None = None,
) -> dict[str, Any]:
    conv = records.get(f"{CONVERSATION_PREFIX}{conversation_id}") or {}
    turns = load_conversation_turns(records, conversation_id)
    active_turn = next((t for t in reversed(turns) if t.get("status") == "running"), None)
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
        "activeTurnId": active_turn["turnId"] if active_turn else None,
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
) -> dict[str, Any]:
    """Build the initial ``snapshot`` event delivered immediately upon ``watch()`` subscription."""
    convs: list[dict[str, Any]] = []
    total_pending = 0
    for key, val in records.items():
        if not key.startswith(CONVERSATION_PREFIX) or not isinstance(val, dict):
            continue
        cid = val["conversationId"]
        if conversation_id is not None and cid != conversation_id:
            continue
        turns = load_conversation_turns(records, cid)
        active_turn = next((t for t in reversed(turns) if t.get("status") == "running"), None)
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
        convs.append({
            "conversationId": cid,
            "parentId": val.get("parentId"),
            "profileKey": val["profileKey"],
            "depth": val["depth"],
            "lifecycle": lc,
            **({"pauseReason": val["pauseReason"]} if "pauseReason" in val else {}),
            **({"pauseNote": val["pauseNote"]} if "pauseNote" in val else {}),
            "phase": phase,
            "activeTurnId": active_turn["turnId"] if active_turn else None,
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

    model_key = active_binding.get("model", profile.models["default"])
    effort = active_binding["effort"] if "effort" in active_binding else profile.models.get("defaultEffort")
    max_out_opt = active_binding.get("maxOutputTokens")
    _provider, model_entry = lookup_catalog_model(session.providers, model_key)
    entry_max = int(model_entry["maxOutputTokens"])
    resolved_max_out = min(
        int(max_out_opt if max_out_opt is not None else profile.models.get("maxOutputTokens", entry_max)),
        entry_max,
    )
    raw_budget = resolve_context_budget(profile, model_entry, resolved_max_out)

    raw_msgs = load_conversation_messages(session.records, conversation_id)
    comp_view = load_compaction_view(session.records, conversation_id)
    has_compacted_span = bool(
        isinstance(comp_view, dict)
        and any(e.get("kind") == "compact" for e in comp_view.get("entries") or ())
    )
    assembled = assemble_conversation_tools(
        profile=profile,
        conv_record=conv,
        surface=session.surface,
        skill_snapshot=session.skill_snapshot,
        memory_overrides=session._memory_overrides,
        session_overrides=load_session_overrides(session.records),
        journal=session.journal,
        has_compaction_view=has_compacted_span,
        has_inbox_artifacts=has_delivered_inbox_artifacts(session.records, conversation_id),
        has_own_persisted_artifacts=has_own_persisted_artifacts(session.records, conversation_id),
        has_active_background_tasks=session.background_tasks.has_active_for_conversation(conversation_id),
    )
    loaded_skills = load_active_skills(
        active_binding.get("loadedSkills") or [],
        skill_snapshot=session.skill_snapshot,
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
        can_comm=assembled["flags"]["can_comm"],
        has_submit_output=assembled["flags"]["has_submit_output"],
        has_ask_user=assembled["flags"]["has_ask_user"],
        has_task_board=assembled["flags"]["has_task_board"],
        has_search_tools=assembled["flags"]["has_search_tools"],
        scheduling_limit=assembled["flags"]["scheduling_limit"],
    )
    wire_msgs = build_model_messages(
        system_prompt=sys_prompt,
        raw_messages=raw_msgs,
        compaction_view=comp_view,
        staged_backfills=list(conv.get("stagedBackfills") or []),
        supports_image=model_supports_image(model_entry),
        artifacts_dir=session.artifacts_dir,
        hydrate_artifacts=False,
        target_model_key=model_key,
    )
    layer7_notices = collect_layer7_notices(
        records=session.records,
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
    )
    est_tokens = estimate_input_tokens(payload)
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

    closed_end = closed_boundary_index(session.records, conversation_id, raw_msgs)
    closed_msgs = [m for m in raw_msgs if m["index"] < closed_end]
    units, _, _ = build_logical_units(closed_msgs, comp_view)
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

    context_view: dict[str, Any] = {
        "conversationId": conversation_id,
        "commitSeq": session.journal.seq,
        "messageCount": len(raw_msgs),
        "compaction": clone(comp_view) if comp_view is not None else None,
        "closedUnits": closed_units_view,
        "budget": clone(budget_snapshot),
        **clone(budget_snapshot),
    }
    return clone(budget_snapshot), context_view


def project_conversation_context(records: dict[str, Any], conversation_id: str) -> dict[str, Any]:
    msgs = load_conversation_messages(records, conversation_id)
    comp = load_compaction_view(records, conversation_id)
    return {
        "conversationId": conversation_id,
        "messageCount": len(msgs),
        "compaction": comp,
    }


def project_last_response(records: dict[str, Any], conversation_id: str) -> dict[str, Any] | None:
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
