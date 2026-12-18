"""System prompt assembly (Layer 1–4b) and KV-cache-preserving message projection."""

import json
from pathlib import Path
from typing import Any

from ...definitions.profile import DEFAULT_RECALL_SPINE_MAX_BYTES
from ...llm.projection import is_same_origin_model, merge_event_text
from ...records.media import format_omitted_image_placeholder
from ..tools.image_artifact import project_parts_for_model
from ..prompts import (
    ask_user_prompt,
    baseline_prompt,
    delegation_prompt,
    guard_prompt,
    scheduling_base_prompt,
    submit_output_prompt,
    task_board_prompt,
)
from .units import project_effective_messages


_MANAGE_AND_COMMUNICATE_PROMPT = (
    "<conversation_collaboration>\n"
    "Coordinate with other conversations and manage existing descendants using the mounted `conversation_*` tools:\n"
    "- `conversation_observe`: inspect target conversation status (`wait: false`, including `lastTurnId`, `acceptsSend`, and `closedAt`) or suspend zero-slot waiting for settlement/messages (`wait: true`).\n"
    "- `conversation_ask`: ask a read-only question against another conversation's closed context without interrupting its active turn (remains available even on closed conversations).\n"
    "- `conversation_delegate`: formally assign a dedicated delegated turn to an open conversation (returns a `delegationRef`, queues if busy without colliding with `inbox`, and automatically reports completion back to your turn via `delegation_settled`). Rejects `closed` (`target-closed`) and `paused` (`target-paused`) targets.\n"
    "- `conversation_send`: deliver an informational message to another conversation's inbox without creating a delegation contract (wakes idle persistent targets unless `autoWake: false`; closed targets reject with `target-closed` — use `conversation_ask` for read-only questions).\n"
    "- `conversation_cancel`: cancel a strict descendant conversation subtree (persistent descendants return to `idle` rather than closing).\n"
    "- `conversation_terminate`: permanently terminate a strict descendant conversation subtree, releasing its open child slot while keeping its history readable via `conversation_ask`.\n"
    "Runtime event messages (`conversation_consulted`, `conversation_inbox_delivery`, `delegation_assigned`, `delegation_settled`) in history record cross-conversation consultations, inbound inbox messages, and formal delegation lifecycle events.\n"
    "</conversation_collaboration>"
)

_COMMUNICATION_ONLY_PROMPT = (
    "<conversation_collaboration>\n"
    "You have cross-conversation communication capabilities:\n"
    "- `conversation_observe`: inspect target conversation status (`wait: false`, including `lastTurnId`, `acceptsSend`, and `closedAt`) or suspend zero-slot waiting (`wait: true`).\n"
    "- `conversation_ask`: ask a read-only question against another conversation's closed context (remains available even on closed conversations).\n"
    "- `conversation_delegate`: formally assign a dedicated delegated turn to an open conversation (tracked via `delegationRef` and auto-reported back upon settlement; rejects `closed` and `paused` targets).\n"
    "- `conversation_send`: deliver informational durable inbox messages to open conversations without delegation tracking (closed targets reject with `target-closed` — use `conversation_ask` for read-only questions).\n"
    "</conversation_collaboration>"
)

_CONFIGURE_GUIDANCE_LINE = (
    "- `conversation_configure`: update a strict descendant conversation's `model` or `effort` "
    "(applies immediately on `idle`/`paused` without waking; queues safely for the next boundary on `active`).\n"
)

_RECALL_CONTEXT_PROMPT = (
    "<recall_context>\n"
    "Compacted history anchors include a `<unit_spine>` index of replaced units (`u_<N>`). To inspect exact archived details without guessing:\n"
    "1. Search compacted units by keywords/identifiers: `recall_context({ query, cursor?, limit? })` (returns matching `unitId`s, `±1` neighbors, and `hitOffset` byte coordinates).\n"
    "2. Read closed units in order: `recall_context({ startUnitId, endUnitId?, detail?, limit? })` (`detail: \"compact\"` folds large tool payloads with `resumeOffset`; follow `nextStartUnitId` when `hasMore` is true).\n"
    "3. Read any folded message or tool-call arguments losslessly by UTF-8 byte slice: `recall_context({ messageIndex, callId?, offset?, limit? })`.\n"
    "</recall_context>"
)


def _with_configure_guidance(block: str, can_configure: bool) -> str:
    if not can_configure:
        return block
    closing = "</conversation_collaboration>"
    if block.endswith(closing):
        return f"{block[:-len(closing)]}{_CONFIGURE_GUIDANCE_LINE}{closing}"
    return f"{block}\n{_CONFIGURE_GUIDANCE_LINE.rstrip()}"


def assemble_system_prompt(
    *,
    profile: Any,
    active_binding: dict[str, Any],
    active_tool_defs: list[Any],
    workspace_instructions: str | None = None,
    loaded_skills: list[dict[str, str]] | None = None,
    skill_catalog_text: str | None = None,
    has_delegation: bool = False,
    can_spawn: bool | None = None,
    can_configure: bool = False,
    can_manage_children: bool | None = None,
    can_comm: bool | None = None,
    has_submit_output: bool = False,
    has_ask_user: bool = False,
    has_task_board: bool = False,
    has_recall_context: bool = False,
    deferred_catalog_text: str | None = None,
    scheduling_limit: int | None = None,
) -> str:
    """Assemble deterministic system prompt with strict Layer 4a/4b capability gating."""
    parts: list[str] = []

    # Layer 1: Foundation conduct
    parts.append(guard_prompt() if active_tool_defs else baseline_prompt())

    # Layer 2: Live Profile instructions (instructionPreset -> custom instructions -> profile.instructions) + workspaceInstructions
    preset_key = active_binding.get("instructionPreset")
    if isinstance(preset_key, str) and preset_key:
        presets = profile.instruction_presets or {}
        inst = presets.get(preset_key, profile.instructions)
    elif isinstance(active_binding.get("instructions"), str):
        inst = active_binding["instructions"]
    else:
        inst = profile.instructions
    if isinstance(inst, str) and inst.strip():
        parts.append(inst.strip())
    if isinstance(workspace_instructions, str) and workspace_instructions.strip():
        parts.append(workspace_instructions.strip())

    # Layer 3: Knowledge (staticText + loaded skills + discoverable catalog)
    knowledge = profile.knowledge
    if isinstance(knowledge, dict):
        static_text = knowledge.get("staticText")
        if isinstance(static_text, str) and static_text.strip():
            parts.append(static_text.strip())
    if loaded_skills:
        skill_blocks = []
        for sk in loaded_skills:
            skill_blocks.append(f'<skill id="{sk["id"]}">\n{sk["content"].strip()}\n</skill>')
        parts.append("\n".join(skill_blocks))
    if skill_catalog_text:
        parts.append(skill_catalog_text.strip())

    # Layer 4a: Built-in runtime guidance — strictly mounted ONLY when enabled!
    if has_submit_output:
        parts.append(submit_output_prompt())
    eff_spawn = can_spawn if can_spawn is not None else has_delegation
    eff_manage = can_manage_children if can_manage_children is not None else eff_spawn
    eff_comm = can_comm if can_comm is not None else (has_delegation or eff_manage)
    if eff_spawn:
        parts.append(_with_configure_guidance(delegation_prompt(), can_configure))
    elif eff_manage:
        parts.append(_with_configure_guidance(_MANAGE_AND_COMMUNICATE_PROMPT, can_configure))
    elif eff_comm:
        parts.append(_COMMUNICATION_ONLY_PROMPT)
    if has_ask_user:
        parts.append(ask_user_prompt())
    if has_task_board:
        parts.append(task_board_prompt())
    if has_recall_context:
        parts.append(_RECALL_CONTEXT_PROMPT)
    if deferred_catalog_text:
        parts.append(deferred_catalog_text)
    # P0-5: Inject schedulingGuidance ONCE and ONLY when toolScheduling is active AND tools exist!
    if scheduling_limit is not None and active_tool_defs:
        parts.append(f"<tool_scheduling>\n{scheduling_base_prompt(scheduling_limit)}\n</tool_scheduling>")

    # Layer 4b: Domain tool usagePrompt — ONLY for currently active admitted tools!
    usage_lines: list[str] = []
    for tdef in active_tool_defs:
        up = getattr(tdef, "usage_prompt", None)
        if isinstance(up, str) and up.strip():
            usage_lines.append(f'<tool_usage name="{tdef.name}">\n{up.strip()}\n</tool_usage>')
    if usage_lines:
        parts.append("\n".join(usage_lines))

    return "\n\n".join(parts)


def provider_tool_receipt_messages(
    messages: list[dict[str, Any]],
    *,
    supports_image: bool = True,
    artifacts_dir: Path | None = None,
    hydrate_artifacts: bool = True,
    target_model_key: str | None = None,
    target_model_binding_hash: str | None = None,
) -> list[dict[str, Any]]:
    """Project internal logical messages into clean protocol-neutral wire messages.

    Shared identically by both main ``TurnDriver`` and ``conversation.sideband``
    to guarantee 100% Prefix KV Cache parity. Opaque reasoning signatures/encrypted
    payloads are preserved ONLY when the message's origin ``model`` strictly matches
    ``target_model_key`` (``<providerId>/<modelId>``).
    """
    wire: list[dict[str, Any]] = []
    for m in messages:
        role = m["role"]
        if role == "tool":
            content = m["content"]
            projected_parts: list[dict[str, Any]] | None = None
            if m.get("parts"):
                proj_text, proj_parts = project_parts_for_model(
                    m["parts"],
                    supports_image=supports_image,
                    artifacts_dir=artifacts_dir,
                    hydrate_artifacts=hydrate_artifacts,
                )
                if not supports_image:
                    content = proj_text
                else:
                    projected_parts = proj_parts
            t_entry: dict[str, Any] = {
                "role": "tool",
                "callId": m["callId"],
                "content": content,
            }
            if projected_parts is not None:
                t_entry["parts"] = projected_parts
            if m.get("isError") is True:
                t_entry["isError"] = True
            wire.append(t_entry)
        elif role == "assistant":
            origin_model = m.get("model")
            origin_hash = m.get("modelBindingHash")
            if target_model_key is not None:
                same_origin = is_same_origin_model(m, target_model_key, target_model_binding_hash)
            else:
                same_origin = isinstance(origin_model, str) and origin_model != ""
            projected_blocks: list[dict[str, Any]] = []
            for b in m.get("blocks") or ():
                if same_origin:
                    projected_blocks.append(dict(b))
                elif b.get("type") == "reasoning":
                    # Strip cross-model / cross-gateway origin-bound fields
                    # (reasoningFormat, reasoningSummary, reasoningId, encryptedContent, signature, redactedData)
                    text = b.get("text", "")
                    if isinstance(text, str) and text:
                        projected_blocks.append({"type": "reasoning", "text": text})
                else:
                    projected_blocks.append(dict(b))
            entry: dict[str, Any] = {
                "role": "assistant",
                "content": m.get("content", ""),
                "blocks": projected_blocks,
            }
            if isinstance(origin_model, str) and origin_model:
                entry["model"] = origin_model
            if isinstance(origin_hash, str) and origin_hash:
                entry["modelBindingHash"] = origin_hash
            if m.get("toolCalls"):
                entry["toolCalls"] = [
                    {
                        "id": tc["id"],
                        "name": tc["name"],
                        "arguments": tc["arguments"],
                    }
                    for tc in m["toolCalls"]
                ]
            wire.append(entry)
        elif role == "event":
            raw_content = m.get("content", "")
            raw_parts = m.get("parts")
            base_text = merge_event_text(raw_content, raw_parts)
            projected_parts = None
            if isinstance(raw_parts, list) and raw_parts:
                if supports_image:
                    _, proj_parts = project_parts_for_model(
                        raw_parts,
                        supports_image=True,
                        artifacts_dir=artifacts_dir,
                        hydrate_artifacts=hydrate_artifacts,
                    )
                    img_parts = (
                        [p for p in proj_parts if isinstance(p, dict) and p.get("type") == "image"]
                        if proj_parts
                        else []
                    )
                    projected_parts = img_parts or None
                    content = base_text
                else:
                    img_placeholders = [
                        format_omitted_image_placeholder(p)
                        for p in raw_parts
                        if isinstance(p, dict) and p.get("type") == "image"
                    ]
                    if img_placeholders:
                        placeholder_str = "\n".join(img_placeholders)
                        content = f"{base_text}\n{placeholder_str}" if base_text else placeholder_str
                    else:
                        content = base_text
            else:
                content = base_text
            ev_entry: dict[str, Any] = {
                "role": "event",
                "event": m.get("event", "runtime_event"),
                "content": content,
            }
            if projected_parts is not None:
                ev_entry["parts"] = projected_parts
            wire.append(ev_entry)
        else:
            content = m.get("content", "")
            projected_parts = None
            if m.get("parts"):
                proj_text, proj_parts = project_parts_for_model(
                    m["parts"],
                    supports_image=supports_image,
                    artifacts_dir=artifacts_dir,
                    hydrate_artifacts=hydrate_artifacts,
                )
                if not supports_image:
                    content = proj_text
                else:
                    projected_parts = proj_parts
            u_entry: dict[str, Any] = {
                "role": role,
                "content": content,
            }
            if projected_parts is not None:
                u_entry["parts"] = projected_parts
            wire.append(u_entry)
    return wire


def build_model_messages(
    *,
    system_prompt: str,
    raw_messages: list[dict[str, Any]],
    compaction_view: dict[str, Any] | None = None,
    staged_events: list[dict[str, Any]] | None = None,
    scheduling_messages: list[dict[str, Any]] | None = None,
    supports_image: bool = True,
    artifacts_dir: Path | None = None,
    hydrate_artifacts: bool = True,
    target_model_key: str | None = None,
    target_model_binding_hash: str | None = None,
    spine_max_bytes: int = DEFAULT_RECALL_SPINE_MAX_BYTES,
) -> list[dict[str, Any]]:
    """Assemble full wire message list ``[system, ...effective_history, ...scheduling_deliveries]``."""
    projected = project_effective_messages(
        raw_messages,
        compaction_view,
        staged_events,
        spine_max_bytes=spine_max_bytes,
    )
    wire = [{"role": "system", "content": system_prompt}]
    wire.extend(
        provider_tool_receipt_messages(
            projected,
            supports_image=supports_image,
            artifacts_dir=artifacts_dir,
            hydrate_artifacts=hydrate_artifacts,
            target_model_key=target_model_key,
            target_model_binding_hash=target_model_binding_hash,
        )
    )
    if scheduling_messages:
        wire.extend(
            provider_tool_receipt_messages(
                scheduling_messages,
                supports_image=supports_image,
                artifacts_dir=artifacts_dir,
                hydrate_artifacts=hydrate_artifacts,
                target_model_key=target_model_key,
                target_model_binding_hash=target_model_binding_hash,
            )
        )
    return wire


def fold_tool_history_to_text(wire_messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Fold ``assistant.toolCalls`` and ``role: 'tool'`` receipts into plain text for ``sideband(tools_mode='disabled')``.

    Guarantees ZERO ``toolCalls`` and ZERO ``role == 'tool'`` messages remain across all 3 wire adapters
    (``chat-completions``, ``openai-responses``, ``anthropic-messages``).
    """
    folded: list[dict[str, Any]] = []
    call_id_to_name: dict[str, str] = {}

    for m in wire_messages:
        role = m.get("role")
        if role == "system":
            folded.append(dict(m))
            continue

        if role == "assistant":
            tcs = m.get("toolCalls") or ()
            if not tcs:
                entry = {k: v for k, v in m.items() if k != "toolCalls"}
                folded.append(entry)
                continue

            call_lines: list[str] = []
            for tc in tcs:
                cid_tc = tc.get("id", "")
                tname = tc.get("name", "tool")
                if isinstance(cid_tc, str) and cid_tc:
                    call_id_to_name[cid_tc] = tname
                raw_args = tc.get("arguments", "")
                if not isinstance(raw_args, str):
                    raw_args = json.dumps(raw_args, ensure_ascii=False, separators=(",", ":"))
                call_lines.append(f"[tool_call name={tname} id={cid_tc}] {raw_args}")
            call_text = "\n".join(call_lines)

            base_content = m.get("content", "")
            new_content = f"{base_content}\n{call_text}" if base_content else call_text
            new_blocks = [
                dict(b)
                for b in (m.get("blocks") or ())
                if not (isinstance(b, dict) and b.get("type") == "reasoning")
            ]
            has_non_empty_text = any(
                isinstance(b, dict)
                and b.get("type") == "text"
                and isinstance(b.get("text"), str)
                and bool(b.get("text"))
                for b in new_blocks
            )
            if base_content and not has_non_empty_text:
                new_blocks.append({"type": "text", "text": base_content})
            new_blocks.append({"type": "text", "text": call_text})

            entry = {k: v for k, v in m.items() if k != "toolCalls"}
            entry["content"] = new_content
            entry["blocks"] = new_blocks
            folded.append(entry)
            continue

        if role == "tool":
            cid_tc = m.get("callId", "")
            tname = call_id_to_name.get(cid_tc, "tool")
            err_tag = " error=true" if m.get("isError") is True else ""
            prefix = f"[tool_result name={tname} id={cid_tc}{err_tag}] "
            if m.get("parts"):
                new_parts: list[dict[str, Any]] = [{"type": "text", "text": prefix}]
                for p in m["parts"]:
                    new_parts.append(dict(p))
                folded.append({
                    "role": "user",
                    "content": prefix + str(m.get("content", "")),
                    "parts": new_parts,
                })
            else:
                folded.append({
                    "role": "user",
                    "content": prefix + str(m.get("content", "")),
                })
            continue

        folded.append(dict(m))

    return folded
