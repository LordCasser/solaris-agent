"""Physical-order ``recall_context`` execution supporting multi-gen u_*/c_* IDs and 0-call verbatim recall."""

import json
from pathlib import Path
from typing import Any

from ...definitions.profile import (
    DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
    MIN_BATCH_PER_CALL_OUTPUT_BYTES,
)
from ...errors import ModelError, ServiceError
from ...records.conversation import load_compaction_view, load_conversation_messages
from ...util.json_copy import serialized_inner_json_bytes
from ..context.units import resolve_unit_physical_range
from ..sideband import run_sideband
from ..tools.evidence import address_display, store_evidence
from ..tools.projection import binary_search_utf8_prefix

INLINE_RECALL_MAX_CHARS = 12_000


def parse_recall_arguments(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ServiceError("invalid-arguments")
    start_id = raw.get("startUnitId")
    end_id = raw.get("endUnitId")
    if not isinstance(start_id, str) or not start_id or not isinstance(end_id, str) or not end_id:
        raise ServiceError("invalid-arguments")
    out: dict[str, Any] = {"startUnitId": start_id, "endUnitId": end_id}
    if "question" in raw and raw["question"] is not None:
        if not isinstance(raw["question"], str):
            raise ServiceError("invalid-arguments")
        if raw["question"].strip():
            out["question"] = raw["question"].strip()
    return out


def _render_verbatim(slice_msgs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rendered: list[dict[str, Any]] = []
    for m in slice_msgs:
        item: dict[str, Any] = {
            "index": m["index"],
            "role": m["role"],
            "content": m.get("content", ""),
        }
        if m.get("role") == "event" and isinstance(m.get("event"), str):
            item["event"] = m["event"]
        if m.get("name"):
            item["name"] = m["name"]
        if m.get("toolCalls"):
            item["toolCalls"] = [
                {"id": tc["id"], "name": tc["name"], "arguments": tc["arguments"]}
                for tc in m["toolCalls"]
            ]
        rendered.append(item)
    return rendered


async def run_recall_context(
    args: dict[str, Any],
    *,
    host: Any,
    conversation_id: str,
) -> dict[str, Any]:
    """Recover verbatim or synthesized details from ``[startUnitId .. endUnitId]``."""
    raw_messages = load_conversation_messages(host._journal.records, conversation_id)
    comp_view = load_compaction_view(host._journal.records, conversation_id)

    start_range = resolve_unit_physical_range(args["startUnitId"], raw_messages, comp_view)
    end_range = resolve_unit_physical_range(args["endUnitId"], raw_messages, comp_view)
    if start_range is None or end_range is None:
        raise ServiceError(
            "recall-not-found",
            404,
            {"startUnitId": args["startUnitId"], "endUnitId": args["endUnitId"]},
        )

    # P0-B: Validate ordering strictly by physical message indices, NEVER numeric suffix across u_*/c_*!
    if end_range[1] < start_range[0]:
        raise ServiceError(
            "invalid-arguments",
            400,
            {"reason": "inverted-unit-range", "startUnitId": args["startUnitId"], "endUnitId": args["endUnitId"]},
        )

    start_idx = start_range[0]
    end_idx = end_range[1]
    slice_msgs = [m for m in raw_messages if start_idx <= m["index"] <= end_idx]
    if not slice_msgs:
        raise ServiceError("recall-not-found", 404)

    verbatim = _render_verbatim(slice_msgs)
    serialized = json.dumps(verbatim, ensure_ascii=False, separators=(",", ":"))

    conv = host.get_conversation(conversation_id)
    profile = host.get_profile(conv["profileKey"]) if conv else None
    recall_cfg = ((profile.context or {}).get("recall") or {}) if profile else {}
    synthesis_enabled = recall_cfg.get("synthesis") is True
    question = args.get("question")

    verbatim_result = {
        "mode": "verbatim",
        "startUnitId": args["startUnitId"],
        "endUnitId": args["endUnitId"],
        "startMsgIndex": start_idx,
        "endMsgIndex": end_idx,
        "messages": verbatim,
        "synthesized": False,
    }

    # 0-LLM-call verbatim return whenever synthesis is disabled or payload fits directly!
    if not synthesis_enabled or not question or len(serialized) <= INLINE_RECALL_MAX_CHARS:
        return verbatim_result

    directive = (
        f"Recall synthesis request over archived messages [{start_idx}..{end_idx}] "
        f"({args['startUnitId']}..{args['endUnitId']}).\n"
        f"Question: {question}\n\n"
        f"Archived verbatim records:\n{serialized[:64_000]}"
    )

    def _build_recall_directive(snap_ctx: dict[str, Any]) -> str | None:
        available = int(snap_ctx["budget"]["availableInputTokens"])
        est = int(snap_ctx["estimate_tokens"](snap_ctx["closed_msgs"], directive))
        if est > available:
            return None
        return directive

    try:
        res = await run_sideband(
            host=host,
            conversation_id=conversation_id,
            directive_prompt=_build_recall_directive,
            purpose="recall",
            tools_mode="disabled",
        )
    except ModelError:
        return {**verbatim_result, "synthesisStatus": "unavailable"}
    except ServiceError as exc:
        if exc.code == "invalid-model-error-policy":
            return {**verbatim_result, "synthesisStatus": "unavailable"}
        raise
    if res is None:
        return verbatim_result
    return {
        "mode": "synthesized",
        "startUnitId": args["startUnitId"],
        "endUnitId": args["endUnitId"],
        "startMsgIndex": start_idx,
        "endMsgIndex": end_idx,
        "answer": res["text"],
        "synthesized": True,
        "requestRef": res["requestRef"],
    }


def format_recall_receipt(
    res: dict[str, Any],
    *,
    artifacts_dir: Path | None,
    session_id: str,
    call_ref: str,
    effective_output_limit: int = DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
) -> tuple[str, dict[str, Any], dict[str, Any] | None]:
    """Persist recall evidence via ``store_evidence`` and bound model receipt to ``effective_output_limit``."""
    eff_limit = max(MIN_BATCH_PER_CALL_OUTPUT_BYTES, effective_output_limit)
    encoded = json.dumps(res, ensure_ascii=False, separators=(",", ":"))
    ev = store_evidence(res, artifacts_dir) if artifacts_dir is not None else {"value": res}
    if serialized_inner_json_bytes(encoded) <= eff_limit:
        return encoded, ev, None

    continuation, raw_bytes = address_display(
        encoded,
        artifacts_dir,
        session_id=session_id,
        call_ref=call_ref,
        kind="projection",
    )
    p1 = continuation["p1"]
    total_bytes = len(raw_bytes)
    mode = res.get("mode", "verbatim")
    start_uid = res.get("startUnitId", "")
    end_uid = res.get("endUnitId", "")
    start_idx = res.get("startMsgIndex", 0)
    end_idx = res.get("endMsgIndex", 0)

    def _build_preview(preview_text: str, next_offset: int) -> dict[str, Any]:
        return {
            "mode": mode,
            "startUnitId": start_uid,
            "endUnitId": end_uid,
            "startMsgIndex": start_idx,
            "endMsgIndex": end_idx,
            "truncated": True,
            "artifactRef": p1,
            "totalBytes": total_bytes,
            "nextOffset": next_offset,
            "preview": preview_text,
            "hint": (
                f'Call read_artifact({{"artifactRef":"{p1}","offset":{next_offset},'
                f'"limit":{eff_limit}}}) to read the rest.'
            ),
        }

    _obj, preview_encoded = binary_search_utf8_prefix(
        raw_bytes,
        _build_preview,
        max_json_bytes=eff_limit,
    )
    return preview_encoded, ev, continuation
