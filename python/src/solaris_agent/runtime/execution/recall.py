"""Pure local deterministic ``recall_context`` execution adapter (Search / Range / MessageSlice, zero LLM calls)."""

from pathlib import Path
from typing import Any

from ...definitions.profile import (
    DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
    resolve_recall_options,
)
from ...errors import ServiceError
from ...records.conversation import load_compaction_view, load_conversation_messages
from ..context.recall import (
    compute_effective_recall_budget,
    parse_recall_arguments,
    run_recall_message_slice,
    run_recall_range,
    run_recall_search,
)
from ..tools.evidence import store_evidence


def run_recall_context(
    args: dict[str, Any],
    *,
    host: Any,
    conversation_id: str,
    effective_output_limit: int = DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
    batch_size: int = 1,
    recall_batch_count: int = 1,
    remaining_input_tokens: int | None = None,
) -> tuple[dict[str, Any], str]:
    """Execute one pure local deterministic ``recall_context`` call and return ``(result_obj, encoded_json)``."""
    conv = host.get_conversation(conversation_id)
    profile = host.get_profile(conv["profileKey"]) if isinstance(conv, dict) else None
    configured_max, _ = resolve_recall_options(getattr(profile, "context", None) if profile is not None else None)
    effective_budget = compute_effective_recall_budget(
        configured_max=configured_max,
        effective_tool_limit=effective_output_limit,
        batch_size=batch_size,
        recall_batch_count=recall_batch_count,
        remaining_input_tokens=remaining_input_tokens,
    )

    mode = args.get("mode")
    if mode == "search":
        raw_messages = load_conversation_messages(host._journal.records, conversation_id)
        comp_view = load_compaction_view(host._journal.records, conversation_id)
        return run_recall_search(
            conversation_id=conversation_id,
            query=args["query"],
            cursor=args.get("cursor"),
            limit=args["limit"],
            raw_messages=raw_messages,
            compaction_view=comp_view,
            records=host._journal.records,
            effective_budget=effective_budget,
        )

    if mode == "range":
        raw_messages = load_conversation_messages(host._journal.records, conversation_id)
        comp_view = load_compaction_view(host._journal.records, conversation_id)
        return run_recall_range(
            start_unit_id=args["startUnitId"],
            end_unit_id=args["endUnitId"],
            detail=args["detail"],
            limit=args["limit"],
            raw_messages=raw_messages,
            compaction_view=comp_view,
            records=host._journal.records,
            effective_budget=effective_budget,
        )

    if mode == "message_slice":
        return run_recall_message_slice(
            conversation_id=conversation_id,
            message_index=args["messageIndex"],
            call_id=args.get("callId"),
            offset=args["offset"],
            limit=args.get("limit"),
            records=host._journal.records,
            artifacts_dir=host.artifacts_dir,
            effective_budget=effective_budget,
        )

    raise ServiceError("invalid-arguments", 400, {"reason": "unknown-mode", "mode": mode})


def format_recall_receipt(
    res: dict[str, Any],
    encoded: str,
    *,
    artifacts_dir: Path | None,
) -> tuple[str, dict[str, Any], None]:
    """Persist recall evidence via ``store_evidence`` and return terminal self-capped receipt (zero ``p1.`` overflow)."""
    ev = store_evidence(res, artifacts_dir) if artifacts_dir is not None else {"value": res}
    return encoded, ev, None


__all__ = [
    "compute_effective_recall_budget",
    "format_recall_receipt",
    "parse_recall_arguments",
    "run_recall_context",
]
