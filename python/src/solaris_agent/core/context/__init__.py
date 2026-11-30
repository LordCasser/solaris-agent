"""Context unit segmentation, selective compaction planning, and KV-preserving message assembly."""

from .compaction_plan import (
    COMPACTION_PLAN_SCHEMA,
    estimate_messages_tokens,
    format_compaction_directive,
    validate_and_materialize_compaction_plan,
)
from .messages import (
    assemble_system_prompt,
    build_model_messages,
    provider_tool_receipt_messages,
)
from .units import (
    build_logical_units,
    project_effective_messages,
    resolve_unit_physical_range,
    segment_raw_units,
    trim_compaction_view_to_messages,
)

__all__ = [
    "COMPACTION_PLAN_SCHEMA",
    "assemble_system_prompt",
    "build_logical_units",
    "build_model_messages",
    "estimate_messages_tokens",
    "format_compaction_directive",
    "project_effective_messages",
    "provider_tool_receipt_messages",
    "resolve_unit_physical_range",
    "segment_raw_units",
    "trim_compaction_view_to_messages",
    "validate_and_materialize_compaction_plan",
]
