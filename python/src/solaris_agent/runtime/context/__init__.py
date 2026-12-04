"""Layer 4 context assembly, logical units, compaction planning, request projection, and tool assembly."""

from .compaction_plan import (
    COMPACTION_PLAN_SCHEMA,
    format_compaction_directive,
    validate_and_materialize_compaction_plan,
)
from .messages import (
    assemble_system_prompt,
    build_model_messages,
    fold_tool_history_to_text,
    provider_tool_receipt_messages,
)
from .request import (
    append_layer7_notices,
    build_request_record,
    build_wire_payload,
    collect_layer7_notices,
)
from .schedule_projection import (
    build_scheduling_delivery_messages,
    collect_undelivered_late_settled,
    materialize_late_scheduling_results,
)
from .selection import (
    UNSET_BINDING_FIELD,
    allowed_models_for_profile,
    default_compaction_max_output_tokens,
    lookup_catalog_model,
    resolve_context_budget,
    resolve_effective_binding,
    resolve_effective_effort,
    resolve_initial_binding,
    resolve_input_token_calibration_ratio,
    validate_model_for_profile,
)
from .tool_assembly import assemble_conversation_tools
from .units import (
    build_logical_units,
    project_effective_messages,
    resolve_unit_physical_range,
    trim_compaction_view_to_messages,
)

__all__ = [
    "COMPACTION_PLAN_SCHEMA",
    "UNSET_BINDING_FIELD",
    "allowed_models_for_profile",
    "append_layer7_notices",
    "assemble_conversation_tools",
    "assemble_system_prompt",
    "build_logical_units",
    "build_model_messages",
    "build_request_record",
    "build_scheduling_delivery_messages",
    "build_wire_payload",
    "collect_layer7_notices",
    "collect_undelivered_late_settled",
    "default_compaction_max_output_tokens",
    "fold_tool_history_to_text",
    "format_compaction_directive",
    "lookup_catalog_model",
    "materialize_late_scheduling_results",
    "project_effective_messages",
    "provider_tool_receipt_messages",
    "resolve_context_budget",
    "resolve_effective_binding",
    "resolve_effective_effort",
    "resolve_initial_binding",
    "resolve_input_token_calibration_ratio",
    "resolve_unit_physical_range",
    "trim_compaction_view_to_messages",
    "validate_and_materialize_compaction_plan",
    "validate_model_for_profile",
]
