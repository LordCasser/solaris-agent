"""Model selection, request assembly, streaming attempts, scheduling projection, and skills."""

from .attempt import run_model_attempt
from .request import (
    append_layer7_notices,
    build_request_record,
    build_wire_payload,
    collect_layer7_notices,
)
from .schedule_projection import build_scheduling_delivery_messages
from .selection import lookup_catalog_model, resolve_context_budget, validate_model_for_profile
from .skill_catalog import (
    LoadedSkillSnapshot,
    capture_skill_snapshot,
    commit_staged_skill_snapshot,
    load_active_skills,
    load_skill_body,
    load_skill_snapshot,
    render_skill_catalog,
    scan_skill_snapshot,
    search_discoverable_skills,
    stage_skill_snapshot,
)

__all__ = [
    "LoadedSkillSnapshot",
    "append_layer7_notices",
    "build_request_record",
    "build_scheduling_delivery_messages",
    "build_wire_payload",
    "capture_skill_snapshot",
    "collect_layer7_notices",
    "commit_staged_skill_snapshot",
    "load_active_skills",
    "load_skill_body",
    "load_skill_snapshot",
    "lookup_catalog_model",
    "render_skill_catalog",
    "resolve_context_budget",
    "run_model_attempt",
    "scan_skill_snapshot",
    "search_discoverable_skills",
    "stage_skill_snapshot",
    "validate_model_for_profile",
]
