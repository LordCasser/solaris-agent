"""Declarative Profile definition: completion policy, retention, scheduling, HITL, compaction, and 3-tier quotas."""

from dataclasses import dataclass, field
import math
from typing import Any, Callable

from ..errors import ServiceError
from ..util.json_copy import clone
from .config_options import (
    PROFILE_ID,
    is_json_object,
    is_reasoning_effort,
    only_keys,
    optional_non_negative_int,
    optional_positive_int,
)
from .provider import split_model
from .skill import (
    DEFAULT_SKILL_CATALOG_BUDGET_TOKENS,
    VALID_INHERIT_SKILLS,
    VALID_SKILL_DISCLOSURES,
    is_valid_skill_id,
    is_valid_skill_pattern,
)
from .tool import (
    RESERVED_TOOL_NAMES,
    TOOL_NAME,
    is_reserved_tool_name,
    is_valid_group_pattern,
    read_deferred_names,
)

DEFAULT_ASK_TIMEOUT_MS = 300_000
DEFAULT_APPROVAL_TIMEOUT_MS = 300_000
DEFAULT_BACKGROUND_TRIGGER_RATIO = 0.75
DEFAULT_BLOCKING_LIMIT_RATIO = 0.95
DEFAULT_MAX_SETTLE_BOUNCES = 5
DEFAULT_TASK_BOARD_VISIBILITY = "tree"
DEFAULT_TASK_BOARD_STALE_STEPS = 4
DEFAULT_TASK_BOARD_MAX_ITEMS = 24
DEFAULT_MODEL_RETRY_MAX_ATTEMPTS = 4
MAX_MODEL_RETRY_MAX_ATTEMPTS = 10
DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS = 500
MAX_MODEL_RETRY_INITIAL_DELAY_MS = 60_000
DEFAULT_MODEL_RETRY_MAX_DELAY_MS = 30_000
MAX_MODEL_RETRY_MAX_DELAY_MS = 300_000
DEFAULT_MODEL_RETRY_ON_MID_STREAM = True

TOOL_OUTPUT_BYTES_PER_TOKEN = 4
DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO = 0.10
MAX_TOOL_OUTPUT_CONTEXT_RATIO = 0.50
MIN_TOOL_OUTPUT_BYTES = 8_192
MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES = 4_096
MAX_TOOL_OUTPUT_BYTES = 262_144
DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES = 65_536
BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES = 393_216
MIN_BATCH_PER_CALL_OUTPUT_BYTES = 1_024
ERROR_CONTENT_MAX_BYTES = 8_192

DEFAULT_RECALL_MAX_PAGE_BYTES = 16_384
MIN_RECALL_MAX_PAGE_BYTES = 2_048
MAX_RECALL_MAX_PAGE_BYTES = 65_536
DEFAULT_RECALL_SPINE_MAX_BYTES = 2_048
MAX_RECALL_SPINE_MAX_BYTES = 8_192


def _invalid_profile(details: dict[str, Any] | None = None) -> ServiceError:
    return ServiceError("invalid-profile", 400, details)


def _read_unique_names(value: Any, allow_empty: bool = True) -> tuple[str, ...]:
    if not isinstance(value, (list, tuple)):
        raise _invalid_profile()
    if not allow_empty and len(value) == 0:
        raise _invalid_profile()
    seen: set[str] = set()
    out: list[str] = []
    for item in value:
        if not isinstance(item, str) or TOOL_NAME.fullmatch(item) is None or item in seen:
            raise _invalid_profile()
        seen.add(item)
        out.append(item)
    return tuple(out)


def _read_models(value: Any) -> dict[str, Any]:
    if not is_json_object(value):
        raise _invalid_profile({"field": "models"})
    only_keys(
        value,
        {"default", "allowed", "defaultEffort", "maxOutputTokens",
         "default_effort", "max_output_tokens"},
        "invalid-profile",
    )
    default_model = value.get("default")
    try:
        split_model(default_model)
    except ServiceError:
        raise _invalid_profile({"field": "models.default"}) from None

    allowed_list: list[str] | None = None
    if "allowed" in value and value["allowed"] is not None:
        raw_allowed = value["allowed"]
        if not isinstance(raw_allowed, (list, tuple)) or len(raw_allowed) == 0:
            raise _invalid_profile({"field": "models.allowed"})
        seen: set[str] = set()
        allowed_list = []
        for item in raw_allowed:
            try:
                split_model(item)
            except ServiceError:
                raise _invalid_profile({"field": "models.allowed"}) from None
            if item in seen:
                raise _invalid_profile({"field": "models.allowed"})
            seen.add(item)
            allowed_list.append(item)
        if default_model not in seen:
            raise _invalid_profile({"field": "models.allowed", "reason": "default-not-in-allowed"})

    effort = value.get("defaultEffort", value.get("default_effort"))
    if effort is not None and not is_reasoning_effort(effort):
        raise _invalid_profile({"field": "models.defaultEffort"})

    max_out = value.get("maxOutputTokens", value.get("max_output_tokens"))
    max_out_int = optional_positive_int(max_out, "invalid-profile")

    out: dict[str, Any] = {"default": default_model}
    if allowed_list is not None:
        out["allowed"] = allowed_list
    if effort is not None:
        out["defaultEffort"] = effort
    if max_out_int is not None:
        out["maxOutputTokens"] = max_out_int
    return out


def _read_completion(value: Any) -> dict[str, Any]:
    if value is None:
        return {"mode": "open"}
    if not is_json_object(value):
        raise _invalid_profile({"field": "completion"})
    settle_keys = {
        "onBeforeSettle",
        "on_before_settle",
        "settlePresets",
        "settle_presets",
        "maxSettleBounces",
        "max_settle_bounces",
    }
    if "onBeforeSettle" in value and "on_before_settle" in value:
        raise _invalid_profile({"field": "completion.onBeforeSettle"})
    if "settlePresets" in value and "settle_presets" in value:
        raise _invalid_profile({"field": "completion.settlePresets"})
    if "maxSettleBounces" in value and "max_settle_bounces" in value:
        raise _invalid_profile({"field": "completion.maxSettleBounces"})

    on_before_settle = value.get("onBeforeSettle", value.get("on_before_settle"))
    if on_before_settle is not None and not callable(on_before_settle):
        raise _invalid_profile({"field": "completion.onBeforeSettle"})

    raw_presets = value.get("settlePresets", value.get("settle_presets"))
    parsed_presets: dict[str, Callable[..., Any]] | None = None
    if raw_presets is not None:
        if not is_json_object(raw_presets):
            raise _invalid_profile({"field": "completion.settlePresets"})
        parsed_presets = {}
        for k, fn in raw_presets.items():
            if not isinstance(k, str) or not k.strip() or not callable(fn):
                raise _invalid_profile({"field": "completion.settlePresets"})
            parsed_presets[k] = fn

    max_bounces = optional_positive_int(
        value.get("maxSettleBounces", value.get("max_settle_bounces")),
        "invalid-profile",
        minimum=1,
        maximum=64,
    )

    settle_out: dict[str, Any] = {}
    if on_before_settle is not None:
        settle_out["onBeforeSettle"] = on_before_settle
    if parsed_presets is not None:
        settle_out["settlePresets"] = parsed_presets
    if max_bounces is not None:
        settle_out["maxSettleBounces"] = max_bounces

    mode = value.get("mode")
    if mode == "open":
        only_keys(value, {"mode"} | settle_keys, "invalid-profile")
        return {"mode": "open", **settle_out}
    if mode not in ("strict", "collaborative"):
        raise _invalid_profile({"field": "completion.mode"})
    only_keys(value, {"mode", "outputSchema", "output_schema", "validate"} | settle_keys, "invalid-profile")
    if "outputSchema" in value and "output_schema" in value:
        raise _invalid_profile({"field": "completion.outputSchema"})
    schema = value.get("outputSchema", value.get("output_schema"))
    if not is_json_object(schema) or schema.get("type") != "object":
        raise _invalid_profile({"field": "completion.outputSchema"})
    validate = value.get("validate")
    if validate is not None and not callable(validate):
        raise _invalid_profile({"field": "completion.validate"})
    out: dict[str, Any] = {"mode": mode, "outputSchema": clone(schema), **settle_out}
    if validate is not None:
        out["validate"] = validate
    return out


def _read_task_board(value: Any) -> dict[str, Any] | None:
    if value is None or value is False:
        return None
    if value is True:
        return {
            "visibility": DEFAULT_TASK_BOARD_VISIBILITY,
            "staleStepsReminder": DEFAULT_TASK_BOARD_STALE_STEPS,
            "requireCleanOnSettle": True,
            "maxItems": DEFAULT_TASK_BOARD_MAX_ITEMS,
        }
    if not is_json_object(value):
        raise _invalid_profile({"field": "taskBoard"})
    only_keys(
        value,
        {
            "visibility",
            "staleStepsReminder",
            "stale_steps_reminder",
            "requireCleanOnSettle",
            "require_clean_on_settle",
            "maxItems",
            "max_items",
        },
        "invalid-profile",
    )
    if "staleStepsReminder" in value and "stale_steps_reminder" in value:
        raise _invalid_profile({"field": "taskBoard.staleStepsReminder"})
    if "requireCleanOnSettle" in value and "require_clean_on_settle" in value:
        raise _invalid_profile({"field": "taskBoard.requireCleanOnSettle"})
    if "maxItems" in value and "max_items" in value:
        raise _invalid_profile({"field": "taskBoard.maxItems"})

    vis = value.get("visibility", DEFAULT_TASK_BOARD_VISIBILITY)
    if vis is None:
        vis = DEFAULT_TASK_BOARD_VISIBILITY
    if vis not in ("self", "ancestors", "tree"):
        raise _invalid_profile({"field": "taskBoard.visibility"})

    raw_stale = value.get("staleStepsReminder", value.get("stale_steps_reminder"))
    stale = (
        DEFAULT_TASK_BOARD_STALE_STEPS
        if raw_stale is None
        else optional_non_negative_int(raw_stale, "invalid-profile", maximum=64)
    )
    assert stale is not None

    raw_clean = value.get("requireCleanOnSettle", value.get("require_clean_on_settle"))
    if raw_clean is None:
        clean = True
    elif type(raw_clean) is bool:
        clean = raw_clean
    else:
        raise _invalid_profile({"field": "taskBoard.requireCleanOnSettle"})

    raw_max = value.get("maxItems", value.get("max_items"))
    max_items = (
        DEFAULT_TASK_BOARD_MAX_ITEMS
        if raw_max is None
        else optional_positive_int(raw_max, "invalid-profile", minimum=1, maximum=100)
    )
    assert max_items is not None

    return {
        "visibility": vis,
        "staleStepsReminder": stale,
        "requireCleanOnSettle": clean,
        "maxItems": max_items,
    }


def read_delegation(value: Any) -> dict[str, Any] | None:
    if value is None:
        return None
    if not is_json_object(value):
        raise _invalid_profile({"field": "delegation"})
    only_keys(
        value,
        {
            "allowedProfiles", "allowed_profiles",
            "maxDepth", "max_depth",
            "maxOpenChildren", "max_open_children",
            "defaultRetention", "default_retention",
            "allowCommunication", "allow_communication",
            "allowConfigure", "allow_configure",
            "inheritSkills", "inherit_skills",
        },
        "invalid-profile",
    )
    if "maxOpenChildren" in value and "max_open_children" in value:
        raise _invalid_profile({"field": "delegation.maxOpenChildren"})
    if "inheritSkills" in value and "inherit_skills" in value:
        raise _invalid_profile({"field": "delegation.inheritSkills"})
    if "allowConfigure" in value and "allow_configure" in value:
        raise _invalid_profile({"field": "delegation.allowConfigure"})
    max_depth = optional_non_negative_int(value.get("maxDepth", value.get("max_depth")), "invalid-profile")
    max_open = optional_non_negative_int(
        value.get("maxOpenChildren", value.get("max_open_children")), "invalid-profile"
    )
    if max_depth is None or max_open is None:
        raise _invalid_profile({"field": "delegation"})

    allowed_profiles = value.get("allowedProfiles", value.get("allowed_profiles"))
    parsed_allowed: list[str] | None = None
    if allowed_profiles is not None:
        if not isinstance(allowed_profiles, (list, tuple)):
            raise _invalid_profile({"field": "delegation.allowedProfiles"})
        seen: set[str] = set()
        parsed_allowed = []
        for pid in allowed_profiles:
            if not isinstance(pid, str) or PROFILE_ID.fullmatch(pid) is None or pid in seen:
                raise _invalid_profile({"field": "delegation.allowedProfiles"})
            seen.add(pid)
            parsed_allowed.append(pid)

    default_retention = value.get("defaultRetention", value.get("default_retention"))
    if default_retention is not None and default_retention not in ("persistent", "ephemeral"):
        raise _invalid_profile({"field": "delegation.defaultRetention"})

    allow_comm = value.get("allowCommunication", value.get("allow_communication"))
    if allow_comm is not None and type(allow_comm) is not bool:
        raise _invalid_profile({"field": "delegation.allowCommunication"})

    has_allow_configure = ("allowConfigure" in value) or ("allow_configure" in value)
    allow_configure: bool | None = None
    if has_allow_configure:
        raw_ac = value["allowConfigure"] if "allowConfigure" in value else value["allow_configure"]
        if type(raw_ac) is not bool:
            raise _invalid_profile({"field": "delegation.allowConfigure"})
        allow_configure = raw_ac

    inherit_skills = value.get("inheritSkills", value.get("inherit_skills"))
    if inherit_skills is None:
        inherit_skills = "none"
    if not isinstance(inherit_skills, str) or inherit_skills not in VALID_INHERIT_SKILLS:
        raise _invalid_profile({"field": "delegation.inheritSkills"})

    out: dict[str, Any] = {
        "maxDepth": max_depth,
        "maxOpenChildren": max_open,
        "inheritSkills": inherit_skills,
    }
    if parsed_allowed is not None:
        out["allowedProfiles"] = parsed_allowed
    if default_retention is not None:
        out["defaultRetention"] = default_retention
    if allow_comm is not None:
        out["allowCommunication"] = allow_comm
    if allow_configure is not None:
        out["allowConfigure"] = allow_configure
    return out


_read_delegation = read_delegation


def _read_tool_scheduling(value: Any) -> dict[str, Any] | None:
    if value is None:
        return None
    if not is_json_object(value):
        raise _invalid_profile({"field": "toolScheduling"})
    if "mode" in value:
        raise _invalid_profile({"field": "toolScheduling", "reason": "legacy-scheduling-mode-removed"})
    only_keys(
        value,
        {"maxConcurrentTools", "max_concurrent_tools", "serialTools", "serial_tools"},
        "invalid-profile",
    )
    max_conc = optional_positive_int(
        value.get("maxConcurrentTools", value.get("max_concurrent_tools")),
        "invalid-profile",
    )
    serial = value.get("serialTools", value.get("serial_tools"))
    serial_list: list[str] | None = None
    if serial is not None:
        names = _read_unique_names(serial, allow_empty=True)
        for name in names:
            if is_reserved_tool_name(name):
                raise _invalid_profile({"field": "toolScheduling.serialTools"})
        serial_list = list(names)
    out: dict[str, Any] = {}
    if max_conc is not None:
        out["maxConcurrentTools"] = max_conc
    if serial_list is not None:
        out["serialTools"] = serial_list
    return out


def _read_background(value: Any) -> dict[str, Any] | None:
    if value is None:
        return None
    if not is_json_object(value):
        raise _invalid_profile({"field": "background"})
    only_keys(value, {"maxTasks", "max_tasks", "allowDetach", "allow_detach"}, "invalid-profile")
    max_tasks = optional_positive_int(
        value.get("maxTasks", value.get("max_tasks")), "invalid-profile", minimum=1, maximum=32
    )
    allow_detach = value.get("allowDetach", value.get("allow_detach"))
    if allow_detach is not None and type(allow_detach) is not bool:
        raise _invalid_profile({"field": "background.allowDetach"})
    out: dict[str, Any] = {}
    if max_tasks is not None:
        out["maxTasks"] = max_tasks
    if allow_detach is not None:
        out["allowDetach"] = allow_detach
    return out


def _read_human_interaction(value: Any) -> dict[str, Any] | None:
    if value is None:
        return None
    if not is_json_object(value):
        raise _invalid_profile({"field": "humanInteraction"})
    only_keys(
        value,
        {
            "allowAskUser", "allow_ask_user",
            "askTimeoutMs", "ask_timeout_ms",
            "onAskTimeout", "on_ask_timeout",
            "approvalTimeoutMs", "approval_timeout_ms",
            "onApprovalTimeout", "on_approval_timeout",
            "approvalPolicy", "approval_policy",
        },
        "invalid-profile",
    )
    allow_ask = value.get("allowAskUser", value.get("allow_ask_user"))
    if allow_ask is not None and type(allow_ask) is not bool:
        raise _invalid_profile({"field": "humanInteraction.allowAskUser"})
    ask_ms = optional_positive_int(value.get("askTimeoutMs", value.get("ask_timeout_ms")), "invalid-profile")
    app_ms = optional_positive_int(
        value.get("approvalTimeoutMs", value.get("approval_timeout_ms")), "invalid-profile"
    )
    on_ask = value.get("onAskTimeout", value.get("on_ask_timeout"))
    if on_ask is not None and on_ask not in ("return_timeout_notice", "fail_tool"):
        raise _invalid_profile({"field": "humanInteraction.onAskTimeout"})
    on_app = value.get("onApprovalTimeout", value.get("on_approval_timeout"))
    if on_app is not None and on_app != "deny_and_fail":
        raise _invalid_profile({"field": "humanInteraction.onApprovalTimeout"})
    policy = value.get("approvalPolicy", value.get("approval_policy"))
    if policy is not None and policy not in ("never", "always") and not callable(policy):
        raise _invalid_profile({"field": "humanInteraction.approvalPolicy"})
    out: dict[str, Any] = {}
    if allow_ask is not None:
        out["allowAskUser"] = allow_ask
    if ask_ms is not None:
        out["askTimeoutMs"] = ask_ms
    if on_ask is not None:
        out["onAskTimeout"] = on_ask
    if app_ms is not None:
        out["approvalTimeoutMs"] = app_ms
    if on_app is not None:
        out["onApprovalTimeout"] = on_app
    if policy is not None:
        out["approvalPolicy"] = policy
    return out


def _read_skill_ids(value: Any, field: str) -> list[str]:
    if not isinstance(value, (list, tuple)):
        raise _invalid_profile({"field": field})
    seen: set[str] = set()
    out: list[str] = []
    for sid in value:
        if not is_valid_skill_id(sid) or sid in seen:
            raise _invalid_profile({"field": field, "skillId": sid})
        seen.add(sid)
        out.append(sid)
    return out


def _read_skill_patterns(value: Any, field: str) -> list[str]:
    if not isinstance(value, (list, tuple)):
        raise _invalid_profile({"field": field})
    seen: set[str] = set()
    out: list[str] = []
    for pat in value:
        if not is_valid_skill_pattern(pat):
            raise _invalid_profile({"field": field, "pattern": pat})
        if pat not in seen:
            seen.add(pat)
            out.append(pat)
    return out


def _read_knowledge(value: Any) -> dict[str, Any] | None:
    if value is None:
        return None
    if not is_json_object(value):
        raise _invalid_profile({"field": "knowledge"})
    only_keys(
        value,
        {
            "staticText", "static_text",
            "defaultSkills", "default_skills",
            "allowedSkills", "allowed_skills",
            "disclosure",
            "catalogBudgetTokens", "catalog_budget_tokens",
        },
        "invalid-profile",
    )
    for camel, snake in (
        ("staticText", "static_text"),
        ("defaultSkills", "default_skills"),
        ("allowedSkills", "allowed_skills"),
        ("catalogBudgetTokens", "catalog_budget_tokens"),
    ):
        if camel in value and snake in value:
            raise _invalid_profile({"field": f"knowledge.{camel}"})

    out: dict[str, Any] = {}
    static_text = value.get("staticText", value.get("static_text"))
    if static_text is not None:
        if not isinstance(static_text, str):
            raise _invalid_profile({"field": "knowledge.staticText"})
        out["staticText"] = static_text

    default_skills = value.get("defaultSkills", value.get("default_skills"))
    if default_skills is not None:
        out["defaultSkills"] = _read_skill_ids(default_skills, "knowledge.defaultSkills")

    allowed_skills = value.get("allowedSkills", value.get("allowed_skills"))
    if allowed_skills is not None:
        out["allowedSkills"] = _read_skill_patterns(allowed_skills, "knowledge.allowedSkills")

    disclosure = value.get("disclosure")
    if disclosure is None:
        disclosure = "auto"
    if not isinstance(disclosure, str) or disclosure not in VALID_SKILL_DISCLOSURES:
        raise _invalid_profile({"field": "knowledge.disclosure", "disclosure": disclosure})
    out["disclosure"] = disclosure

    has_budget = ("catalogBudgetTokens" in value) or ("catalog_budget_tokens" in value)
    if not has_budget:
        out["catalogBudgetTokens"] = DEFAULT_SKILL_CATALOG_BUDGET_TOKENS
    else:
        raw_budget = value["catalogBudgetTokens"] if "catalogBudgetTokens" in value else value["catalog_budget_tokens"]
        if raw_budget is None:
            out["catalogBudgetTokens"] = None
        else:
            parsed_budget = optional_positive_int(raw_budget, "invalid-profile")
            assert parsed_budget is not None
            out["catalogBudgetTokens"] = parsed_budget

    return out


def _read_ratio(value: Any, field: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise _invalid_profile({"field": field})
    fval = float(value)
    if not (0.0 < fval < 1.0):
        raise _invalid_profile({"field": field})
    return fval


def _default_tool_pool() -> dict[str, Any]:
    return {
        "mode": "locked",
        "groups": [],
        "dynamicDelivery": "deferred",
        "discovery": "auto",
    }


def _read_tool_pool(value: Any) -> dict[str, Any]:
    if value is None:
        return _default_tool_pool()
    if not is_json_object(value):
        raise _invalid_profile({"field": "toolPool"})
    only_keys(
        value,
        {"mode", "groups", "dynamicDelivery", "dynamic_delivery", "discovery"},
        "invalid-profile",
    )
    if "dynamicDelivery" in value and "dynamic_delivery" in value:
        raise _invalid_profile({"field": "toolPool.dynamicDelivery"})

    mode = value.get("mode", "locked")
    if mode is None:
        mode = "locked"
    if mode not in ("locked", "dynamic"):
        raise _invalid_profile({"field": "toolPool.mode", "mode": mode})

    raw_groups = value.get("groups")
    groups: list[str] = []
    if raw_groups is not None:
        if not isinstance(raw_groups, (list, tuple)):
            raise _invalid_profile({"field": "toolPool.groups"})
        seen: set[str] = set()
        for pat in raw_groups:
            if not is_valid_group_pattern(pat):
                raise _invalid_profile({"field": "toolPool.groups", "pattern": pat})
            if pat not in seen:
                seen.add(pat)
                groups.append(pat)

    dyn_delivery = value.get("dynamicDelivery", value.get("dynamic_delivery"))
    if dyn_delivery is None:
        dyn_delivery = "deferred"
    if dyn_delivery not in ("deferred", "eager"):
        raise _invalid_profile({"field": "toolPool.dynamicDelivery", "dynamicDelivery": dyn_delivery})

    discovery = value.get("discovery", "auto")
    if discovery is None:
        discovery = "auto"
    if discovery not in ("auto", "always"):
        raise _invalid_profile({"field": "toolPool.discovery", "discovery": discovery})

    return {
        "mode": mode,
        "groups": groups,
        "dynamicDelivery": dyn_delivery,
        "discovery": discovery,
    }


def read_context(value: Any) -> dict[str, Any] | None:
    if value is None:
        return None
    if not is_json_object(value):
        raise _invalid_profile({"field": "context"})
    only_keys(
        value,
        {
            "headroomTokens",
            "headroom_tokens",
            "compaction",
            "recall",
            "toolOutputContextRatio",
            "tool_output_context_ratio",
            "maxToolOutputBytes",
            "max_tool_output_bytes",
        },
        "invalid-profile",
    )
    out: dict[str, Any] = {}
    if "headroomTokens" in value and "headroom_tokens" in value:
        raise _invalid_profile({"field": "context.headroomTokens"})
    headroom = optional_non_negative_int(
        value.get("headroomTokens", value.get("headroom_tokens")), "invalid-profile"
    )
    if headroom is not None:
        out["headroomTokens"] = headroom

    if "toolOutputContextRatio" in value and "tool_output_context_ratio" in value:
        raise _invalid_profile({"field": "context.toolOutputContextRatio"})
    if "toolOutputContextRatio" in value or "tool_output_context_ratio" in value:
        raw_ratio = (
            value["toolOutputContextRatio"]
            if "toolOutputContextRatio" in value
            else value["tool_output_context_ratio"]
        )
        if (
            raw_ratio is None
            or isinstance(raw_ratio, bool)
            or not isinstance(raw_ratio, (int, float))
        ):
            raise _invalid_profile({"field": "context.toolOutputContextRatio"})
        f_ratio = float(raw_ratio)
        if not math.isfinite(f_ratio) or not (0.0 < f_ratio <= MAX_TOOL_OUTPUT_CONTEXT_RATIO):
            raise _invalid_profile({"field": "context.toolOutputContextRatio"})
        out["toolOutputContextRatio"] = f_ratio

    if "maxToolOutputBytes" in value and "max_tool_output_bytes" in value:
        raise _invalid_profile({"field": "context.maxToolOutputBytes"})
    if "maxToolOutputBytes" in value or "max_tool_output_bytes" in value:
        raw_max_out = (
            value["maxToolOutputBytes"]
            if "maxToolOutputBytes" in value
            else value["max_tool_output_bytes"]
        )
        if (
            raw_max_out is None
            or type(raw_max_out) is not int
            or not (MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES <= raw_max_out <= MAX_TOOL_OUTPUT_BYTES)
        ):
            raise _invalid_profile({"field": "context.maxToolOutputBytes"})
        out["maxToolOutputBytes"] = raw_max_out

    comp = value.get("compaction")
    if comp is not None:
        if not is_json_object(comp):
            raise _invalid_profile({"field": "context.compaction"})
        only_keys(
            comp,
            {
                "prompt",
                "backgroundTriggerRatio", "background_trigger_ratio",
                "blockingLimitRatio", "blocking_limit_ratio",
                "model",
                "toolsMode", "tools_mode",
                "maxOutputTokens", "max_output_tokens",
                "effort",
            },
            "invalid-profile",
        )
        for camel, snake in (
            ("backgroundTriggerRatio", "background_trigger_ratio"),
            ("blockingLimitRatio", "blocking_limit_ratio"),
            ("toolsMode", "tools_mode"),
            ("maxOutputTokens", "max_output_tokens"),
        ):
            if camel in comp and snake in comp:
                raise _invalid_profile({"field": f"context.compaction.{camel}"})
        c_out: dict[str, Any] = {}
        if "prompt" in comp and comp["prompt"] is not None:
            if not isinstance(comp["prompt"], str) or not comp["prompt"].strip():
                raise _invalid_profile({"field": "context.compaction.prompt"})
            c_out["prompt"] = comp["prompt"]
        bg_ratio = _read_ratio(
            comp.get("backgroundTriggerRatio", comp.get("background_trigger_ratio")),
            "context.compaction.backgroundTriggerRatio",
        )
        blk_ratio = _read_ratio(
            comp.get("blockingLimitRatio", comp.get("blocking_limit_ratio")),
            "context.compaction.blockingLimitRatio",
        )
        eff_bg = DEFAULT_BACKGROUND_TRIGGER_RATIO if bg_ratio is None else bg_ratio
        eff_blk = DEFAULT_BLOCKING_LIMIT_RATIO if blk_ratio is None else blk_ratio
        if eff_bg >= eff_blk:
            raise _invalid_profile({"field": "context.compaction", "reason": "ratio-order"})
        if bg_ratio is not None:
            c_out["backgroundTriggerRatio"] = bg_ratio
        if blk_ratio is not None:
            c_out["blockingLimitRatio"] = blk_ratio
        if "model" in comp and comp["model"] is not None:
            try:
                split_model(comp["model"])
            except ServiceError:
                raise _invalid_profile({"field": "context.compaction.model"}) from None
            c_out["model"] = comp["model"]
        raw_tm = comp.get("toolsMode", comp.get("tools_mode"))
        if raw_tm is not None:
            if raw_tm not in ("inherit", "disabled"):
                raise _invalid_profile({"field": "context.compaction.toolsMode"})
            c_out["toolsMode"] = raw_tm
        if "maxOutputTokens" in comp or "max_output_tokens" in comp:
            raw_c_max = comp["maxOutputTokens"] if "maxOutputTokens" in comp else comp["max_output_tokens"]
            if (
                raw_c_max is None
                or type(raw_c_max) is not int
                or raw_c_max < 1
                or raw_c_max > 9007199254740991
            ):
                raise _invalid_profile({"field": "context.compaction.maxOutputTokens"})
            c_out["maxOutputTokens"] = raw_c_max
        if "effort" in comp:
            raw_c_eff = comp["effort"]
            if not isinstance(raw_c_eff, str) or not is_reasoning_effort(raw_c_eff):
                raise _invalid_profile({"field": "context.compaction.effort"})
            c_out["effort"] = raw_c_eff
        out["compaction"] = c_out
    if "recall" in value:
        recall = value["recall"]
        if recall is None or not is_json_object(recall):
            raise _invalid_profile({"field": "context.recall"})
        only_keys(
            recall,
            {
                "maxPageBytes",
                "max_page_bytes",
                "spineMaxBytes",
                "spine_max_bytes",
            },
            "invalid-profile",
        )
        if "maxPageBytes" in recall and "max_page_bytes" in recall:
            raise _invalid_profile({"field": "context.recall.maxPageBytes"})
        if "spineMaxBytes" in recall and "spine_max_bytes" in recall:
            raise _invalid_profile({"field": "context.recall.spineMaxBytes"})
        r_out: dict[str, Any] = {}
        if "maxPageBytes" in recall or "max_page_bytes" in recall:
            raw_mp = (
                recall["maxPageBytes"]
                if "maxPageBytes" in recall
                else recall["max_page_bytes"]
            )
            if (
                raw_mp is None
                or type(raw_mp) is not int
                or not (MIN_RECALL_MAX_PAGE_BYTES <= raw_mp <= MAX_RECALL_MAX_PAGE_BYTES)
            ):
                raise _invalid_profile({"field": "context.recall.maxPageBytes"})
            r_out["maxPageBytes"] = raw_mp
        if "spineMaxBytes" in recall or "spine_max_bytes" in recall:
            raw_sm = (
                recall["spineMaxBytes"]
                if "spineMaxBytes" in recall
                else recall["spine_max_bytes"]
            )
            if (
                raw_sm is None
                or type(raw_sm) is not int
                or not (0 <= raw_sm <= MAX_RECALL_SPINE_MAX_BYTES)
            ):
                raise _invalid_profile({"field": "context.recall.spineMaxBytes"})
            r_out["spineMaxBytes"] = raw_sm
        out["recall"] = r_out
    return out


def resolve_recall_options(profile_context: dict[str, Any] | None) -> tuple[int, int]:
    """Return ``(max_page_bytes, spine_max_bytes)`` with defaults ``(16_384, 2_048)``."""
    max_page = DEFAULT_RECALL_MAX_PAGE_BYTES
    spine_max = DEFAULT_RECALL_SPINE_MAX_BYTES
    if isinstance(profile_context, dict):
        recall = profile_context.get("recall")
        if isinstance(recall, dict):
            raw_mp = recall.get("maxPageBytes", recall.get("max_page_bytes"))
            if type(raw_mp) is int and MIN_RECALL_MAX_PAGE_BYTES <= raw_mp <= MAX_RECALL_MAX_PAGE_BYTES:
                max_page = raw_mp
            raw_sm = recall.get("spineMaxBytes", recall.get("spine_max_bytes"))
            if type(raw_sm) is int and 0 <= raw_sm <= MAX_RECALL_SPINE_MAX_BYTES:
                spine_max = raw_sm
    return max_page, spine_max


_read_context = read_context


def _extract_tool_output_tuning(profile_context: dict[str, Any] | None) -> tuple[float, int]:
    ratio = DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO
    ceiling = MAX_TOOL_OUTPUT_BYTES
    if isinstance(profile_context, dict):
        raw_ratio = profile_context.get(
            "toolOutputContextRatio",
            profile_context.get("tool_output_context_ratio"),
        )
        if (
            raw_ratio is not None
            and not isinstance(raw_ratio, bool)
            and isinstance(raw_ratio, (int, float))
        ):
            f_ratio = float(raw_ratio)
            if math.isfinite(f_ratio) and 0.0 < f_ratio <= MAX_TOOL_OUTPUT_CONTEXT_RATIO:
                ratio = f_ratio
        raw_ceiling = profile_context.get(
            "maxToolOutputBytes",
            profile_context.get("max_tool_output_bytes"),
        )
        if (
            type(raw_ceiling) is int
            and MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES <= raw_ceiling <= MAX_TOOL_OUTPUT_BYTES
        ):
            ceiling = raw_ceiling
    return ratio, ceiling


def resolve_single_tool_output_limit(
    context_tokens: int | None = None,
    profile_context: dict[str, Any] | None = None,
) -> int:
    """Resolve dynamic single-tool output byte limit from active model ``contextTokens`` and ``Profile.context``."""
    ratio, ceiling = _extract_tool_output_tuning(profile_context)
    if type(context_tokens) is int and context_tokens > 0:
        window_bytes = context_tokens * TOOL_OUTPUT_BYTES_PER_TOKEN
        floor_bytes = max(
            MIN_BATCH_PER_CALL_OUTPUT_BYTES,
            min(MIN_TOOL_OUTPUT_BYTES, ceiling, window_bytes),
        )
        raw = math.floor(float(context_tokens) * ratio * float(TOOL_OUTPUT_BYTES_PER_TOKEN))
        return min(ceiling, max(floor_bytes, raw))
    return min(ceiling, DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES)


def resolve_tool_output_limit(
    context_tokens: int | None = None,
    profile_context: dict[str, Any] | None = None,
    batch_size: int = 1,
) -> int:
    """Resolve dynamic per-call tool output byte limit scaled for ``batch_size`` parallel tool calls."""
    single_limit = resolve_single_tool_output_limit(context_tokens, profile_context)
    if type(batch_size) is not int or batch_size <= 1:
        return single_limit
    ratio, ceiling = _extract_tool_output_tuning(profile_context)
    if type(context_tokens) is int and context_tokens > 0:
        window_bytes = context_tokens * TOOL_OUTPUT_BYTES_PER_TOKEN
        batch_floor = max(
            MIN_BATCH_PER_CALL_OUTPUT_BYTES,
            min(MIN_TOOL_OUTPUT_BYTES * 2, ceiling * batch_size, window_bytes),
        )
        batch_ratio = min(ratio * 2.0, 0.30)
        batch_cap = min(
            BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES,
            max(
                batch_floor,
                math.floor(float(context_tokens) * batch_ratio * float(TOOL_OUTPUT_BYTES_PER_TOKEN)),
            ),
        )
    else:
        batch_cap = BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES
    per_call_share = max(MIN_BATCH_PER_CALL_OUTPUT_BYTES, batch_cap // batch_size)
    return min(single_limit, per_call_share)


def default_model_retry() -> dict[str, Any]:
    """Return a fresh copy of the canonical 4-field default ``modelRetry`` policy."""
    return {
        "maxAttempts": DEFAULT_MODEL_RETRY_MAX_ATTEMPTS,
        "initialDelayMs": DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS,
        "maxDelayMs": DEFAULT_MODEL_RETRY_MAX_DELAY_MS,
        "retryOnMidStream": DEFAULT_MODEL_RETRY_ON_MID_STREAM,
    }


def read_model_retry(value: Any) -> dict[str, Any]:
    """Validate and normalize ``Profile.limits.modelRetry`` to its canonical 4-field camelCase dict."""
    if value is None:
        return default_model_retry()
    if not is_json_object(value):
        raise _invalid_profile({"field": "limits.modelRetry"})
    only_keys(
        value,
        {
            "maxAttempts",
            "max_attempts",
            "initialDelayMs",
            "initial_delay_ms",
            "maxDelayMs",
            "max_delay_ms",
            "retryOnMidStream",
            "retry_on_mid_stream",
        },
        "invalid-profile",
    )
    for camel, snake in (
        ("maxAttempts", "max_attempts"),
        ("initialDelayMs", "initial_delay_ms"),
        ("maxDelayMs", "max_delay_ms"),
        ("retryOnMidStream", "retry_on_mid_stream"),
    ):
        if camel in value and snake in value:
            raise _invalid_profile({"field": f"limits.modelRetry.{camel}"})

    raw_max_att = value.get("maxAttempts", value.get("max_attempts"))
    if raw_max_att is None:
        eff_max_att = DEFAULT_MODEL_RETRY_MAX_ATTEMPTS
    elif type(raw_max_att) is int and 1 <= raw_max_att <= MAX_MODEL_RETRY_MAX_ATTEMPTS:
        eff_max_att = raw_max_att
    else:
        raise _invalid_profile({"field": "limits.modelRetry.maxAttempts"})

    raw_init = value.get("initialDelayMs", value.get("initial_delay_ms"))
    if raw_init is None:
        eff_init = DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS
    elif type(raw_init) is int and 0 <= raw_init <= MAX_MODEL_RETRY_INITIAL_DELAY_MS:
        eff_init = raw_init
    else:
        raise _invalid_profile({"field": "limits.modelRetry.initialDelayMs"})

    raw_max_delay = value.get("maxDelayMs", value.get("max_delay_ms"))
    if raw_max_delay is None:
        eff_max_delay = DEFAULT_MODEL_RETRY_MAX_DELAY_MS
    elif type(raw_max_delay) is int and 0 <= raw_max_delay <= MAX_MODEL_RETRY_MAX_DELAY_MS:
        eff_max_delay = raw_max_delay
    else:
        raise _invalid_profile({"field": "limits.modelRetry.maxDelayMs"})

    raw_mid = value.get("retryOnMidStream", value.get("retry_on_mid_stream"))
    if raw_mid is None:
        eff_mid = DEFAULT_MODEL_RETRY_ON_MID_STREAM
    elif type(raw_mid) is bool:
        eff_mid = raw_mid
    else:
        raise _invalid_profile({"field": "limits.modelRetry.retryOnMidStream"})

    # Effective delay ordering is enforced even when maxAttempts == 1.
    if eff_max_delay < eff_init:
        raise _invalid_profile({"field": "limits.modelRetry", "reason": "delay-order"})

    return {
        "maxAttempts": eff_max_att,
        "initialDelayMs": eff_init,
        "maxDelayMs": eff_max_delay,
        "retryOnMidStream": eff_mid,
    }


def resolve_model_retry(limits: dict[str, Any] | None) -> dict[str, Any]:
    """Resolve effective canonical 4-field ``modelRetry`` policy from a ``limits`` mapping."""
    if not isinstance(limits, dict):
        return default_model_retry()
    if "modelRetry" in limits and "model_retry" in limits:
        raise _invalid_profile({"field": "limits.modelRetry"})
    raw = limits["modelRetry"] if "modelRetry" in limits else limits.get("model_retry")
    return read_model_retry(raw)


def read_limits(value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if not is_json_object(value):
        raise _invalid_profile({"field": "limits"})
    key_map = {
        "maxTurnSteps": ("maxTurnSteps", "max_turn_steps"),
        "maxTurnModelCalls": ("maxTurnModelCalls", "max_turn_model_calls"),
        "maxTurnToolCalls": ("maxTurnToolCalls", "max_turn_tool_calls"),
        "turnDurationMs": ("turnDurationMs", "turn_duration_ms"),
        "maxQueuedInputs": ("maxQueuedInputs", "max_queued_inputs"),
        "streamIdleTimeoutMs": ("streamIdleTimeoutMs", "stream_idle_timeout_ms"),
        "toolExecutionTimeoutMs": ("toolExecutionTimeoutMs", "tool_execution_timeout_ms"),
        "maxSessionTokens": ("maxSessionTokens", "max_session_tokens"),
    }
    allowed = {alias for aliases in key_map.values() for alias in aliases} | {"modelRetry", "model_retry"}
    only_keys(value, allowed, "invalid-profile")
    out: dict[str, Any] = {}
    for canonical, (camel, snake) in key_map.items():
        if camel in value and snake in value:
            raise _invalid_profile({"field": f"limits.{canonical}"})
        raw = value.get(camel, value.get(snake))
        parsed = optional_positive_int(raw, "invalid-profile")
        if parsed is not None:
            out[canonical] = parsed
    if "modelRetry" in value and "model_retry" in value:
        raise _invalid_profile({"field": "limits.modelRetry"})
    if "modelRetry" in value or "model_retry" in value:
        raw_mr = value["modelRetry"] if "modelRetry" in value else value["model_retry"]
        if raw_mr is not None:
            out["modelRetry"] = read_model_retry(raw_mr)
    return out


_read_limits = read_limits


@dataclass(frozen=True)
class ProfileDefinition:
    """Declarative Profile definition governing a Conversation's contract."""

    id: str
    instructions: str
    models: dict[str, Any]
    tools: tuple[str, ...]
    completion: dict[str, Any]
    retention: str
    limits: dict[str, Any]
    instruction_presets: dict[str, str] | None = None
    deferred_tools: tuple[str, ...] | None = None
    delegation: dict[str, Any] | None = None
    tool_scheduling: dict[str, Any] | None = None
    background: dict[str, Any] | None = None
    human_interaction: dict[str, Any] | None = None
    knowledge: dict[str, Any] | None = None
    context: dict[str, Any] | None = None
    task_board: dict[str, Any] | None = None
    tool_pool: dict[str, Any] = field(default_factory=_default_tool_pool)

    @property
    def taskBoard(self) -> dict[str, Any] | None:
        return self.task_board

    @property
    def toolPool(self) -> dict[str, Any]:
        return self.tool_pool


def define_profile(
    *,
    id: str,
    instructions: str,
    models: dict[str, Any],
    instruction_presets: dict[str, str] | None = None,
    tools: list[str] | tuple[str, ...] | None = None,
    deferred_tools: list[str] | tuple[str, ...] | None = None,
    tool_pool: dict[str, Any] | None = None,
    completion: dict[str, Any] | None = None,
    retention: str = "persistent",
    delegation: dict[str, Any] | None = None,
    tool_scheduling: dict[str, Any] | None = None,
    background: dict[str, Any] | None = None,
    human_interaction: dict[str, Any] | None = None,
    knowledge: dict[str, Any] | None = None,
    context: dict[str, Any] | None = None,
    limits: dict[str, Any] | None = None,
    task_board: bool | dict[str, Any] | None = None,
) -> ProfileDefinition:
    """Validate and construct a frozen declarative ProfileDefinition."""
    if not isinstance(id, str) or PROFILE_ID.fullmatch(id) is None:
        raise _invalid_profile({"field": "id"})
    if not isinstance(instructions, str):
        raise _invalid_profile({"field": "instructions"})
    if retention not in ("persistent", "ephemeral"):
        raise _invalid_profile({"field": "retention"})

    parsed_presets: dict[str, str] | None = None
    if instruction_presets is not None:
        if not is_json_object(instruction_presets):
            raise _invalid_profile({"field": "instructionPresets"})
        parsed_presets = {}
        for k, v in instruction_presets.items():
            if not isinstance(k, str) or not k or not isinstance(v, str):
                raise _invalid_profile({"field": "instructionPresets"})
            parsed_presets[k] = v

    parsed_models = _read_models(models)
    parsed_tools = _read_unique_names(tools if tools is not None else [], allow_empty=True)
    for name in parsed_tools:
        if is_reserved_tool_name(name):
            raise _invalid_profile({"field": "tools", "tool": name})

    parsed_deferred = read_deferred_names(deferred_tools, "invalid-profile")

    parsed_completion = _read_completion(completion)
    parsed_delegation = _read_delegation(delegation)
    parsed_scheduling = _read_tool_scheduling(tool_scheduling)
    parsed_background = _read_background(background)
    parsed_hitl = _read_human_interaction(human_interaction)
    parsed_knowledge = _read_knowledge(knowledge)
    parsed_context = _read_context(context)
    parsed_limits = _read_limits(limits)
    parsed_task_board = _read_task_board(task_board)
    parsed_tool_pool = _read_tool_pool(tool_pool)

    return ProfileDefinition(
        id=id,
        instructions=instructions,
        models=parsed_models,
        tools=parsed_tools,
        completion=parsed_completion,
        retention=retention,
        limits=parsed_limits,
        instruction_presets=parsed_presets,
        deferred_tools=parsed_deferred,
        delegation=parsed_delegation,
        tool_scheduling=parsed_scheduling,
        background=parsed_background,
        human_interaction=parsed_hitl,
        knowledge=parsed_knowledge,
        context=parsed_context,
        task_board=parsed_task_board,
        tool_pool=parsed_tool_pool,
    )
