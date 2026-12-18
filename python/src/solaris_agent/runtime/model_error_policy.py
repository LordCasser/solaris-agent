"""Server-level synchronous model error policy types, validation, default decision, and hard-guard evaluator (Layer 4).

Single source of truth for:
- ``DefaultModelErrorDecision``, ``ModelErrorDecision``, ``ModelErrorSnapshot``,
  ``ModelErrorContext``, and ``DEFAULT_MODEL_ERROR_POLICY`` (idiomatic frozen
  slotted dataclasses with ``snake_case`` fields and ``MappingProxyType`` /
  ``tuple`` read-only isolation).
- ``normalize_model_error_policy(value)``: synchronous startup validation for
  ``create_agent_server(..., model_error_policy=...)`` rejecting ``None``,
  non-callables, classes, and ``async def`` coroutine / async generator
  functions before touching disk, locks, MCP, or ``SkillLoader``.
- ``compute_default_model_error_decision(...)`` &
  ``evaluate_model_error_policy(...)``: unified lock-free evaluation shared
  across all 4 sampling purposes (``turn``, ``sideband``, ``probe``,
  ``compaction``), enforcing fail-closed callback isolation and
  unbypassable SDK safety ceilings.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
import inspect
from typing import Any, Literal

from ..errors import ModelError, ServiceError, UpstreamRawError
from ..llm.attempt import compute_retry_delay_ms, is_retryable_model_error
from ..util.json_copy import freeze_readonly_value

DEFAULT_MODEL_ERROR_POLICY: Literal["default"] = "default"

ModelErrorPurpose = Literal["turn", "sideband", "probe", "compaction"]
MODEL_ERROR_PURPOSES: tuple[ModelErrorPurpose, ...] = ("turn", "sideband", "probe", "compaction")
ModelProtocol = Literal["chat-completions", "openai-responses", "anthropic-messages"]
DefaultModelErrorAction = Literal["retry", "compact_and_retry", "fail"]
ModelErrorAction = Literal["default", "retry", "compact_and_retry", "fail"]

_CANONICAL_ACTIONS: dict[str, ModelErrorAction] = {
    "default": "default",
    "retry": "retry",
    "compact_and_retry": "compact_and_retry",
    "fail": "fail",
}
_RETRY_DICT_ALLOWED_KEYS: frozenset[str] = frozenset({"action", "delay_ms", "delayMs"})
_MAX_SAFE_INT: int = 9_007_199_254_740_991  # 2**53 - 1


def _mapping_get(obj: Any, key: str) -> Any:
    if isinstance(obj, Mapping):
        return obj.get(key)
    return None


@dataclass(frozen=True, slots=True)
class DefaultModelErrorDecision:
    """SDK-precomputed default handling decision for one failed model attempt."""

    action: DefaultModelErrorAction
    delay_ms: int | None = None


@dataclass(frozen=True, slots=True)
class ModelErrorDecision:
    """Closed decision returned by a custom ``model_error_policy`` callback."""

    action: ModelErrorAction
    delay_ms: int | None = None

    @classmethod
    def default(cls) -> ModelErrorDecision:
        """Adopt the SDK-precomputed ``default_decision`` without re-rolling backoff jitter."""
        return cls(action="default")

    @classmethod
    def retry(cls, delay_ms: int | None = None) -> ModelErrorDecision:
        """Request another attempt on the same frozen request with optional non-negative millisecond delay."""
        return cls(action="retry", delay_ms=delay_ms)

    @classmethod
    def compact_and_retry(cls) -> ModelErrorDecision:
        """Request one ``BlockingCompact`` pass and retry on a rebuilt frozen request (turn-only)."""
        return cls(action="compact_and_retry")

    @classmethod
    def fail(cls) -> ModelErrorDecision:
        """Stop immediately and surface the original ``ModelError``."""
        return cls(action="fail")


@dataclass(frozen=True, slots=True)
class ModelErrorSnapshot:
    """Read-only, unstripped snapshot of a failed ``ModelError`` handed to ``model_error_policy``."""

    code: str
    message: str
    retryable: bool
    retry_after_ms: int
    details: Mapping[str, Any] | None = None
    raw: UpstreamRawError | None = None

    def __post_init__(self) -> None:
        if self.details is not None and isinstance(self.details, Mapping):
            object.__setattr__(self, "details", freeze_readonly_value(self.details))

    @property
    def upstream_type(self) -> str | None:
        up = _mapping_get(self.details, "upstream")
        val = _mapping_get(up, "type")
        return val if isinstance(val, str) and val else None

    @property
    def upstream_code(self) -> str | None:
        up = _mapping_get(self.details, "upstream")
        val = _mapping_get(up, "code")
        return val if isinstance(val, str) and val else None

    @property
    def upstream_message(self) -> str | None:
        up = _mapping_get(self.details, "upstream")
        val = _mapping_get(up, "message")
        return val if isinstance(val, str) and val else None

    @property
    def status(self) -> int | None:
        raw_st = _mapping_get(self.details, "status")
        if type(raw_st) is int:
            return raw_st
        tr = _mapping_get(self.details, "transport")
        tr_st = _mapping_get(tr, "status")
        if type(tr_st) is int:
            return tr_st
        if self.raw is not None and type(self.raw.http_status) is int:
            return self.raw.http_status
        return None

    @property
    def transport_source(self) -> str | None:
        tr = _mapping_get(self.details, "transport")
        val = _mapping_get(tr, "source")
        return val if isinstance(val, str) and val else None

    @property
    def invalid_stream_reason(self) -> str | None:
        val = _mapping_get(self.details, "reason")
        return val if isinstance(val, str) and val else None


@dataclass(frozen=True, slots=True)
class ModelErrorContext:
    """Read-only, zero-secret evaluation context passed to a custom ``model_error_policy`` callback."""

    session_id: str
    conversation_id: str
    turn_id: str | None
    profile_id: str
    purpose: ModelErrorPurpose
    request_ref: str
    model: str
    provider_id: str
    protocol: ModelProtocol
    attempt_number: int
    max_attempts: int
    had_delta: bool
    retry_on_mid_stream: bool
    overflow_compacted: bool
    compaction_available: bool
    error: ModelErrorSnapshot
    default_decision: DefaultModelErrorDecision


ModelErrorPolicyResolver = Callable[[ModelErrorContext], ModelErrorDecision | Mapping[str, Any]]
ModelErrorPolicy = Literal["default"] | ModelErrorPolicyResolver


@dataclass(frozen=True, slots=True)
class ResolvedModelErrorOutcome:
    """Internal post-guard outcome returned by ``evaluate_model_error_policy``."""

    action: Literal["retry", "compact_and_retry", "fail", "timeout", "policy_error"]
    delay_ms: int | None = None
    policy_error: ServiceError | None = None


def normalize_model_error_policy(value: Any) -> ModelErrorPolicy:
    """Validate ``AgentServerOptions.model_error_policy`` synchronously before startup side effects."""
    if isinstance(value, str) and value == DEFAULT_MODEL_ERROR_POLICY:
        return DEFAULT_MODEL_ERROR_POLICY
    if (
        callable(value)
        and not isinstance(value, type)
        and not inspect.iscoroutinefunction(value)
        and not inspect.isasyncgenfunction(value)
    ):
        if not inspect.isfunction(value):
            call_attr = getattr(value, "__call__", None)
            if inspect.iscoroutinefunction(call_attr) or inspect.isasyncgenfunction(call_attr):
                raise ServiceError("invalid-server-config", 400, {"field": "modelErrorPolicy"})
        return value
    raise ServiceError("invalid-server-config", 400, {"field": "modelErrorPolicy"})


def build_model_error_snapshot(error: ModelError) -> ModelErrorSnapshot:
    """Construct an unstripped, recursively read-only ``ModelErrorSnapshot`` from ``error``."""
    raw_details = freeze_readonly_value(error.details) if isinstance(error.details, Mapping) else None
    raw_upstream = error.raw if isinstance(error.raw, UpstreamRawError) else None
    ra = error.retry_after_ms if (type(error.retry_after_ms) is int and error.retry_after_ms > 0) else 0
    return ModelErrorSnapshot(
        code=error.code,
        message=str(error),
        retryable=is_retryable_model_error(error),
        retry_after_ms=ra,
        details=raw_details,
        raw=raw_upstream,
    )


def compute_default_model_error_decision(
    *,
    error: ModelError,
    purpose: ModelErrorPurpose,
    attempt_number: int,
    retry_policy: dict[str, Any],
    had_delta: bool,
    overflow_compacted: bool,
    compaction_configured: bool,
    has_model_call_budget: bool,
    remaining_turn_ms: float | None,
    rng: Callable[[], float] | None = None,
) -> DefaultModelErrorDecision:
    """Compute the pure SDK built-in default decision with zero side effects."""
    if (
        purpose == "turn"
        and error.code == "context-overflow"
        and not overflow_compacted
        and compaction_configured
        and has_model_call_budget
        and (remaining_turn_ms is None or remaining_turn_ms > 0)
    ):
        return DefaultModelErrorDecision(action="compact_and_retry")

    max_attempts = int(retry_policy["maxAttempts"])
    retry_on_mid_stream = bool(retry_policy["retryOnMidStream"])
    if (
        is_retryable_model_error(error)
        and attempt_number < max_attempts
        and not (had_delta and not retry_on_mid_stream)
        and (purpose != "turn" or has_model_call_budget)
    ):
        delay_ms = compute_retry_delay_ms(
            retry_policy, attempt_number, error.retry_after_ms, rng=rng
        )
        if purpose != "turn" or remaining_turn_ms is None or delay_ms < remaining_turn_ms:
            return DefaultModelErrorDecision(action="retry", delay_ms=delay_ms)
        return DefaultModelErrorDecision(action="fail")

    return DefaultModelErrorDecision(action="fail")


def _parse_and_validate_decision(raw: Any) -> ModelErrorDecision | None:
    """Strictly validate a ``ModelErrorDecision`` dataclass or ``Mapping`` return value."""
    if isinstance(raw, ModelErrorDecision):
        raw_action = raw.action
        delay_ms = raw.delay_ms
        if not isinstance(raw_action, str):
            return None
        action = _CANONICAL_ACTIONS.get(raw_action)
        if action is None:
            return None
        if action != "retry":
            if delay_ms is not None:
                return None
            return raw if type(raw) is ModelErrorDecision else ModelErrorDecision(action=action)
        if delay_ms is None:
            return raw if type(raw) is ModelErrorDecision else ModelErrorDecision(action="retry", delay_ms=None)
        if type(delay_ms) is not int or delay_ms < 0 or delay_ms > _MAX_SAFE_INT:
            return None
        return raw if type(raw) is ModelErrorDecision else ModelErrorDecision(action="retry", delay_ms=delay_ms)

    if isinstance(raw, Mapping):
        keys = set(raw.keys())
        if "action" not in keys:
            return None
        raw_action = raw["action"]
        if not isinstance(raw_action, str):
            return None
        action = _CANONICAL_ACTIONS.get(raw_action)
        if action is None:
            return None
        if action != "retry":
            if keys != {"action"}:
                return None
            return ModelErrorDecision(action=action)
        if not keys.issubset(_RETRY_DICT_ALLOWED_KEYS):
            return None
        has_snake = "delay_ms" in keys
        has_camel = "delayMs" in keys
        if has_snake and has_camel:
            return None
        if not has_snake and not has_camel:
            return ModelErrorDecision(action="retry", delay_ms=None)
        raw_delay = raw["delay_ms"] if has_snake else raw["delayMs"]
        if type(raw_delay) is not int or raw_delay < 0 or raw_delay > _MAX_SAFE_INT:
            return None
        return ModelErrorDecision(action="retry", delay_ms=raw_delay)

    return None


def evaluate_model_error_policy(
    *,
    policy: ModelErrorPolicy,
    session_id: str,
    conversation_id: str,
    turn_id: str | None,
    profile_id: str,
    purpose: ModelErrorPurpose,
    request_ref: str,
    model: str,
    provider_id: str,
    protocol: ModelProtocol,
    attempt_number: int,
    retry_policy: dict[str, Any],
    had_delta: bool,
    overflow_compacted: bool,
    compaction_configured: bool,
    has_model_call_budget: bool,
    get_remaining_turn_ms: Callable[[], float | None] | None,
    error: ModelError,
    rng: Callable[[], float] | None = None,
) -> ResolvedModelErrorOutcome:
    """Evaluate default + optional custom ``model_error_policy`` outside commit locks and enforce hard SDK guards."""
    eff_had_delta = bool(had_delta) if purpose == "turn" else False
    eff_overflow_compacted = bool(overflow_compacted) if purpose == "turn" else False
    eff_turn_id = turn_id if purpose == "turn" else None
    rem_before = (
        get_remaining_turn_ms()
        if (purpose == "turn" and get_remaining_turn_ms is not None)
        else None
    )

    default_decision = compute_default_model_error_decision(
        error=error,
        purpose=purpose,
        attempt_number=attempt_number,
        retry_policy=retry_policy,
        had_delta=eff_had_delta,
        overflow_compacted=eff_overflow_compacted,
        compaction_configured=compaction_configured,
        has_model_call_budget=has_model_call_budget,
        remaining_turn_ms=rem_before,
        rng=rng,
    )

    max_attempts = int(retry_policy["maxAttempts"])
    retry_on_mid_stream = bool(retry_policy["retryOnMidStream"])

    if isinstance(policy, str) and policy == DEFAULT_MODEL_ERROR_POLICY:
        chosen_action: DefaultModelErrorAction = default_decision.action
        chosen_delay: int | None = default_decision.delay_ms
        explicit_custom_delay = False
    else:
        compaction_available = (
            purpose == "turn" and not eff_overflow_compacted and compaction_configured
        )
        ctx = ModelErrorContext(
            session_id=session_id,
            conversation_id=conversation_id,
            turn_id=eff_turn_id,
            profile_id=profile_id,
            purpose=purpose,
            request_ref=request_ref,
            model=model,
            provider_id=provider_id,
            protocol=protocol,
            attempt_number=attempt_number,
            max_attempts=max_attempts,
            had_delta=eff_had_delta,
            retry_on_mid_stream=retry_on_mid_stream,
            overflow_compacted=eff_overflow_compacted,
            compaction_available=compaction_available,
            error=build_model_error_snapshot(error),
            default_decision=default_decision,
        )
        try:
            raw_decision = policy(ctx)
        except Exception:
            return ResolvedModelErrorOutcome(
                action="policy_error",
                policy_error=ServiceError(
                    "invalid-model-error-policy",
                    400,
                    {"reason": "callback-threw"},
                ),
            )

        try:
            is_awaitable = inspect.isawaitable(raw_decision)
        except Exception:
            return ResolvedModelErrorOutcome(
                action="policy_error",
                policy_error=ServiceError(
                    "invalid-model-error-policy",
                    400,
                    {"reason": "callback-threw"},
                ),
            )

        if is_awaitable:
            try:
                close_fn = getattr(raw_decision, "close", None)
                if callable(close_fn):
                    close_fn()
            except Exception:
                pass
            return ResolvedModelErrorOutcome(
                action="policy_error",
                policy_error=ServiceError(
                    "invalid-model-error-policy",
                    400,
                    {"reason": "async-callback"},
                ),
            )

        try:
            parsed = _parse_and_validate_decision(raw_decision)
        except Exception:
            return ResolvedModelErrorOutcome(
                action="policy_error",
                policy_error=ServiceError(
                    "invalid-model-error-policy",
                    400,
                    {"reason": "callback-threw"},
                ),
            )

        if parsed is None:
            return ResolvedModelErrorOutcome(
                action="policy_error",
                policy_error=ServiceError(
                    "invalid-model-error-policy",
                    400,
                    {"reason": "invalid-decision"},
                ),
            )

        if parsed.action == "default":
            chosen_action = default_decision.action
            chosen_delay = default_decision.delay_ms
            explicit_custom_delay = False
        else:
            chosen_action = parsed.action
            chosen_delay = parsed.delay_ms
            explicit_custom_delay = (parsed.action == "retry" and parsed.delay_ms is not None)

    # Step 4: Enforce unbypassable SDK hard safety ceilings.
    if chosen_action == "fail":
        return ResolvedModelErrorOutcome(action="fail")

    if chosen_action == "compact_and_retry":
        if (
            purpose != "turn"
            or eff_overflow_compacted
            or not compaction_configured
            or not has_model_call_budget
        ):
            return ResolvedModelErrorOutcome(action="fail")
        rem_post = (
            get_remaining_turn_ms()
            if get_remaining_turn_ms is not None
            else rem_before
        )
        if rem_post is not None and rem_post <= 0:
            return ResolvedModelErrorOutcome(action="timeout")
        return ResolvedModelErrorOutcome(action="compact_and_retry")

    # chosen_action == "retry"
    if (
        attempt_number >= max_attempts
        or (eff_had_delta and not retry_on_mid_stream)
        or (purpose == "turn" and not has_model_call_budget)
    ):
        return ResolvedModelErrorOutcome(action="fail")

    max_delay_ms = int(retry_policy["maxDelayMs"])
    if explicit_custom_delay and chosen_delay is not None:
        effective_delay_ms = min(chosen_delay, max_delay_ms)
    elif default_decision.action == "retry" and default_decision.delay_ms is not None:
        effective_delay_ms = default_decision.delay_ms
    else:
        effective_delay_ms = compute_retry_delay_ms(
            retry_policy, attempt_number, error.retry_after_ms, rng=rng
        )

    if purpose == "turn":
        rem_post = (
            get_remaining_turn_ms()
            if get_remaining_turn_ms is not None
            else rem_before
        )
        if rem_post is not None:
            if rem_post <= 0:
                return ResolvedModelErrorOutcome(action="timeout")
            if rem_post <= effective_delay_ms:
                return ResolvedModelErrorOutcome(action="fail")

    return ResolvedModelErrorOutcome(action="retry", delay_ms=effective_delay_ms)


__all__ = [
    "DEFAULT_MODEL_ERROR_POLICY",
    "MODEL_ERROR_PURPOSES",
    "DefaultModelErrorAction",
    "DefaultModelErrorDecision",
    "ModelErrorAction",
    "ModelErrorContext",
    "ModelErrorDecision",
    "ModelErrorPolicy",
    "ModelErrorPolicyResolver",
    "ModelErrorPurpose",
    "ModelErrorSnapshot",
    "ModelProtocol",
    "ResolvedModelErrorOutcome",
    "build_model_error_snapshot",
    "compute_default_model_error_decision",
    "evaluate_model_error_policy",
    "normalize_model_error_policy",
]
