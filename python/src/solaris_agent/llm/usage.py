"""Tolerant five-dimensional token usage normalization and cumulative attempt tallying."""

import math
from typing import Any

from ..errors import ModelError

MAX_SAFE_INT: int = 9_007_199_254_740_991  # 2**53 - 1
USAGE_FIELDS: tuple[str, ...] = ("input", "output", "cacheRead", "cacheWrite", "reasoning")


def optional_safe_count(value: Any) -> int | None:
    """Validate one optional token count.

    - ``None`` -> ``None`` (absent / unknown; never fails or erases prior counts).
    - Finite non-negative safe integer ``0..=2**53 - 1`` (accepting whole floats
      such as ``12.0``, rejecting ``bool``, negative, fractional, ``NaN``, ``Inf``,
      or out-of-range integers) -> ``int``.
    - Any other value -> raises non-retryable ``ModelError("invalid-usage")``.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        raise ModelError("invalid-usage")
    if isinstance(value, int):
        if value < 0 or value > MAX_SAFE_INT:
            raise ModelError("invalid-usage")
        return value
    if isinstance(value, float):
        if (
            not math.isfinite(value)
            or value < 0
            or value > MAX_SAFE_INT
            or value != math.floor(value)
        ):
            raise ModelError("invalid-usage")
        return int(value)
    raise ModelError("invalid-usage")


def _first_count(*candidates: Any) -> int | None:
    """Return the first non-``None`` validated count across alias candidates."""
    for cand in candidates:
        val = optional_safe_count(cand)
        if val is not None:
            return val
    return None


class UsageTally:
    """Cumulative attempt usage snapshot and protocol-confirmed ``finalFields`` tracker."""

    def __init__(self) -> None:
        self.usage: dict[str, int] = {}
        self.final: set[str] = set()

    @property
    def has_usage(self) -> bool:
        return bool(self.usage)

    def fold(self, block: dict[str, int], confirming: bool) -> list[str]:
        """Fold one normalized non-empty usage block into the cumulative snapshot.

        Omitted fields keep their last observed values; ``final`` grows only
        with fields reported in a confirming block.
        """
        if not block:
            return []
        self.usage = {**self.usage, **block}
        confirmed = (
            [field for field in USAGE_FIELDS if field in block]
            if confirming
            else []
        )
        self.final.update(confirmed)
        return confirmed

    def final_fields_list(self) -> list[str]:
        """Return confirmed field names in canonical five-dimension order."""
        return [field for field in USAGE_FIELDS if field in self.final]


def normalize_chat_usage(raw_frame: dict[str, Any]) -> dict[str, int] | None:
    """Normalize Chat Completions usage (including ``x_groq.usage`` and vendor cache aliases).

    Returns ``None`` when no usage object is present, ``{}`` when present but all
    recognized subfields are absent/``null``, or a non-empty dict of safe ints.
    """
    raw_usage = raw_frame.get("usage")
    if raw_usage is None:
        x_groq = raw_frame.get("x_groq")
        if isinstance(x_groq, dict):
            raw_usage = x_groq.get("usage")
    if raw_usage is None:
        return None
    if not isinstance(raw_usage, dict):
        raise ModelError("invalid-usage")

    prompt_details = raw_usage.get("prompt_tokens_details")
    completion_details = raw_usage.get("completion_tokens_details")
    p_det = prompt_details if isinstance(prompt_details, dict) else None
    c_det = completion_details if isinstance(completion_details, dict) else None

    out: dict[str, int] = {}
    inp = optional_safe_count(raw_usage.get("prompt_tokens"))
    if inp is not None:
        out["input"] = inp
    out_tok = optional_safe_count(raw_usage.get("completion_tokens"))
    if out_tok is not None:
        out["output"] = out_tok
    cache_read = _first_count(
        p_det.get("cached_tokens") if p_det is not None else None,
        raw_usage.get("prompt_cache_hit_tokens"),
        raw_usage.get("cache_read_input_tokens"),
    )
    if cache_read is not None:
        out["cacheRead"] = cache_read
    cache_write = _first_count(
        p_det.get("cache_write_tokens") if p_det is not None else None,
        p_det.get("cache_creation_tokens") if p_det is not None else None,
        raw_usage.get("cache_creation_input_tokens"),
    )
    if cache_write is not None:
        out["cacheWrite"] = cache_write
    reasoning = optional_safe_count(
        c_det.get("reasoning_tokens") if c_det is not None else None
    )
    if reasoning is not None:
        out["reasoning"] = reasoning
    return out


def normalize_responses_usage(raw_usage: Any) -> dict[str, int] | None:
    """Normalize OpenAI Responses usage object (preserving ``cacheWrite`` and nullable subfields)."""
    if raw_usage is None:
        return None
    if not isinstance(raw_usage, dict):
        raise ModelError("invalid-usage")

    in_details = raw_usage.get("input_tokens_details")
    out_details = raw_usage.get("output_tokens_details")
    i_det = in_details if isinstance(in_details, dict) else None
    o_det = out_details if isinstance(out_details, dict) else None

    out: dict[str, int] = {}
    inp = optional_safe_count(raw_usage.get("input_tokens"))
    if inp is not None:
        out["input"] = inp
    out_tok = optional_safe_count(raw_usage.get("output_tokens"))
    if out_tok is not None:
        out["output"] = out_tok
    cache_read = optional_safe_count(
        i_det.get("cached_tokens") if i_det is not None else None
    )
    if cache_read is not None:
        out["cacheRead"] = cache_read
    cache_write = _first_count(
        i_det.get("cache_write_tokens") if i_det is not None else None,
        i_det.get("cache_creation_tokens") if i_det is not None else None,
    )
    if cache_write is not None:
        out["cacheWrite"] = cache_write
    reasoning = optional_safe_count(
        o_det.get("reasoning_tokens") if o_det is not None else None
    )
    if reasoning is not None:
        out["reasoning"] = reasoning
    return out


class AnthropicUsageAccumulator:
    """Presence-monotonic Anthropic usage accumulator with total-input overflow check.

    Later non-``null`` values replace earlier dimensions (never ``max()``), while
    absent or ``null`` fields retain prior observations. Total ``input`` is the
    sum ``input_tokens + cache_read_input_tokens + cache_creation_input_tokens``
    and fails with ``invalid-usage`` if it exceeds ``2**53 - 1``.
    """

    def __init__(self) -> None:
        self.raw_input: int | None = None
        self.cache_read: int | None = None
        self.cache_write: int | None = None
        self.output: int | None = None
        self.reasoning: int | None = None

    def update(self, raw_usage: Any) -> dict[str, int] | None:
        """Ingest one ``message_start.message.usage`` or ``message_delta.usage`` object atomically."""
        if raw_usage is None:
            return None
        if not isinstance(raw_usage, dict):
            raise ModelError("invalid-usage")

        v_in = optional_safe_count(raw_usage.get("input_tokens"))
        v_cr = optional_safe_count(raw_usage.get("cache_read_input_tokens"))
        v_cw = optional_safe_count(raw_usage.get("cache_creation_input_tokens"))
        v_out = optional_safe_count(raw_usage.get("output_tokens"))
        out_details = raw_usage.get("output_tokens_details")
        v_think = (
            optional_safe_count(out_details.get("thinking_tokens"))
            if isinstance(out_details, dict)
            else None
        )

        saw_any = (
            v_in is not None
            or v_cr is not None
            or v_cw is not None
            or v_out is not None
            or v_think is not None
        )
        if not saw_any:
            return {}

        next_in = v_in if v_in is not None else self.raw_input
        next_cr = v_cr if v_cr is not None else self.cache_read
        next_cw = v_cw if v_cw is not None else self.cache_write
        next_out = v_out if v_out is not None else self.output
        next_think = v_think if v_think is not None else self.reasoning

        if next_in is not None or next_cr is not None or next_cw is not None:
            total_input = (next_in or 0) + (next_cr or 0) + (next_cw or 0)
            if total_input > MAX_SAFE_INT:
                raise ModelError("invalid-usage")

        self.raw_input = next_in
        self.cache_read = next_cr
        self.cache_write = next_cw
        self.output = next_out
        self.reasoning = next_think
        return self.snapshot()

    def snapshot(self) -> dict[str, int]:
        """Return the current five-dimension snapshot (empty dict if no counts observed)."""
        out: dict[str, int] = {}
        if (
            self.raw_input is not None
            or self.cache_read is not None
            or self.cache_write is not None
        ):
            total_input = (
                (self.raw_input or 0)
                + (self.cache_read or 0)
                + (self.cache_write or 0)
            )
            if total_input > MAX_SAFE_INT:
                raise ModelError("invalid-usage")
            out["input"] = total_input
        if self.cache_read is not None:
            out["cacheRead"] = self.cache_read
        if self.cache_write is not None:
            out["cacheWrite"] = self.cache_write
        if self.output is not None:
            out["output"] = self.output
        if self.reasoning is not None:
            out["reasoning"] = self.reasoning
        return out
