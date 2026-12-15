"""Shared L2 HTTP/SSE wire layer: transport opening, error envelopes, JSON framing, and SSE driver.

All three built-in protocol adapters (``chat_completions``, ``openai_responses``,
``anthropic_messages``) depend exclusively on this shared layer (plus ``sse`` and
``usage``) rather than cross-importing one another.
"""

import asyncio
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from contextlib import asynccontextmanager
import json
import math
import re
import time
from typing import Any, Protocol

from ..errors import ModelError, ServiceError, UpstreamRawError
from ..util.json_copy import sanitize_utf8, utf8_codepoint_prefix
from .proxy import ProxyConfig, apply_proxy_request_options
from .sse import (
    FRAME_LIMIT,
    SseEvent,
    SseFrameTooLargeError,
    SseInvalidUtf8Error,
    SseParser,
    SseStreamTooLargeError,
)
from .transport_diagnostics import (
    MAX_RAW_BODY_BYTES,
    MAX_RAW_HEADER_BYTES,
    MAX_UPSTREAM_MESSAGE_BYTES,
    format_raw_cause,
    incomplete_stream_details,
    invalid_stream_error,
    parse_retry_after_ms,
    transport_error,
    truncate_utf8_bytes,
)

STREAM_CHUNK: int = 8192
MAX_TOOL_CALLS: int = 64
MAX_SAFE_INT: int = 9_007_199_254_740_991  # 2**53 - 1

_MIB: int = 1024 * 1024
_SEMANTIC_FLOOR: int = _MIB
_SEMANTIC_CAP: int = 8 * _MIB
_TRANSPORT_FLOOR: int = 4 * _MIB
_TRANSPORT_CAP: int = 64 * _MIB

# A 2xx non-SSE body is classified from at most 64 KiB (+1 probe byte for truncation).
_NON_SSE_LIMIT: int = 64 * 1024
# A non-2xx HTTP error body is inspected within a 64 KiB window (+1 probe byte).
_NON_2XX_LIMIT: int = 64 * 1024

# Wire diagnostic token shape (no '/' allowed; matches cross-language TOKEN_SHAPE).
TOKEN_SHAPE = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$", re.ASCII)

# Direct ``stream`` has no catalog identity. ``_UNBOUND`` asks for the unique wire
# entry; an explicit entry, including ``None``, is never replaced by a wire search.
_UNBOUND = object()
_UNSET_RAW_JSON = object()

_REQUEST_ID_HEADERS: tuple[str, ...] = (
    "x-request-id",
    "request-id",
    "openai-request-id",
    "anthropic-request-id",
    "cf-ray",
)

_CONTEXT_OVERFLOW_CODES = frozenset((
    "context_length_exceeded",
    "context_overflow",
    "model_context_window_exceeded",
))

_OVERFLOW_HIGH_CONFIDENCE_PHRASES = (
    "context length exceeded",
    "maximum context length",
    "prompt is too long",
    "exceeds the context window",
    "exceeds context limit",
    "exceed context limit",
    "context window exceeded",
    "input is too long",
)

_OVERFLOW_GUARDED_PHRASES = (
    "too many tokens",
    "token limit exceeded",
    "request too large",
)

_OVERFLOW_SIZE_PHRASES = (
    "request exceeds the maximum size",
    "request size exceeds",
)

_OVERFLOW_SIZE_EVIDENCE_TOKENS = (
    "token",
    "context",
    "prompt",
)

_OVERFLOW_EXCLUSION_TOKENS = (
    "per minute",
    "tpm",
    "rpm",
    "daily",
    "quota",
    "max_tokens",
    "max_output_tokens",
    "max_completion_tokens",
)

_GENERIC_OVERFLOW_ERROR_TYPES = frozenset((
    "invalid_request_error",
    "invalid_request",
    "request_too_large",
    "bad_request",
    "api_error",
))

# Wire error token buckets (BYOK-only; zero Google gRPC status tokens).
# Order mirrors `_response_error`: context-overflow, 401/403, 429/concurrency, >=500, api_error.
_TOKEN_CLASSES = (
    (_CONTEXT_OVERFLOW_CODES, "context-overflow", False),
    (
        frozenset((
            "authentication_error",
            "permission_error",
            "invalid_api_key",
            "invalid_authentication",
            "permission_denied",
            "access_denied",
        )),
        "model-auth",
        False,
    ),
    (
        frozenset((
            "rate_limit_exceeded",
            "rate_limit_error",
            "rate_limit",
            "too_many_requests",
            "insufficient_quota",
            "concurrency_limit",
            "concurrency_limit_exceeded",
            "concurrency_exceeded",
            "too_many_concurrent_requests",
            "concurrent_requests",
            "request_concurrency_exceeded",
        )),
        "rate-limit",
        True,
    ),
    (
        frozenset((
            "server_error",
            "internal_error",
            "internal_server_error",
            "bad_gateway",
            "service_unavailable",
            "gateway_timeout",
            "upstream_error",
            "overloaded",
            "overloaded_error",
            "engine_overloaded",
        )),
        "transport",
        True,
    ),
    # Ambiguous upstream `api_error` stays non-retryable `model-error` with upstream.type.
    (frozenset(("api_error",)), "model-error", False),
)


class DecoderIncompleteStream(Exception):
    """Pure decoder signal that EOF (or premature ``[DONE]``) occurred before a terminal state."""


class DecoderStreamError(Exception):
    """Pure decoder signal carrying an upstream SSE error payload for wire classification."""

    def __init__(
        self,
        value: Any,
        *,
        is_flat_envelope: bool = False,
        upstream_fallback: str | None = None,
    ) -> None:
        super().__init__("decoder-stream-error")
        self.value = value
        self.is_flat_envelope = is_flat_envelope
        self.upstream_fallback = upstream_fallback


class StreamDecoder(Protocol):
    """Pure synchronous protocol state-machine decoder contract."""

    def push(self, event: SseEvent) -> Iterator[dict[str, Any]]:
        """Consume one SSE event and yield any incremental ``delta`` / ``usage`` events."""

    def finish(self) -> dict[str, Any]:
        """Validate terminal state at EOF and return the single final ``result`` event."""


def _reject_non_finite(token: str) -> Any:
    raise ValueError(f"non-finite JSON constant: {token}")


def _parse_finite_float(token: str) -> float:
    val = float(token)
    if not math.isfinite(val):
        raise ValueError(f"non-finite JSON float: {token}")
    return val


def _get_header_ci(headers: Any, name: str) -> str | None:
    """Read header ``name`` (expected ASCII lowercase) case-insensitively."""
    if headers is None:
        return None
    getter = getattr(headers, "get", None)
    if callable(getter):
        val = getter(name)
        if isinstance(val, str):
            return val
    if isinstance(headers, Mapping):
        for k, v in headers.items():
            if isinstance(k, str) and k.lower() == name and isinstance(v, str):
                return v
    return None


def _bounded_header(headers: Any, name: str) -> str | None:
    raw = _get_header_ci(headers, name)
    if raw is None:
        return None
    return truncate_utf8_bytes(raw, MAX_RAW_HEADER_BYTES)


def _extract_request_id(headers: Any) -> str | None:
    for header_name in _REQUEST_ID_HEADERS:
        val = _bounded_header(headers, header_name)
        if val is not None:
            return val
    return None


def extract_sse_response_meta(response: Any) -> tuple[int | None, str | None, str | None]:
    """Extract bounded ``(http_status, content_type, request_id)`` from an HTTP SSE response."""
    status = getattr(response, "status", None)
    http_status = status if type(status) is int else None
    headers = getattr(response, "headers", None)
    return (
        http_status,
        _bounded_header(headers, "content-type"),
        _extract_request_id(headers),
    )


def _try_parse_strict_json(text: str) -> tuple[bool, Any]:
    try:
        parsed = json.loads(
            text,
            parse_constant=_reject_non_finite,
            parse_float=_parse_finite_float,
        )
    except (json.JSONDecodeError, ValueError, RecursionError):
        return False, None
    return True, parsed


def _build_raw_from_text(
    raw_text: str,
    *,
    http_status: int | None = None,
    content_type: str | None = None,
    retry_after: str | None = None,
    request_id: str | None = None,
    parsed_json: Any = _UNSET_RAW_JSON,
) -> UpstreamRawError:
    clean = sanitize_utf8(raw_text)
    encoded = clean.encode("utf-8")
    if len(encoded) > MAX_RAW_BODY_BYTES:
        truncated = True
        body: str | None = utf8_codepoint_prefix(clean, MAX_RAW_BODY_BYTES) or None
    else:
        truncated = False
        body = clean if clean else None

    if truncated:
        json_val: Any = None
    elif parsed_json is _UNSET_RAW_JSON:
        if body is not None:
            ok, parsed = _try_parse_strict_json(body)
            json_val = parsed if ok else None
        else:
            json_val = None
    else:
        json_val = parsed_json

    return UpstreamRawError(
        http_status=http_status,
        content_type=content_type,
        retry_after=retry_after,
        request_id=request_id,
        body=body,
        truncated=truncated,
        json=json_val,
    )


def _build_raw_from_bytes(
    http_status: int | None,
    sample: bytes,
    truncated: bool,
    *,
    content_type: str | None = None,
    retry_after: str | None = None,
    request_id: str | None = None,
    parsed_json: Any = _UNSET_RAW_JSON,
) -> UpstreamRawError:
    body = _valid_utf8_prefix(sample)
    if truncated:
        json_val: Any = None
    elif parsed_json is _UNSET_RAW_JSON:
        if body is not None:
            ok, parsed = _try_parse_strict_json(body)
            json_val = parsed if ok else None
        else:
            json_val = None
    else:
        json_val = parsed_json
    return UpstreamRawError(
        http_status=http_status,
        content_type=content_type,
        retry_after=retry_after,
        request_id=request_id,
        body=body,
        truncated=bool(truncated),
        json=json_val,
    )


def parse_json_object_frame(raw_text: str) -> dict[str, Any]:
    """Parse strict finite RFC 8259 JSON and require a top-level JSON object."""
    try:
        parsed = json.loads(
            raw_text,
            parse_constant=_reject_non_finite,
            parse_float=_parse_finite_float,
        )
    except (json.JSONDecodeError, ValueError, RecursionError):
        raise invalid_stream_error(
            "malformed-json",
            raw=_build_raw_from_text(raw_text, http_status=200, parsed_json=None),
        ) from None
    if not isinstance(parsed, dict):
        raise invalid_stream_error(
            "non-object-frame",
            raw=_build_raw_from_text(raw_text, http_status=200, parsed_json=parsed),
        )
    return parsed


def safe_non_negative_int(value: Any) -> int | None:
    """Parse a finite non-negative safe integer (accepting whole floats like ``0.0``, rejecting ``bool``)."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if 0 <= value <= MAX_SAFE_INT else None
    if isinstance(value, float):
        if (
            math.isfinite(value)
            and 0 <= value <= MAX_SAFE_INT
            and value == math.floor(value)
        ):
            return int(value)
    return None


def merge_tool_identity(existing: str, incoming: Any) -> str:
    """Idempotently merge a tool identity field (``id``/``itemId``/``callId``/``name``).

    - Absent, ``None``, or empty ``incoming`` keeps ``existing``.
    - Empty ``existing`` adopts ``incoming``.
    - Equal ``existing == incoming`` is an idempotent no-op (never concatenates).
    - Conflicting non-empty values raise ``invalid_stream_error("conflicting-tool-identity")``.
    """
    if incoming is None or incoming == "":
        return existing
    if not isinstance(incoming, str):
        raise invalid_stream_error("invalid-tool-call")
    if not existing:
        return incoming
    if existing == incoming:
        return existing
    raise invalid_stream_error("conflicting-tool-identity")


def _declared_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def _wire_name(model: dict[str, Any]) -> str | None:
    """The name this entry sends, or its id when no wire name is declared."""
    name = model.get("wireModelId")
    if isinstance(name, str) and name:
        return name
    name = model.get("id")
    if isinstance(name, str) and name:
        return name
    return None


def _unique_wire_entry(provider: dict[str, Any], wire: Any) -> dict[str, Any] | None:
    """The only catalog entry that sends ``wire``; multiple matches raise ``invalid-model``."""
    if not isinstance(provider, dict) or not isinstance(wire, str):
        return None
    models = provider.get("models")
    if not isinstance(models, list):
        return None
    found = None
    for model in models:
        if not isinstance(model, dict) or _wire_name(model) != wire:
            continue
        if found is not None:
            raise ServiceError("invalid-model")
        found = model
    return found


def _stream_limits(
    provider: dict[str, Any],
    payload: dict[str, Any],
    entry: Any = _UNBOUND,
) -> tuple[int, int]:
    """Return ``(semantic_limit, transport_limit)`` bytes for one streaming request."""
    if entry is _UNBOUND:
        model = _unique_wire_entry(provider, payload.get("model")) or {}
    elif isinstance(entry, dict):
        model = entry
    else:
        model = {}
    max_output = model.get("maxOutputTokens")
    if not _declared_int(max_output):
        max_output = payload.get("maxOutputTokens")
    context = model.get("contextTokens")
    if _declared_int(max_output) and _declared_int(context):
        tokens = min(max_output, context)
    elif _declared_int(max_output):
        tokens = max_output
    elif _declared_int(context):
        tokens = context
    else:
        tokens = 0
    semantic = min(_SEMANTIC_CAP, max(_SEMANTIC_FLOOR, tokens * 4))
    override = model.get("streamByteLimit")
    if _declared_int(override):
        transport = override
    else:
        transport = min(_TRANSPORT_CAP, max(_TRANSPORT_FLOOR, semantic * 8))
    return semantic, transport


def _add_semantic(total: int, value: str, limit: int) -> int:
    """Count UTF-8 bytes of semantic content entering the response, or raise ``model-output-too-large``."""
    total += len(value.encode("utf-8"))
    if total > limit:
        raise ModelError("model-output-too-large")
    return total


def _incomplete_stream_error(
    started: float,
    nbytes: int | None = None,
    *,
    raw: UpstreamRawError | None = None,
) -> ModelError:
    return ModelError(
        "incomplete-stream",
        True,
        details=incomplete_stream_details(started, nbytes),
        raw=raw,
    )


def _is_sse_content_type(raw_header: str) -> bool:
    """Strict Content-Type MIME essence check (before optional ``;params``) for ``text/event-stream``."""
    return raw_header.split(";", 1)[0].strip().lower() == "text/event-stream"


def _is_json_content_type(raw_header: str) -> bool:
    """Content-Type MIME essence check (before optional ``;params``) for ``application/json`` or ``*+json``."""
    essence = raw_header.split(";", 1)[0].strip().lower()
    return essence == "application/json" or essence.endswith("+json")


def extract_error_object(
    body: Any,
    allow_flat_fallback: bool,
) -> tuple[dict[str, Any], bool] | None:
    """Extract an error payload object from a parsed JSON object (zero Gemini array-body support).

    Returns ``(error_obj, is_flat_envelope)`` or ``None``:
    1. ``body.error`` is a JSON object -> ``(body.error, False)``
    2. ``body.error`` is a non-empty list whose first item is a JSON object -> ``(body.error[0], False)``
    3. ``body.errors`` is a non-empty list whose first item is a JSON object (Cloudflare/aggregator) -> ``(body.errors[0], False)``
    4. ``body.type == "error"`` -> ``(body, True)``
    5. Only when ``allow_flat_fallback`` is ``True`` (non-2xx HTTP) -> ``(body, False)``
    """
    if not isinstance(body, dict):
        return None
    err = body.get("error")
    if isinstance(err, dict):
        return err, False
    if isinstance(err, list) and err and isinstance(err[0], dict):
        return err[0], False
    errs = body.get("errors")
    if isinstance(errs, list) and errs and isinstance(errs[0], dict):
        return errs[0], False
    if body.get("type") == "error":
        return body, True
    if allow_flat_fallback:
        return body, False
    return None


def has_sse_error_frame(raw: dict[str, Any]) -> tuple[Any, bool] | None:
    """Detect whether an SSE JSON object frame represents an upstream error.

    - Matches ``extract_error_object(raw, allow_flat_fallback=False)`` first.
    - Otherwise, if ``raw["error"]`` is present and non-falsy (excluding ``None``,
      ``False``, ``0``, ``0.0``, ``""`` — while preserving ``'text'``, ``[]``,
      ``42``, ``True``), returns ``(raw["error"], False)``.
    - ``raw["error"]`` in ``(None, False, 0, "")`` and ``raw["errors"]`` in ``(None, [])``
      return ``None`` so normal decoding continues.
    """
    extracted = extract_error_object(raw, allow_flat_fallback=False)
    if extracted is not None:
        return extracted
    if "error" in raw:
        val = raw["error"]
        is_falsy_scalar = (
            val is None
            or val is False
            or val == ""
            or (isinstance(val, (int, float)) and not isinstance(val, bool) and val == 0)
        )
        if not is_falsy_scalar:
            return val, False
    return None


def _status_number(value: Any) -> int | None:
    """An HTTP status carried in ``error.code``, rejecting bools and non-ASCII/oversized strings."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int) and 100 <= value <= 599:
        return value
    if isinstance(value, str) and value.isascii() and value.isdigit():
        stripped = value.lstrip("0")
        if len(stripped) == 3:
            number = int(stripped)
            if 100 <= number <= 599:
                return number
    return None


def _token_class(
    error: dict[str, Any],
    *,
    is_flat_envelope: bool = False,
) -> tuple[str, bool] | None:
    """Classify ``[code, error_type, type]`` against ``_TOKEN_CLASSES``.

    When ``is_flat_envelope`` is ``True``, the outer literal ``type == "error"``
    marker is skipped so it can never mask a concrete ``code`` / ``error_type``.
    """
    raw_type = error.get("type")
    values = (
        error.get("code"),
        error.get("error_type"),
        None if (is_flat_envelope and raw_type == "error") else raw_type,
    )
    for tokens, code, retryable in _TOKEN_CLASSES:
        for value in values:
            if isinstance(value, str) and value in tokens:
                return code, retryable
    return None


def _embedded_status(error: dict[str, Any]) -> int | None:
    embedded = _status_number(error.get("code"))
    if embedded in (401, 403, 429) or (embedded is not None and embedded >= 500):
        return embedded
    return None


def _is_non_numeric_token(value: Any) -> bool:
    return (
        isinstance(value, str)
        and not (value.isascii() and value.isdigit())
        and TOKEN_SHAPE.fullmatch(value) is not None
    )


def _extract_upstream(
    error: dict[str, Any],
    *,
    is_flat_envelope: bool = False,
) -> dict[str, str] | None:
    """Extract bounded ``upstream.{type?, code?, message?}`` from a parsed JSON error object.

    Field precedence for ``type`` is strictly separated from ``_token_class``:
    - ``not is_flat_envelope``: ``type`` -> ``error_type``.
    - ``is_flat_envelope`` (``{"type":"error", ...}``): skips outer ``"error"``,
      checks ``error_type`` -> non-all-digit string ``code``.
    ``code`` copies a non-all-digit ``TOKEN_SHAPE`` string ``error.get("code")``
    when distinct from ``type``. ``message`` reads trimmed non-empty ``message``
    falling back to ``detail``, truncated at a UTF-8 codepoint boundary to
    ``<= MAX_UPSTREAM_MESSAGE_BYTES`` with zero SDK-side redaction.
    """
    utype: str | None = None
    if not is_flat_envelope:
        for token in (error.get("type"), error.get("error_type")):
            if isinstance(token, str) and TOKEN_SHAPE.fullmatch(token) is not None:
                utype = token
                break
    else:
        et = error.get("error_type")
        if isinstance(et, str) and et != "error" and TOKEN_SHAPE.fullmatch(et) is not None:
            utype = et
        else:
            raw_code_t = error.get("code")
            if _is_non_numeric_token(raw_code_t):
                utype = raw_code_t

    ucode: str | None = None
    raw_code = error.get("code")
    if _is_non_numeric_token(raw_code) and raw_code != utype:
        ucode = raw_code

    umsg: str | None = None
    for field in ("message", "detail"):
        raw_msg = error.get(field)
        if isinstance(raw_msg, str):
            bounded = truncate_utf8_bytes(raw_msg, MAX_UPSTREAM_MESSAGE_BYTES)
            if bounded is not None:
                umsg = bounded
                break

    up: dict[str, str] = {}
    if utype is not None:
        up["type"] = utype
    if ucode is not None:
        up["code"] = ucode
    if umsg is not None:
        up["message"] = umsg
    return up if up else None


def _valid_utf8_prefix(sample: bytes) -> str | None:
    """Decode the longest valid UTF-8 prefix of ``sample``, or ``None`` if empty."""
    if not sample:
        return None
    try:
        text = sample.decode("utf-8")
    except UnicodeDecodeError as exc:
        if exc.start <= 0:
            return None
        text = sample[: exc.start].decode("utf-8")
    return text if text else None


def _plain_text_upstream(raw_text: str | None) -> dict[str, str] | None:
    """Extract bounded ``upstream.message`` from a non-JSON non-HTML error body."""
    if not isinstance(raw_text, str):
        return None
    trimmed = raw_text.strip()
    if not trimmed:
        return None
    p9 = trimmed[:9]
    p5 = trimmed[:5]
    if (p9.isascii() and p9.lower() == "<!doctype") or (p5.isascii() and p5.lower() == "<html"):
        return None
    bounded = truncate_utf8_bytes(trimmed, MAX_UPSTREAM_MESSAGE_BYTES)
    return {"message": bounded} if bounded is not None else None


def _error_details(
    *,
    status: int | None = None,
    retry_after_ms: int | None = None,
    upstream: dict[str, str] | None = None,
) -> dict[str, Any] | None:
    details: dict[str, Any] = {}
    if status is not None:
        details["status"] = status
    if retry_after_ms is not None:
        details["retryAfterMs"] = retry_after_ms
    if upstream:
        details["upstream"] = dict(upstream)
    return details if details else None


def _response_error(status: int, code: str | None = None) -> ModelError:
    if status == 407:
        return ModelError("invalid-request")
    if code in _CONTEXT_OVERFLOW_CODES:
        return ModelError("context-overflow")
    if status in (401, 403):
        return ModelError("model-auth")
    if status == 429:
        return ModelError("rate-limit", True)
    if status >= 500:
        return ModelError("transport", True)
    return ModelError("invalid-request")


def _message_indicates_context_overflow(message: Any) -> bool:
    """In-memory ASCII phrase classifier for upstream context-overflow errors."""
    if not isinstance(message, str) or not message:
        return False
    lower = message.lower()
    if any(excl in lower for excl in _OVERFLOW_EXCLUSION_TOKENS):
        return False
    for phrase in _OVERFLOW_HIGH_CONFIDENCE_PHRASES:
        if phrase in lower:
            return True
    if " tokens >" in lower and ("maximum" in lower or "limit" in lower):
        return True
    if any(phrase in lower for phrase in _OVERFLOW_GUARDED_PHRASES):
        return True
    if any(phrase in lower for phrase in _OVERFLOW_SIZE_PHRASES):
        if any(ev in lower for ev in _OVERFLOW_SIZE_EVIDENCE_TOKENS):
            return True
    return False


def _error_object_is_context_overflow(
    err_obj: dict[str, Any],
    *,
    is_flat_envelope: bool = False,
) -> bool:
    """Return True iff ``err_obj`` represents a context-overflow (never overriding rate-limit/auth/transport)."""
    placed = _token_class(err_obj, is_flat_envelope=is_flat_envelope)
    if placed is not None:
        if placed[0] == "context-overflow":
            return True
        if placed[0] != "model-error":
            return False
    raw_type = err_obj.get("type")
    eff_type = None if (is_flat_envelope and raw_type == "error") else raw_type
    for tok in (err_obj.get("code"), err_obj.get("error_type"), eff_type):
        if isinstance(tok, str) and tok:
            if tok.isascii() and tok.isdigit():
                num = _status_number(tok)
                if num not in (400, 413):
                    return False
                continue
            if not tok.isascii() or tok.lower() not in _GENERIC_OVERFLOW_ERROR_TYPES:
                return False
        elif isinstance(tok, (int, float)) and not isinstance(tok, bool):
            if tok not in (400, 413):
                return False
    return _message_indicates_context_overflow(err_obj.get("message"))


def _non_2xx_error(
    status: int,
    err_obj: dict[str, Any] | None,
    code: str | None,
    started: float,
    parsed_retry_after: int | None,
    *,
    is_flat_envelope: bool = False,
    raw_text: str | None = None,
    raw: UpstreamRawError | None = None,
) -> ModelError:
    """Classify a real non-2xx HTTP response once with bounded diagnostics and ``Retry-After``."""
    # Forward proxy 407 is always non-retryable invalid-request with zero details and zero body read.
    if status == 407:
        return ModelError("invalid-request", raw=UpstreamRawError(http_status=407))
    upstream = (
        _extract_upstream(err_obj, is_flat_envelope=is_flat_envelope)
        if isinstance(err_obj, dict)
        else _plain_text_upstream(raw_text)
    )
    overflow_status = status if status in (400, 413) else None
    candidates: list[Any] = [code]
    if isinstance(err_obj, dict):
        raw_type = err_obj.get("type")
        candidates.extend((
            err_obj.get("code"),
            err_obj.get("error_type"),
            None if (is_flat_envelope and raw_type == "error") else raw_type,
        ))
    for cand in candidates:
        if isinstance(cand, str) and cand in _CONTEXT_OVERFLOW_CODES:
            # Context-overflow override MUST attach neither retryAfterMs nor details.transport.
            return ModelError(
                "context-overflow",
                False,
                details=_error_details(status=overflow_status, upstream=upstream),
                raw=raw,
            )
    if status in (400, 413):
        if isinstance(err_obj, dict) and _error_object_is_context_overflow(
            err_obj, is_flat_envelope=is_flat_envelope
        ):
            return ModelError(
                "context-overflow",
                False,
                details=_error_details(status=status, upstream=upstream),
                raw=raw,
            )
        if err_obj is None and upstream is not None and raw_text is not None and _message_indicates_context_overflow(raw_text):
            return ModelError(
                "context-overflow",
                False,
                details=_error_details(status=status, upstream=upstream),
                raw=raw,
            )
    if status in (401, 403):
        return ModelError(
            "model-auth",
            False,
            details=_error_details(status=status, upstream=upstream),
            raw=raw,
        )
    if status == 429:
        ra = parsed_retry_after if parsed_retry_after is not None else 0
        return ModelError(
            "rate-limit",
            True,
            ra,
            details=_error_details(
                status=429,
                retry_after_ms=parsed_retry_after,
                upstream=upstream,
            ),
            raw=raw,
        )
    if status >= 500:
        ra = (
            parsed_retry_after
            if (status in (503, 529) and parsed_retry_after is not None)
            else 0
        )
        return transport_error(
            "http-response-5xx",
            started,
            {"status": status},
            retry_after_ms=ra,
            upstream=upstream,
            raw=raw,
        )
    eff_status = status if 400 <= status <= 499 else None
    return ModelError(
        "invalid-request",
        False,
        details=_error_details(status=eff_status, upstream=upstream),
        raw=raw,
    )


def _from_error_object(
    status: int,
    error: dict[str, Any],
    started: float,
    nbytes: int,
    *,
    is_flat_envelope: bool = False,
    raw: UpstreamRawError | None = None,
) -> ModelError:
    """Map a parsed error object from a 2xx non-SSE response with the wire token table."""
    upstream = _extract_upstream(error, is_flat_envelope=is_flat_envelope)
    if _error_object_is_context_overflow(error, is_flat_envelope=is_flat_envelope):
        return ModelError(
            "context-overflow",
            False,
            details=_error_details(upstream=upstream),
            raw=raw,
        )
    placed = _token_class(error, is_flat_envelope=is_flat_envelope)
    if placed is not None:
        code, retryable = placed
        if code == "transport":
            return transport_error(
                "non-sse-error-token",
                started,
                {"bytes": nbytes},
                upstream=upstream,
                raw=raw,
            )
        return ModelError(code, retryable, details=_error_details(upstream=upstream), raw=raw)
    embedded = _embedded_status(error)
    if embedded is not None:
        failure = _response_error(embedded, None)
        if failure.code == "transport":
            return transport_error(
                "non-sse-embedded-status",
                started,
                {"bytes": nbytes, "status": embedded},
                upstream=upstream,
                raw=raw,
            )
        return ModelError(
            failure.code,
            failure.retryable,
            details=_error_details(status=embedded, upstream=upstream),
            raw=raw,
        )
    failure = _response_error(status, None)
    return ModelError(
        failure.code,
        failure.retryable,
        details=_error_details(upstream=upstream),
        raw=raw,
    )


def _stream_error(
    value: Any,
    started: float,
    nbytes: int,
    *,
    is_flat_envelope: bool = False,
    raw: UpstreamRawError | None = None,
) -> ModelError:
    """Classify one SSE stream frame's error value."""
    if not isinstance(value, dict):
        return ModelError("model-error", raw=raw)
    upstream = _extract_upstream(value, is_flat_envelope=is_flat_envelope)
    if _error_object_is_context_overflow(value, is_flat_envelope=is_flat_envelope):
        return ModelError(
            "context-overflow",
            False,
            details=_error_details(upstream=upstream),
            raw=raw,
        )
    placed = _token_class(value, is_flat_envelope=is_flat_envelope)
    if placed is None:
        embedded = _embedded_status(value)
        if embedded is not None:
            failure = _response_error(embedded, None)
            if failure.code == "transport":
                return transport_error(
                    "sse-embedded-status",
                    started,
                    {"bytes": nbytes, "status": embedded},
                    upstream=upstream,
                    raw=raw,
                )
            return ModelError(
                failure.code,
                failure.retryable,
                details=_error_details(status=embedded, upstream=upstream),
                raw=raw,
            )
        raw_type = value.get("type")
        type_candidate = None if (is_flat_envelope and raw_type == "error") else raw_type
        if any(
            isinstance(cand, str) and cand == "provider_protocol_error"
            for cand in (value.get("code"), value.get("error_type"), type_candidate)
        ):
            return transport_error(
                "sse-error-token",
                started,
                {"bytes": nbytes},
                upstream=upstream,
                raw=raw,
            )
        return ModelError(
            "model-error",
            False,
            details=_error_details(upstream=upstream),
            raw=raw,
        )
    code, retryable = placed
    if code == "transport":
        return transport_error(
            "sse-error-token",
            started,
            {"bytes": nbytes},
            upstream=upstream,
            raw=raw,
        )
    return ModelError(code, retryable, details=_error_details(upstream=upstream), raw=raw)


def _bounded_text(sample: bytes, truncated: bool) -> str | None:
    data = sample[:_NON_SSE_LIMIT]
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError as exc:
        if not truncated or exc.start < len(data) - 3:
            return None
        try:
            return data[: exc.start].decode("utf-8")
        except UnicodeDecodeError:
            return None


def _diagnostic_code(parsed: Any) -> str | None:
    if not isinstance(parsed, dict):
        return None
    candidates: list[Any] = []
    error = parsed.get("error")
    if isinstance(error, str):
        candidates.append(error)
    candidates.append(parsed.get("code"))
    for item in candidates:
        if isinstance(item, str) and TOKEN_SHAPE.fullmatch(item) is not None:
            return item
    return None


def _invalid_stream_seen(
    status: int,
    parsed: Any,
    *,
    raw: UpstreamRawError | None = None,
) -> ModelError:
    details: dict[str, Any] = {"status": status}
    code = _diagnostic_code(parsed)
    if code is not None:
        details["code"] = code
    return ModelError("invalid-stream", details=details, raw=raw)


def _non_sse_error(
    status: int,
    sample: bytes,
    truncated: bool,
    started: float,
    nbytes: int,
    *,
    raw: UpstreamRawError | None = None,
) -> ModelError:
    """Classify a 2xx body that is not ``text/event-stream`` (byte-0 ``{`` + 64 KiB cap)."""
    eff_raw = (
        raw
        if raw is not None
        else _build_raw_from_bytes(status, sample, truncated)
    )
    parsed: Any = None
    if sample[:1] == b"{":
        text = _bounded_text(sample, truncated)
        if text is not None:
            try:
                parsed, _end = json.JSONDecoder(
                    parse_constant=_reject_non_finite,
                    parse_float=_parse_finite_float,
                ).raw_decode(text)
            except (json.JSONDecodeError, ValueError, RecursionError):
                parsed = None
    extracted = extract_error_object(parsed, allow_flat_fallback=False)
    if extracted is not None:
        err_obj, is_flat = extracted
        return _from_error_object(
            status,
            err_obj,
            started,
            nbytes,
            is_flat_envelope=is_flat,
            raw=eff_raw,
        )
    return _invalid_stream_seen(status, parsed, raw=eff_raw)


async def _read_bounded_body(stream: Any, limit: int) -> tuple[bytes, bool, int]:
    """Accumulate reads up to ``limit + 1`` bytes across TCP packet boundaries."""
    sample = bytearray()
    while len(sample) <= limit:
        chunk = await stream.read(limit + 1 - len(sample))
        if not chunk:
            break
        sample += chunk
    nbytes = len(sample)
    truncated = nbytes > limit
    del sample[limit:]
    return bytes(sample), truncated, nbytes


async def _read_non_sse_body(stream: Any) -> tuple[bytes, bool, int]:
    return await _read_bounded_body(stream, _NON_SSE_LIMIT)


@asynccontextmanager
async def open_sse_response(
    *,
    owner: Any,
    proxy: ProxyConfig,
    url: str,
    headers: dict[str, str],
    encoded_body: bytes,
    aiohttp_details: dict[str, str],
) -> AsyncIterator[tuple[Any, float, list[int | None]]]:
    """Open an HTTP POST SSE response via ``aiohttp`` with uniform error classification.

    Handles lazy ``aiohttp`` import, ``trust_env=False``, ``allow_redirects=False``,
    proxy option injection, fast-return HTTP 407, ``Retry-After`` on 429/503/529,
    bounded 64 KiB non-2xx error body parsing (never falling back truncated or
    malformed JSON to plain text), strict SSE Content-Type enforcement
    with 64 KiB 2xx non-SSE diagnostics, and single-attribution ``send-exception``
    / ``stream-read-exception`` wrapping.
    """
    try:
        import aiohttp
    except ImportError:
        raise ModelError(
            "unsupported-capability",
            details=dict(aiohttp_details),
        ) from None

    started = time.monotonic()
    phase = "send"
    stream_bytes_box: list[int | None] = [None]
    resp_http_status: int | None = None
    resp_content_type: str | None = None
    resp_retry_after_2xx: str | None = None
    resp_request_id: str | None = None
    try:
        post_kwargs: dict[str, Any] = {
            "data": encoded_body,
            "headers": headers,
            "allow_redirects": False,
        }
        apply_proxy_request_options(proxy, url, headers, post_kwargs)
        if owner._session is None:
            owner._session = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(limit=0),
                timeout=aiohttp.ClientTimeout(total=None),
                cookie_jar=aiohttp.DummyCookieJar(),
                trust_env=False,
            )
        async with owner._session.post(url, **post_kwargs) as response:
            phase = "response"
            if response.status < 200 or response.status >= 300:
                if response.status == 407:
                    raise ModelError("invalid-request", raw=UpstreamRawError(http_status=407))
                resp_http_status = response.status
                resp_content_type = _bounded_header(response.headers, "content-type")
                resp_retry_after = _bounded_header(response.headers, "retry-after")
                resp_request_id = _extract_request_id(response.headers)
                parsed_retry_after = (
                    parse_retry_after_ms(response.headers.get("retry-after"))
                    if response.status in (429, 503, 529)
                    else None
                )
                err_obj: dict[str, Any] | None = None
                code: str | None = None
                is_flat = False
                raw_text: str | None = None
                raw_body: str | None = None
                raw_truncated = False
                raw_json: Any = None
                raw_read_cause: str | None = None
                try:
                    if response.content is not None:
                        sample, truncated, _n = await _read_bounded_body(
                            response.content, _NON_2XX_LIMIT
                        )
                        raw_truncated = truncated
                        decoded = _valid_utf8_prefix(sample)
                        raw_body = decoded
                        ct = response.headers.get("content-type", "")
                        trimmed_decoded = decoded.lstrip("\ufeff").strip() if decoded else ""
                        is_json_like = _is_json_content_type(ct) or (
                            bool(trimmed_decoded) and trimmed_decoded[0] in ("{", "[")
                        )
                        is_html_like = (
                            (
                                len(trimmed_decoded) >= 9
                                and trimmed_decoded[:9].isascii()
                                and trimmed_decoded[:9].lower() == "<!doctype"
                            )
                            or (
                                len(trimmed_decoded) >= 5
                                and trimmed_decoded[:5].isascii()
                                and trimmed_decoded[:5].lower() == "<html"
                            )
                        )
                        parsed_ok = False
                        if not truncated:
                            try:
                                parsed_err = json.loads(
                                    sample.decode("utf-8"),
                                    parse_constant=_reject_non_finite,
                                    parse_float=_parse_finite_float,
                                )
                            except (
                                UnicodeDecodeError,
                                json.JSONDecodeError,
                                ValueError,
                                RecursionError,
                            ):
                                parsed_err = None
                            else:
                                parsed_ok = True
                                raw_json = parsed_err
                                extracted = extract_error_object(
                                    parsed_err, allow_flat_fallback=True
                                )
                                if extracted is not None:
                                    err_obj, is_flat = extracted
                                    raw_type = err_obj.get("type")
                                    raw_code = (
                                        err_obj.get("code")
                                        or err_obj.get("error_type")
                                        or (
                                            None
                                            if (is_flat and raw_type == "error")
                                            else raw_type
                                        )
                                    )
                                    if isinstance(raw_code, str):
                                        code = raw_code
                        if not parsed_ok and not is_json_like and not is_html_like and decoded:
                            raw_text = decoded
                except Exception as read_exc:
                    raw_read_cause = format_raw_cause(read_exc)
                non_2xx_raw = UpstreamRawError(
                    http_status=response.status,
                    content_type=resp_content_type,
                    retry_after=resp_retry_after,
                    request_id=resp_request_id,
                    body=raw_body,
                    truncated=raw_truncated,
                    json=raw_json,
                    cause=raw_read_cause,
                )
                raise _non_2xx_error(
                    response.status,
                    err_obj,
                    code,
                    started,
                    parsed_retry_after,
                    is_flat_envelope=is_flat,
                    raw_text=raw_text,
                    raw=non_2xx_raw,
                )

            resp_http_status = response.status
            resp_content_type = _bounded_header(response.headers, "content-type")
            resp_retry_after_2xx = _bounded_header(response.headers, "retry-after")
            resp_request_id = _extract_request_id(response.headers)

            if not _is_sse_content_type(response.headers.get("content-type", "")):
                if response.content is None:
                    raise invalid_stream_error(
                        "missing-response-body",
                        raw=UpstreamRawError(
                            http_status=response.status,
                            content_type=resp_content_type,
                            retry_after=resp_retry_after_2xx,
                            request_id=resp_request_id,
                        ),
                    )
                sample, truncated, nbytes = await _read_non_sse_body(response.content)
                non_sse_raw = _build_raw_from_bytes(
                    response.status,
                    sample,
                    truncated,
                    content_type=resp_content_type,
                    retry_after=resp_retry_after_2xx,
                    request_id=resp_request_id,
                )
                raise _non_sse_error(
                    response.status,
                    sample,
                    truncated,
                    started,
                    nbytes,
                    raw=non_sse_raw,
                )

            if response.content is None:
                raise invalid_stream_error(
                    "missing-response-body",
                    raw=UpstreamRawError(
                        http_status=response.status,
                        content_type=resp_content_type,
                        request_id=resp_request_id,
                    ),
                )

            stream_bytes_box[0] = 0
            yield response, started, stream_bytes_box
    except asyncio.CancelledError:
        raise
    except ModelError:
        raise
    except Exception as exc:
        cause = format_raw_cause(exc)
        if phase == "send":
            raise transport_error(
                "send-exception",
                started,
                raw=UpstreamRawError(cause=cause),
            ) from None
        sb = stream_bytes_box[0]
        extra = None if sb is None else {"bytes": sb}
        raise transport_error(
            "stream-read-exception",
            started,
            extra,
            raw=UpstreamRawError(
                http_status=resp_http_status,
                content_type=resp_content_type,
                retry_after=resp_retry_after_2xx,
                request_id=resp_request_id,
                cause=cause,
            ),
        ) from None


def _translate_stream_error(
    err: DecoderStreamError,
    started: float,
    total_bytes: int,
    *,
    raw: UpstreamRawError | None = None,
) -> ModelError:
    if err.value is None and err.upstream_fallback is not None:
        return ModelError(
            "model-error",
            False,
            details={"upstream": {"type": err.upstream_fallback}},
            raw=raw,
        )
    return _stream_error(
        err.value,
        started,
        total_bytes,
        is_flat_envelope=err.is_flat_envelope,
        raw=raw,
    )


def _enrich_sse_model_error(
    exc: ModelError,
    raw_data: str,
    *,
    http_status: int,
    content_type: str | None,
    request_id: str | None,
) -> ModelError:
    if exc.raw is None:
        exc.raw = _build_raw_from_text(
            raw_data,
            http_status=http_status,
            content_type=content_type,
            request_id=request_id,
        )
    else:
        exc.raw = UpstreamRawError(
            http_status=http_status if exc.raw.http_status is None or exc.raw.http_status == 200 else exc.raw.http_status,
            content_type=exc.raw.content_type if exc.raw.content_type is not None else content_type,
            retry_after=exc.raw.retry_after,
            request_id=exc.raw.request_id if exc.raw.request_id is not None else request_id,
            body=exc.raw.body,
            truncated=exc.raw.truncated,
            json=exc.raw.json,
            cause=exc.raw.cause,
        )
    return exc


async def run_sse_stream(
    byte_chunks: AsyncIterator[bytes],
    decoder: StreamDecoder,
    *,
    stream_limit: int,
    started: float,
    frame_limit: int = FRAME_LIMIT,
    on_bytes: Callable[[int], None] | None = None,
    http_status: int | None = None,
    content_type: str | None = None,
    request_id: str | None = None,
) -> AsyncIterator[dict[str, Any]]:
    """Drive ``SseParser`` + a pure ``StreamDecoder`` over bounded 8 KiB sub-chunks until EOF."""
    parser = SseParser(stream_limit=stream_limit, frame_limit=frame_limit)
    eff_status = 200 if http_status is None else http_status

    def _stream_meta_raw(*, cause: str | None = None) -> UpstreamRawError:
        return UpstreamRawError(
            http_status=eff_status,
            content_type=content_type,
            request_id=request_id,
            cause=cause,
        )

    def _emit_events(sse_events: list[SseEvent]) -> Iterator[dict[str, Any]]:
        for sse_ev in sse_events:
            try:
                for out_ev in decoder.push(sse_ev):
                    yield out_ev
            except DecoderIncompleteStream:
                raise _incomplete_stream_error(
                    started, parser.total_bytes, raw=_stream_meta_raw()
                ) from None
            except DecoderStreamError as err:
                frame_raw = _build_raw_from_text(
                    sse_ev.data,
                    http_status=eff_status,
                    content_type=content_type,
                    request_id=request_id,
                )
                raise _translate_stream_error(
                    err, started, parser.total_bytes, raw=frame_raw
                ) from None
            except ModelError as exc:
                raise _enrich_sse_model_error(
                    exc,
                    sse_ev.data,
                    http_status=eff_status,
                    content_type=content_type,
                    request_id=request_id,
                )

    async for raw_chunk in byte_chunks:
        if not raw_chunk:
            continue
        # Feed bounded STREAM_CHUNK sub-chunks so leading valid events (e.g. usage)
        # are consumed before trailing out-of-bounds bytes trigger limit errors.
        mv = memoryview(raw_chunk)
        for offset in range(0, len(mv), STREAM_CHUNK):
            piece = bytes(mv[offset : offset + STREAM_CHUNK])
            try:
                events = parser.push(piece)
            except (SseStreamTooLargeError, SseFrameTooLargeError):
                if on_bytes is not None:
                    on_bytes(parser.total_bytes)
                raise ModelError("model-stream-too-large", raw=_stream_meta_raw()) from None
            except SseInvalidUtf8Error as exc:
                if on_bytes is not None:
                    on_bytes(parser.total_bytes)
                raise transport_error(
                    "stream-read-exception",
                    started,
                    {"bytes": parser.total_bytes},
                    raw=_stream_meta_raw(cause=format_raw_cause(exc)),
                ) from None
            if on_bytes is not None:
                on_bytes(parser.total_bytes)
            for out_ev in _emit_events(events):
                yield out_ev

    try:
        finished = parser.finish()
    except (SseStreamTooLargeError, SseFrameTooLargeError):
        raise ModelError("model-stream-too-large", raw=_stream_meta_raw()) from None
    except SseInvalidUtf8Error as exc:
        raise transport_error(
            "stream-read-exception",
            started,
            {"bytes": parser.total_bytes},
            raw=_stream_meta_raw(cause=format_raw_cause(exc)),
        ) from None

    if finished.truncated_tail:
        raise _incomplete_stream_error(started, parser.total_bytes, raw=_stream_meta_raw())

    if finished.trailing_event is not None:
        for out_ev in _emit_events([finished.trailing_event]):
            yield out_ev

    try:
        result = decoder.finish()
    except DecoderIncompleteStream:
        raise _incomplete_stream_error(started, parser.total_bytes, raw=_stream_meta_raw()) from None
    except DecoderStreamError as err:
        raise _translate_stream_error(
            err, started, parser.total_bytes, raw=_stream_meta_raw()
        ) from None
    except ModelError as exc:
        if exc.raw is None:
            exc.raw = _stream_meta_raw()
        raise
    yield result
