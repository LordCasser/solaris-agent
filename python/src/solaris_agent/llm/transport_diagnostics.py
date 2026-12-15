"""Bounded model error diagnostics, HTTP ``Retry-After`` parsing, and test sink.

Protocol adapters attach bounded attribution directly onto ``ModelError.details``
(e.g., ``details.transport`` with the closed 7-value ``source`` enum plus clamped
integers, HTTP ``status``, and bounded ``upstream.{type, code, message}`` with
``upstream.message`` truncated at a UTF-8 codepoint boundary to at most
``MAX_UPSTREAM_MESSAGE_BYTES = 4096`` bytes and zero SDK-side redaction). By
default, ``emit_transport_diagnostic`` invokes a no-op sink and NEVER writes raw
bytes to ``sys.stderr`` or POSIX ``fd 2``. ``install_transport_diagnostics``
installs a test observer sink; passing ``None`` restores the no-op default.

``public_diagnostics(code, details)`` enforces the strict per-code allowlist
before persisting ``attempt.error.details`` / ``turn.error.details`` or
emitting ``WatchStream`` ``attempt_retry`` / ``turn_failed`` events.
"""

from collections.abc import Callable
from datetime import datetime, timezone
import json
import math
import re
import time
from typing import Any

from ..errors import ModelError, UpstreamRawError
from ..util.json_copy import utf8_codepoint_prefix
from ..util.time import clock

TRANSPORT_SOURCES = (
    "send-exception",
    "http-response-5xx",
    "sse-error-token",
    "sse-embedded-status",
    "non-sse-error-token",
    "non-sse-embedded-status",
    "stream-read-exception",
)

# Strictly closed 16-value prose-free attribution enum for SSE/L2 ``invalid-stream`` failures.
INVALID_STREAM_REASONS: frozenset[str] = frozenset({
    "malformed-json",
    "non-object-frame",
    "invalid-choices",
    "invalid-delta",
    "invalid-tool-call",
    "conflicting-tool-identity",
    "incomplete-tool-call",
    "duplicate-tool-id",
    "tool-call-limit",
    "disallowed-tool-call",
    "legacy-function-call",
    "invalid-content-block",
    "unexpected-post-terminal-output",
    "empty-tool-stop",
    "invalid-result-shape",
    "missing-response-body",
})

# ``status`` is a real HTTP 5xx or a number embedded in an error object.
_STATUS_SOURCES = frozenset({
    "http-response-5xx",
    "sse-embedded-status",
    "non-sse-embedded-status",
})

_DAY_MS = 86_400_000
# The protocol's own transport ceiling. A runaway counter cannot inflate the event.
_MAX_COUNTED_BYTES = 64 * 1024 * 1024
_MAX_LINE_BYTES = 256
MAX_RETRY_AFTER_MS = 300_000
MAX_UPSTREAM_MESSAGE_BYTES = 4096
MAX_RAW_HEADER_BYTES = 256
MAX_RAW_BODY_BYTES = 65_536
MAX_RAW_CAUSE_BYTES = 4096

_SOURCES = frozenset(TRANSPORT_SOURCES)
SAFE_DIAGNOSTIC_TOKEN_RE = re.compile(r"^[A-Za-z0-9._:/-]{1,64}$", re.ASCII)
_URL_AUTHORITY_TERMINATORS = frozenset("/?#\"',;)<>")
_MAX_RAW_CAUSE_DEPTH = 6

_DELTA_SECONDS_RE = re.compile(r"^[0-9]+$", re.ASCII)
_IMF_FIXDATE_RE = re.compile(
    r"^(Mon|Tue|Wed|Thu|Fri|Sat|Sun), "
    r"([0-9]{2}) "
    r"(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) "
    r"([0-9]{4}) "
    r"([0-9]{2}):([0-9]{2}):([0-9]{2}) GMT$",
    re.ASCII,
)
_IMF_MONTHS: dict[str, int] = {
    "Jan": 1,
    "Feb": 2,
    "Mar": 3,
    "Apr": 4,
    "May": 5,
    "Jun": 6,
    "Jul": 7,
    "Aug": 8,
    "Sep": 9,
    "Oct": 10,
    "Nov": 11,
    "Dec": 12,
}
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def elapsed_ms(started: float) -> int:
    """Return clamped non-negative milliseconds elapsed since monotonic ``started``."""
    delta = (time.monotonic() - started) * 1000
    if not math.isfinite(delta) or delta <= 0:
        return 0
    return min(math.trunc(delta), _DAY_MS)


def counted_bytes(value: object) -> int | None:
    """Return clamped non-negative byte count, rejecting bool and non-int values."""
    if type(value) is not int or value < 0:
        return None
    return min(value, _MAX_COUNTED_BYTES)


def _counted_status(source: str, value: object) -> int | None:
    if source not in _STATUS_SOURCES or type(value) is not int:
        return None
    if value < 500 or value > 599:
        return None
    return value


def _bound(source: str, started: float, extra: dict | None) -> dict[str, Any] | None:
    """One event is only the closed source plus bounded numbers.

    No body, name, URL, or token can be copied from ``extra``.
    """
    if source not in _SOURCES:
        return None
    event: dict[str, Any] = {"source": source, "elapsedMs": elapsed_ms(started)}
    raw = extra or {}
    nbytes = counted_bytes(raw.get("bytes")) if "bytes" in raw else None
    status = _counted_status(source, raw.get("status")) if "status" in raw else None
    if nbytes is not None:
        event["bytes"] = nbytes
    if status is not None:
        event["status"] = status
    return event


def _noop_sink(_event: dict[str, Any]) -> None:
    return


_sink: Callable[[dict[str, Any]], None] = _noop_sink


def install_transport_diagnostics(next: Callable[[dict[str, Any]], None] | None) -> None:
    """Install a test diagnostic sink, or pass ``None`` to restore the silent no-op default.

    Not a package-root export.
    """
    global _sink
    _sink = _noop_sink if next is None else next


def emit_transport_diagnostic(
    source: str,
    started: float,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Build a bounded transport diagnostic, notify any installed sink, and return a copy."""
    event = _bound(source, started, extra)
    if event is None:
        return None
    try:
        encoded = json.dumps(event, separators=(",", ":"))
    except (TypeError, ValueError):
        return None
    if len(encoded.encode("utf-8")) > _MAX_LINE_BYTES or "\n" in encoded or "\r" in encoded:
        return None
    current = _sink
    if current is not _noop_sink:
        try:
            current(dict(event))
        except BaseException:
            # A diagnostic sink must not change the failure the protocol is raising.
            pass
    return dict(event)


def scrub_url_credentials(text: str) -> str:
    """Scrub URL userinfo (``://userinfo@`` -> ``://***@``) in linear time.

    Scans each ``://`` authority segment up to the earliest terminator
    character (``/?#\"',;)<>`` or whitespace) or the next ``://``, then
    replaces everything before the LAST ``@`` inside the authority with ``***``
    so passwords containing unencoded ``@`` are fully scrubbed while host,
    port, IPv6 ``[::1]:8080``, query, and fragment ``@`` remain intact.
    """
    if "://" not in text:
        return text
    parts: list[str] = []
    pos = 0
    n = len(text)
    while pos < n:
        scheme_idx = text.find("://", pos)
        if scheme_idx < 0:
            parts.append(text[pos:])
            break
        after_start = scheme_idx + 3
        parts.append(text[pos:after_start])
        next_scheme = text.find("://", after_start)
        limit = next_scheme if next_scheme >= 0 else n
        auth_end = limit
        for i in range(after_start, limit):
            ch = text[i]
            if ch in _URL_AUTHORITY_TERMINATORS or ch.isspace():
                auth_end = i
                break
        authority = text[after_start:auth_end]
        at = authority.rfind("@")
        if at >= 0:
            parts.append("***")
            parts.append(authority[at:])
        else:
            parts.append(authority)
        pos = auth_end
    return "".join(parts)


def _describe_single_cause(exc: BaseException) -> str:
    try:
        msg = str(exc).strip()
    except Exception:
        msg = ""
    name = type(exc).__name__
    return f"{name}: {msg}" if msg else name


def format_raw_cause(exc: BaseException) -> str | None:
    """Format a bounded (<= 4096 UTF-8 B), credential-scrubbed cause chain for transport exceptions."""
    parts: list[str] = []
    seen: list[BaseException] = []
    cur: BaseException | None = exc
    for _ in range(_MAX_RAW_CAUSE_DEPTH):
        if cur is None or any(cur is prev for prev in seen):
            break
        seen.append(cur)
        desc = _describe_single_cause(cur)
        if desc and desc not in parts:
            parts.append(desc)
        nxt = getattr(cur, "__cause__", None)
        cur = nxt if isinstance(nxt, BaseException) else None
    if not parts:
        return None
    joined = "; caused by: ".join(parts)
    return truncate_utf8_bytes(scrub_url_credentials(joined), MAX_RAW_CAUSE_BYTES)


def invalid_stream_error(reason: str, *, raw: UpstreamRawError | None = None) -> ModelError:
    """Build a non-retryable ``ModelError('invalid-stream')`` carrying closed-enum ``details.reason``."""
    if not isinstance(reason, str) or reason not in INVALID_STREAM_REASONS:
        raise ValueError(f"invalid-stream reason must belong to INVALID_STREAM_REASONS: {reason!r}")
    return ModelError("invalid-stream", False, 0, details={"reason": reason}, raw=raw)


def transport_error(
    source: str,
    started: float,
    extra: dict[str, Any] | None = None,
    *,
    retry_after_ms: int = 0,
    upstream: dict[str, str] | None = None,
    raw: UpstreamRawError | None = None,
) -> ModelError:
    """Build a retryable ``ModelError('transport')`` carrying bounded ``details.transport`` and optional ``upstream``."""
    diag = emit_transport_diagnostic(source, started, extra)
    if diag is None:
        return ModelError("transport", True, retry_after_ms, details=None, raw=raw)
    details: dict[str, Any] = {"transport": diag}
    if upstream:
        details["upstream"] = dict(upstream)
    return ModelError("transport", True, retry_after_ms, details=details, raw=raw)


def incomplete_stream_details(started: float, nbytes: int | None = None) -> dict[str, int]:
    """Build bounded prose-free details for ``incomplete-stream``."""
    details: dict[str, int] = {"elapsedMs": elapsed_ms(started)}
    if nbytes is not None:
        cb = counted_bytes(nbytes)
        if cb is not None:
            details["bytes"] = cb
    return details


def stream_idle_timeout_details(limit_ms: int | None, started: float) -> dict[str, int]:
    """Build bounded prose-free details ``{ limit, elapsedMs }`` for ``stream-idle-timeout``."""
    raw_limit = limit_ms if (type(limit_ms) is int and limit_ms >= 1) else 1
    return {
        "limit": min(raw_limit, _DAY_MS),
        "elapsedMs": elapsed_ms(started),
    }


def parse_retry_after_ms(raw: str | None, *, now_ms: int | None = None) -> int | None:
    """Parse HTTP ``Retry-After`` header (delta-seconds or strict RFC 7231 IMF-fixdate).

    Returns:
    - ``None`` when absent or invalid (caller sets ``retry_after_ms = 0`` and omits
      ``details.retryAfterMs``).
    - ``int`` in ``0..=300_000`` when valid (including explicit ``0`` or a valid past
      IMF-fixdate).
    """
    if raw is None or not isinstance(raw, str):
        return None
    s = raw.strip(" \t")
    if not s:
        return None

    if _DELTA_SECONDS_RE.fullmatch(s) is not None:
        stripped = s.lstrip("0")
        if not stripped:
            return 0
        # MAX_RETRY_AFTER_MS // 1000 == 300; saturate huge integers without int_max_str_digits error.
        if len(stripped) > 6:
            return MAX_RETRY_AFTER_MS
        return min(MAX_RETRY_AFTER_MS, int(stripped) * 1000)

    m = _IMF_FIXDATE_RE.fullmatch(s)
    if m is None:
        return None
    _dow, dd_s, mon_s, yyyy_s, hh_s, mm_s, ss_s = m.groups()
    try:
        dt = datetime(
            int(yyyy_s),
            _IMF_MONTHS[mon_s],
            int(dd_s),
            int(hh_s),
            int(mm_s),
            int(ss_s),
            tzinfo=timezone.utc,
        )
    except ValueError:
        return None

    delta_td = dt - _EPOCH
    parsed_ms = (delta_td.days * 86_400 + delta_td.seconds) * 1000
    if now_ms is not None:
        ref_now_ms = now_ms
    else:
        now_td = clock().now().astimezone(timezone.utc) - _EPOCH
        ref_now_ms = (now_td.days * 86_400 + now_td.seconds) * 1000 + (now_td.microseconds // 1000)
    diff = parsed_ms - ref_now_ms
    if diff <= 0:
        return 0
    return min(MAX_RETRY_AFTER_MS, diff)


def truncate_utf8_bytes(text: str, max_bytes: int) -> str | None:
    """Trim leading/trailing whitespace and truncate ``text`` at a UTF-8 codepoint boundary.

    Returns ``None`` when ``text`` is empty/whitespace-only or ``max_bytes <= 0``.
    Performs zero SDK-side content redaction.
    """
    if not isinstance(text, str) or max_bytes <= 0:
        return None
    trimmed = text.strip()
    if not trimmed:
        return None
    out = utf8_codepoint_prefix(trimmed, max_bytes)
    return out if out else None


def _int_in_range(value: Any, lo: int, hi: int) -> int | None:
    if type(value) is int and lo <= value <= hi:
        return value
    return None


def _sanitize_upstream(raw: Any) -> dict[str, str] | None:
    """Validate bounded ``upstream.{type, code, message}`` with zero SDK-side redaction."""
    if not isinstance(raw, dict):
        return None
    out: dict[str, str] = {}
    utype = raw.get("type")
    if isinstance(utype, str) and SAFE_DIAGNOSTIC_TOKEN_RE.fullmatch(utype) is not None:
        out["type"] = utype
    ucode = raw.get("code")
    if isinstance(ucode, str) and SAFE_DIAGNOSTIC_TOKEN_RE.fullmatch(ucode) is not None:
        out["code"] = ucode
    umsg = raw.get("message")
    if isinstance(umsg, str):
        bounded = truncate_utf8_bytes(umsg, MAX_UPSTREAM_MESSAGE_BYTES)
        if bounded is not None:
            out["message"] = bounded
    return out if out else None


def public_diagnostics(code: str, details: Any) -> dict[str, Any] | None:
    """Strict code-keyed allowlist for persisted and public model error details.

    Strips unknown keys, out-of-range numbers, and mismatched-code fields while
    preserving bounded, unredacted ``upstream.{type, code, message}`` (``message``
    truncated at a UTF-8 codepoint boundary to ``<= MAX_UPSTREAM_MESSAGE_BYTES``).
    """
    if not isinstance(code, str) or not isinstance(details, dict):
        return None

    if code == "transport":
        raw_t = details.get("transport")
        if not isinstance(raw_t, dict):
            return None
        source = raw_t.get("source")
        if not isinstance(source, str) or source not in _SOURCES:
            return None
        el = _int_in_range(raw_t.get("elapsedMs"), 0, _DAY_MS)
        if el is None:
            return None
        out_t: dict[str, Any] = {"source": source, "elapsedMs": el}
        if "bytes" in raw_t:
            nb = _int_in_range(raw_t["bytes"], 0, _MAX_COUNTED_BYTES)
            if nb is not None:
                out_t["bytes"] = nb
        if "status" in raw_t and source in _STATUS_SOURCES:
            st = _int_in_range(raw_t["status"], 500, 599)
            if st is not None:
                out_t["status"] = st
        out_tr: dict[str, Any] = {"transport": out_t}
        up = _sanitize_upstream(details.get("upstream"))
        if up is not None:
            out_tr["upstream"] = up
        return out_tr

    if code == "incomplete-stream":
        el = _int_in_range(details.get("elapsedMs"), 0, _DAY_MS)
        if el is None:
            return None
        out: dict[str, Any] = {"elapsedMs": el}
        if "bytes" in details:
            nb = _int_in_range(details["bytes"], 0, _MAX_COUNTED_BYTES)
            if nb is not None:
                out["bytes"] = nb
        return out

    if code == "stream-idle-timeout":
        lim = _int_in_range(details.get("limit"), 1, _DAY_MS)
        el = _int_in_range(details.get("elapsedMs"), 0, _DAY_MS)
        if lim is None or el is None:
            return None
        return {"limit": lim, "elapsedMs": el}

    if code == "rate-limit":
        out_rl: dict[str, Any] = {}
        st_rl = _int_in_range(details.get("status"), 429, 429)
        if st_rl is not None:
            out_rl["status"] = st_rl
        if "retryAfterMs" in details:
            ra = _int_in_range(details["retryAfterMs"], 0, MAX_RETRY_AFTER_MS)
            if ra is not None:
                out_rl["retryAfterMs"] = ra
        up = _sanitize_upstream(details.get("upstream"))
        if up is not None:
            out_rl["upstream"] = up
        return out_rl if out_rl else None

    if code == "model-error":
        out_me: dict[str, Any] = {}
        st_me = _int_in_range(details.get("status"), 200, 599)
        if st_me is not None:
            out_me["status"] = st_me
        up = _sanitize_upstream(details.get("upstream"))
        if up is not None:
            out_me["upstream"] = up
        return out_me if out_me else None

    if code == "invalid-request":
        out_ir: dict[str, Any] = {}
        st_ir = _int_in_range(details.get("status"), 400, 499)
        if st_ir is not None:
            out_ir["status"] = st_ir
        up = _sanitize_upstream(details.get("upstream"))
        if up is not None:
            out_ir["upstream"] = up
        return out_ir if out_ir else None

    if code == "model-auth":
        out_ma: dict[str, Any] = {}
        raw_st = details.get("status")
        if type(raw_st) is int and raw_st in (401, 403):
            out_ma["status"] = raw_st
        up = _sanitize_upstream(details.get("upstream"))
        if up is not None:
            out_ma["upstream"] = up
        return out_ma if out_ma else None

    if code == "context-overflow":
        out_co: dict[str, Any] = {}
        raw_st = details.get("status")
        if type(raw_st) is int and raw_st in (400, 413):
            out_co["status"] = raw_st
        up = _sanitize_upstream(details.get("upstream"))
        if up is not None:
            out_co["upstream"] = up
        return out_co if out_co else None

    if code == "invalid-stream":
        # Disjoint union:
        # 1) 2xx non-SSE failure: { status: 200..=299, code?, upstream? } (strips reason & all other keys)
        # 2) SSE / L2 validation failure: { reason } from closed 16-enum INVALID_STREAM_REASONS
        st_is = _int_in_range(details.get("status"), 200, 299)
        if st_is is not None:
            out_is: dict[str, Any] = {"status": st_is}
            dcode = details.get("code")
            if isinstance(dcode, str) and SAFE_DIAGNOSTIC_TOKEN_RE.fullmatch(dcode) is not None:
                out_is["code"] = dcode
            up = _sanitize_upstream(details.get("upstream"))
            if up is not None:
                out_is["upstream"] = up
            return out_is
        reason = details.get("reason")
        if isinstance(reason, str) and reason in INVALID_STREAM_REASONS:
            return {"reason": reason}
        return None

    return None
