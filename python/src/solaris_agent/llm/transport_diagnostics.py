"""In-process attribution for a ``transport`` failure.

The protocol collapses several causes onto one code. Each cause writes one
bounded line so a host can tell them apart after the fact. Nothing here is
an attempt record, a journal line, or part of ``ModelError``: the public code
and ``retryable`` stay exactly what the classifier already decided.

The default writer prints that line to stderr. ``install_transport_diagnostics``
replaces it for a test; ``None`` restores stderr. Neither the installer nor
the event type is exported from the package root. A writer that throws is
swallowed so a diagnostic cannot replace the failure being raised.
"""

import json
import math
import sys
import time
from collections.abc import Callable

TRANSPORT_SOURCES = (
    "send-exception",
    "http-response-5xx",
    "sse-error-token",
    "sse-embedded-status",
    "non-sse-error-token",
    "non-sse-embedded-status",
    "stream-read-exception",
)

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

_SOURCES = frozenset(TRANSPORT_SOURCES)

_built = 0


def _elapsed_ms(started: float) -> int:
    delta = (time.monotonic() - started) * 1000
    if not math.isfinite(delta) or delta <= 0:
        return 0
    return min(math.trunc(delta), _DAY_MS)


def _counted_bytes(value: object) -> int | None:
    # ``bool`` is an ``int``; a flag is not a byte count.
    if type(value) is not int or value < 0:
        return None
    return min(value, _MAX_COUNTED_BYTES)


def _counted_status(source: str, value: object) -> int | None:
    if source not in _STATUS_SOURCES or type(value) is not int:
        return None
    if value < 500 or value > 599:
        return None
    return value


def _bound(source: str, started: float, extra: dict | None) -> dict | None:
    """One event is only the closed source plus numbers.

    No body, name, URL, or token can be copied from ``extra``.
    """
    if source not in _SOURCES:
        return None
    event: dict = {"source": source, "elapsedMs": _elapsed_ms(started)}
    raw = extra or {}
    nbytes = _counted_bytes(raw.get("bytes")) if "bytes" in raw else None
    status = _counted_status(source, raw.get("status")) if "status" in raw else None
    if nbytes is not None:
        event["bytes"] = nbytes
    if status is not None:
        event["status"] = status
    return event


def _write_stderr(event: dict) -> None:
    try:
        sys.stderr.write(json.dumps(event, separators=(",", ":")) + "\n")
        sys.stderr.flush()
    except BaseException:
        # Losing a diagnostic must not change the failure being raised.
        return


_sink: Callable[[dict], None] = _write_stderr


def install_transport_diagnostics(next: Callable[[dict], None] | None) -> None:
    """Replace the stderr line, or pass ``None`` to restore it.

    Not a package-root export.
    """
    global _sink
    _sink = _write_stderr if next is None else next


def transport_diagnostics_built() -> int:
    """Events actually handed to the sink. A rejected source does not count."""
    return _built


def emit_transport_diagnostic(source: str, started: float, extra: dict | None = None) -> None:
    """Notify the current sink. ``source`` must already be one of the seven labels."""
    global _built
    event = _bound(source, started, extra)
    if event is None:
        return
    try:
        encoded = json.dumps(event, separators=(",", ":"))
    except (TypeError, ValueError):
        return
    if len(encoded.encode("utf-8")) > _MAX_LINE_BYTES or "\n" in encoded or "\r" in encoded:
        return
    _built += 1
    current = _sink
    try:
        current(event)
    except BaseException:
        # A diagnostic must not change the failure the protocol is raising.
        return
