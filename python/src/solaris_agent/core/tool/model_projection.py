"""Model-visible projection of tool evidence: bounded text, never new evidence."""

import json
import re
from collections.abc import Callable
from typing import NamedTuple

from ...errors import ServiceError
from ...util.json_copy import clone
from . import evidence

PROJECTION_LIMIT = 8192

# A JSON number the journal itself can still round-trip; a larger byte count
# cannot be a real persisted length.
_MAX_SAFE_INTEGER = 2**53 - 1
_P1_REF = re.compile(r"p1\.[0-9a-f]{64}")
_SHA256 = re.compile(r"[0-9a-f]{64}")


class Producer(NamedTuple):
    """The producer one truncated receipt is published for.

    `session_id` is read only when the display text actually truncates, so a
    session without a committed id never affects a receipt that fits, and no
    projection file is written before the locator's inputs are all known.
    """

    call_ref: str
    session_id: Callable[[], str]


def bound_text(text, artifact_ref=None) -> str:
    """Cap one text at the UTF-8 byte limit, marking any truncation."""
    marker = "\n[truncated]" if artifact_ref is None else \
        f"\n[truncated; artifactRef={artifact_ref}]"
    data = text.encode("utf-8")
    if len(data) <= PROJECTION_LIMIT:
        return text
    room = max(0, PROJECTION_LIMIT - len(marker.encode("utf-8")))
    cut = data[:room]
    while cut and (cut[-1] & 0xC0) == 0x80:
        cut = cut[:-1]
    return cut.decode("utf-8", errors="ignore") + marker


def value(evidence_record, directory):
    """Rehydrate the evidence value from the inline copy or the artifact."""
    if "value" in evidence_record:
        return evidence_record["value"]
    try:
        return json.loads(evidence.read(directory, evidence_record["artifactRef"])
                          .decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise ServiceError("invalid-tool-projection") from None


def project(evidence_record, definition, directory, *, qualify=None) -> str:
    """Derive the bounded model-visible text from a copy of the saved evidence.

    `to_model` receives an independent copy and returns text; without it the
    value itself (strings) or its JSON form becomes the text. The projection
    only changes what the model sees this round, never the saved evidence.

    This is the caller form without a producer link. Coordination success
    uses `receipt_projection` when the call ref is known. A caller that still
    has no call identity cannot publish a `p1.` marker, so an inline
    projection that outgrew the bound still materializes the original value
    and names it.
    """
    saved = value(evidence_record, directory)
    text = _display(saved, definition, qualify)
    reference = evidence_record.get("artifactRef")
    if reference is None and _over_bound(text):
        # Inline evidence whose projection outgrew the bound: materialize the
        # same value as an artifact first, so the truncation marker carries a
        # reference the model can actually read back.
        reference = evidence.materialize(saved, directory)
    return bound_text(text, reference)


def receipt_projection(evidence_record, definition, directory, *, qualify=None,
                       producer) -> tuple[str, dict | None]:
    """Derive the success receipt text and its optional continuation link.

    A display that fits keeps the existing receipt and adds no link. A
    display past the bound keeps a whole-character prefix and the two-line
    `read_artifact` marker: the session id is resolved before any file is
    written, then the display bytes reuse the evidence artifact when they are
    the same bytes and are stored beside it when they are not. The link is
    returned for the call record, which commits together with the receipt.
    """
    saved = value(evidence_record, directory)
    text = _display(saved, definition, qualify)
    data = text.encode("utf-8")
    if len(data) <= PROJECTION_LIMIT:
        return bound_text(text, evidence_record.get("artifactRef")), None
    session_id = producer.session_id()
    kind, digest = evidence.address_display(directory, evidence_record, text)
    continuation = {
        "p1": evidence.producer_ref(session_id, producer.call_ref, kind),
        "kind": kind,
        "bytes": len(data),
        "digest": digest,
    }
    return continuation_text(data, continuation), continuation


def parse_producer_call_ref(value, call_ref, name, status) -> None:
    """Validate one persisted page-producer locator; any other shape is corruption.

    A missing field keeps the old record's meaning and is not passed here.
    A present locator names another call: a non-empty string with no
    whitespace, different from this call, and only on a succeeded
    `read_artifact` record.
    """
    if (not isinstance(value, str) or value == ""
            or any(character.isspace() for character in value)
            or value == call_ref or name != "read_artifact"
            or status != "succeeded"):
        raise ServiceError("corrupt-session", 503)


def parse_continuation(continuation) -> None:
    """Validate one persisted producer link; any other shape is corruption.

    A present link is exact: precisely the `p1.` locator, the representation
    kind, a non-negative safe integer byte length and the 64-bit lowercase
    content digest. A missing field keeps the old record's meaning.
    """
    if (not isinstance(continuation, dict)
            or set(continuation) != {"p1", "kind", "bytes", "digest"}
            or not isinstance(continuation["p1"], str)
            or _P1_REF.fullmatch(continuation["p1"]) is None
            or continuation["kind"] not in ("evidence", "projection")
            or type(continuation["bytes"]) is not int
            or not 0 <= continuation["bytes"] <= _MAX_SAFE_INTEGER
            or not isinstance(continuation["digest"], str)
            or _SHA256.fullmatch(continuation["digest"]) is None):
        raise ServiceError("corrupt-session", 503)


def continuation_text(data, continuation) -> str:
    """The bounded receipt: a code-point prefix plus the two-line marker.

    The decimal offset printed in the marker is part of the marker's own
    byte width, so the cut repeats until the prefix and that exact marker
    fit the bound together.
    """
    offset = _cut_boundary(data, PROJECTION_LIMIT)
    for _attempt in range(8):
        marker = _continuation_marker(continuation, offset)
        marker_bytes = len(marker.encode("utf-8"))
        if offset < len(data) and offset + marker_bytes <= PROJECTION_LIMIT:
            return data[:offset].decode("utf-8") + marker
        offset = _cut_boundary(data, PROJECTION_LIMIT - marker_bytes)
    raise ServiceError("invalid-tool-projection")


def _display(saved, definition, qualify) -> str:
    """The full display text of one result, evaluated exactly once.

    `to_model` receives an independent copy and returns text; without it the
    value itself (strings) or its JSON form becomes the text. `qualify` runs
    only after that text exists, keeping the eligibility check behind the
    one host call it guards.
    """
    try:
        if definition is not None and definition.to_model is not None:
            text = definition.to_model(clone(saved))
        elif isinstance(saved, str):
            text = saved
        else:
            text = json.dumps(saved, ensure_ascii=False, allow_nan=False)
    except ServiceError:
        raise
    except Exception:
        raise ServiceError("invalid-tool-projection") from None
    if not isinstance(text, str):
        raise ServiceError("invalid-tool-projection")
    text = str.__str__(text)
    if qualify is not None:
        qualify()
    return text


def _continuation_marker(continuation, offset) -> str:
    """One LF, the source line, and the `read_artifact` call; no trailing newline."""
    return ("\n[truncated model text; source=" + continuation["kind"] + "]\n"
            + 'read_artifact({"artifactRef":"' + continuation["p1"]
            + '","offset":' + str(offset) + ',"limit":8192})')


def _cut_boundary(data, limit) -> int:
    """The byte offset one buffer is cut at, never below zero, on a character."""
    end = max(0, limit)
    while end > 0 and (data[end] & 0xC0) == 0x80:
        end -= 1
    return end


def _over_bound(text) -> bool:
    """Whether one text exceeds the model-visible byte bound."""
    return len(text.encode("utf-8")) > PROJECTION_LIMIT
