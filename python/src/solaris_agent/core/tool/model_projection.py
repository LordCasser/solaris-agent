"""Model-visible projection of tool evidence: bounded text, never new evidence."""

import json

from ...errors import ServiceError
from ...util.json_copy import clone
from . import evidence

PROJECTION_LIMIT = 8192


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
    """
    saved = value(evidence_record, directory)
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
    reference = evidence_record.get("artifactRef")
    if reference is None and _over_bound(text):
        # Inline evidence whose projection outgrew the bound: materialize the
        # same value as an artifact first, so the truncation marker carries a
        # reference the model can actually read back.
        reference = evidence.materialize(saved, directory)
    return bound_text(text, reference)


def _over_bound(text) -> bool:
    """Whether one text exceeds the model-visible byte bound."""
    return len(text.encode("utf-8")) > PROJECTION_LIMIT
