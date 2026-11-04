"""System read_artifact tool: authorized, bounded reads of saved artifacts."""

from ...errors import ServiceError
from . import evidence

SPEC = {"name": "read_artifact",
        "description": "Read one bounded UTF-8 byte slice of a saved tool "
                       "evidence artifact by its artifactRef.",
        "parameters": {"type": "object",
                       "properties": {"artifactRef": {"type": "string"},
                                      "offset": {"type": "integer"},
                                      "limit": {"type": "integer"}},
                       "required": ["artifactRef", "offset", "limit"]}}
READ_LIMIT = 8192


async def run(carrier, prepared, owned) -> dict:
    """Return one bounded artifact slice of this conversation's own material.

    The batch authorized the tool once on the prepared arguments; this is the
    per-resource half — `owned` is the artifact set of the conversation's own
    committed calls, so an artifactRef that belongs to another conversation
    (or to nothing) never reads, whatever the caller knew.
    """
    offset = prepared["offset"]
    limit = prepared["limit"]
    if offset < 0 or not 1 <= limit <= READ_LIMIT:
        raise ServiceError("invalid-arguments")
    reference = prepared["artifactRef"]
    if reference not in owned:
        raise ServiceError("artifact-not-found", 503)
    data = evidence.read(evidence.artifacts_dir(carrier), reference)
    start = boundary_start(data, offset)
    if start is None:
        raise ServiceError("invalid-arguments")
    end = boundary_end(data, start, limit)
    return {"artifactRef": reference, "text": slice_text(data, start, end),
            "nextOffset": end, "done": end == len(data)}


def boundary_start(data, offset) -> int | None:
    """Align a requested offset forward to the next whole character.

    A byte inside a multi-byte character is a caller mistake about the offset
    it got; skipping to the next character that actually begins there is the
    only reading that makes progress, since a page cannot start mid-character.
    An offset past the end has no such position.
    """
    if offset > len(data):
        return None
    while offset < len(data) and (data[offset] & 0xC0) == 0x80:
        offset += 1
    return offset


def boundary_end(data, start, limit) -> int:
    """The end byte of one slice, shrunk back to a whole character."""
    end = min(len(data), start + limit)
    while end > start and end < len(data) and (data[end] & 0xC0) == 0x80:
        end -= 1
    return end


def slice_text(data, start, end) -> str:
    """Decode one slice; a slice that cannot hold a whole character is an error.

    The workflow contract forbids a successful page that cannot advance: when
    the remaining budget cannot fit one complete character the read fails
    instead of returning empty text at the same offset.
    """
    if end == start and start < len(data):
        raise ServiceError("invalid-arguments")
    return data[start:end].decode("utf-8")