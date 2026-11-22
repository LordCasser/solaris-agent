"""System read_artifact tool: authorized, bounded reads of saved artifacts."""

import json

from ...errors import ServiceError
from . import evidence

SPEC = {"name": "read_artifact",
        "description": "Read one bounded UTF-8 byte slice of a saved tool "
                       "result by artifactRef. When a tool receipt shows the "
                       'two lines "[truncated model text; source=...]" and '
                       '"read_artifact({...})", call this tool with exactly '
                       "those arguments. Always continue with the returned "
                       "nextOffset until done is true. Do not call the "
                       "original tool again to recover omitted bytes. offset "
                       "is a byte offset into the saved text; JSON string "
                       "escaping does not change that offset. Parameters: "
                       "{artifactRef, offset, limit} (limit 1..8192). "
                       "Returns text, nextOffset and done.",
        "parameters": {"type": "object",
                       "properties": {"artifactRef": {"type": "string"},
                                      "offset": {"type": "integer"},
                                      "limit": {"type": "integer"}},
                       "required": ["artifactRef", "offset", "limit"]}}
READ_LIMIT = 8192


async def run(carrier, prepared, owned, *, continuation=None) -> dict:
    """Return one bounded page from an already claimed artifact ref.

    Callers that only need the page object keep this shape. The batch turns
    the same object into the tool receipt with `json.dumps`, whose default
    separators are the page protocol. `continuation` is set only for a `p1.`
    locator that has already resolved.
    """
    page, _content = await read_page(
        carrier, prepared, owned, continuation=continuation)
    return page


async def read_page(carrier, prepared, owned, *, continuation=None):
    """Load the authorized target and encode one final tool-message page.

    `continuation` is set only after a `p1.` locator resolved to its producer.
    Bare references still require membership in `owned` and keep the original
    not-found mapping. Both paths run only after the two read gates.
    """
    reference = prepared["artifactRef"]
    directory = evidence.artifacts_dir(carrier)
    if continuation is None:
        if owned is None or reference not in owned:
            raise ServiceError("artifact-not-found", 503)
        data = evidence.read(directory, reference)
    else:
        data = evidence.continuation_bytes(directory, continuation)
    return encode_page(data, reference, prepared["offset"], prepared["limit"])


def encode_page(data, artifact_ref, offset, limit):
    """One complete JSON page, bounded by `limit` and by the receipt itself.

    `json.dumps` default separators are the protocol shape. Escapes change
    the receipt's UTF-8 size, not `nextOffset`, which stays an index into
    `data`. The longest whole-character prefix that satisfies both ceilings
    is the page. A non-tail page that cannot advance fails; offset at the
    end is an empty tail.
    """
    if offset < 0 or not 1 <= limit <= READ_LIMIT:
        raise ServiceError("invalid-arguments")
    start = boundary_start(data, offset)
    if start is None:
        raise ServiceError("invalid-arguments")
    if start == len(data):
        return _bounded_page(data, artifact_ref, start, start)
    end = boundary_end(data, start, limit)
    if end == start:
        raise ServiceError("invalid-arguments")
    page, content = _dump_page(data, artifact_ref, start, end)
    if _fits(content):
        return page, content
    ends = [index for index in range(start + 1, end)
            if (data[index] & 0xC0) != 0x80]
    lo = 0
    hi = len(ends) - 1
    best = None
    while lo <= hi:
        mid = (lo + hi) // 2
        candidate = _dump_page(data, artifact_ref, start, ends[mid])
        if _fits(candidate[1]):
            best = candidate
            lo = mid + 1
        else:
            hi = mid - 1
    if best is None:
        raise ServiceError("invalid-arguments")
    return best


def _bounded_page(data, artifact_ref, start, end):
    """A page already known to be one character boundary, or an explicit failure."""
    page, content = _dump_page(data, artifact_ref, start, end)
    if not _fits(content):
        raise ServiceError("invalid-arguments")
    if end == start and start < len(data):
        raise ServiceError("invalid-arguments")
    return page, content


def _dump_page(data, artifact_ref, start, end):
    """The page object and the exact JSON string that becomes tool content."""
    text = data[start:end].decode("utf-8")
    page = {"artifactRef": artifact_ref, "text": text, "nextOffset": end,
            "done": end == len(data)}
    content = json.dumps(page, ensure_ascii=False, allow_nan=False)
    return page, content


def _fits(content) -> bool:
    """Whether one complete page JSON fits the tool-receipt byte budget."""
    return len(content.encode("utf-8")) <= READ_LIMIT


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