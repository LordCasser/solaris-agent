"""Fixed physical admission-order InputView pages with current authority."""

import base64
import binascii
import json
import re

from ..core.tool.evidence import serialize
from ..errors import ServiceError
from . import inputs, usage
from .fact_read import MaterialRead

_FIELDS = {"kind", "channel", "sessionId", "untilCommit", "nextPosition"}
_TEXT = re.compile(r"[A-Za-z0-9_-]+")
_SAFE_INTEGER = 2**53 - 1


def read(session, *, cursor=None, limit=50) -> dict:
    """Prepare the whole selected page before the first host callback."""
    if type(limit) is not int or not 1 <= limit <= 200:
        raise ServiceError("invalid-input", 400)
    binding = None if cursor is None else _decode(session, cursor)
    usage._metadata_open(session)
    physical_seq = session._journal.seq
    current = session._journal.snapshot(until_seq=physical_seq)
    owner = usage._metadata_owner(current)
    runtime = inputs.driving_runtime(session)
    error = None
    result = None
    producers = []
    material = None
    try:
        upper = physical_seq if binding is None else binding["untilCommit"]
        if upper > physical_seq:
            raise ServiceError("invalid-cursor", 400)
        full = (current if upper == physical_seq else
                session._journal.snapshot(until_seq=upper))
        material = MaterialRead(session, owner, full)
        # Journal.snapshot preserves first insertion order, including changes
        # within one batch. Neither ids nor timestamps choose admission order.
        request_ids = [key[len("input:"):] for key in full
                       if key.startswith("input:")]
        position = 0 if binding is None else binding["nextPosition"]
        if binding is not None and not 0 < position < len(request_ids):
            raise ServiceError("invalid-cursor", 400)
        items = []
        for request_id in request_ids[position:position + limit]:
            item, selected = inputs.prepare(
                session, full, upper, request_id, runtime, material)
            if item is None:
                raise ServiceError("corrupt-session", 503)
            items.append(item)
            producers.extend(selected)
        next_position = position + len(items)
        next_cursor = (None if next_position == len(request_ids) else _encode({
            "kind": "inputs", "channel": session.channel.name,
            "sessionId": session.session_id, "untilCommit": upper,
            "nextPosition": next_position}))
        result = {"untilCommit": upper, "items": items,
                  "nextCursor": next_cursor}
    except ServiceError as failure:
        error = failure
    usage._authorize_metadata_read(session, owner)
    if error is not None:
        raise error
    inputs.qualify_delivery(session, owner, material, producers)
    return result


def _encode(binding) -> str:
    return base64.urlsafe_b64encode(serialize(binding)).rstrip(b"=").decode("ascii")


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate cursor key")
        result[key] = value
    return result


def _decode(session, cursor):
    if not isinstance(cursor, str) or _TEXT.fullmatch(cursor) is None:
        raise ServiceError("invalid-cursor", 400)
    try:
        data = base64.b64decode(cursor + "=" * (-len(cursor) % 4),
                                altchars=b"-_", validate=True)
        binding = json.loads(data.decode("utf-8"), object_pairs_hook=_unique)
    except (ValueError, UnicodeError, binascii.Error):
        raise ServiceError("invalid-cursor", 400) from None
    if (not isinstance(binding, dict) or set(binding) != _FIELDS
            or binding["kind"] != "inputs"
            or binding["channel"] != session.channel.name
            or binding["sessionId"] != session.session_id
            or type(binding["untilCommit"]) is not int
            or not 1 <= binding["untilCommit"] <= _SAFE_INTEGER
            or type(binding["nextPosition"]) is not int
            or not 0 < binding["nextPosition"] <= _SAFE_INTEGER):
        raise ServiceError("invalid-cursor", 400)
    # Rebuild the schema's canonical key order as well as compact JSON and
    # base64url spelling; an unsigned token is a binding, never a grant.
    canonical = {key: binding[key] for key in (
        "kind", "channel", "sessionId", "untilCommit", "nextPosition")}
    if _encode(canonical) != cursor:
        raise ServiceError("invalid-cursor", 400)
    return binding
