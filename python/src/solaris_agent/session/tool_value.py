"""Authorized UTF-8 slices of an original call's saved JSON value."""

import hashlib

from ..core.surface import fact_scope
from ..errors import ServiceError
from ..records import timeline
from . import facts, usage
from .fact_read import MaterialRead


def read(session, *, request_id, call_ref, field, conversation_id=None,
         investigation_ref=None, until_commit=None, offset=0,
         max_bytes=65536) -> dict:
    """Fix the original producer before callbacks and recheck at delivery."""
    scope = {"requestId": request_id}
    if conversation_id is not None:
        scope["conversationId"] = conversation_id
    if investigation_ref is not None:
        scope["investigationRef"] = investigation_ref
    fact_scope._check_scope(scope)
    if not isinstance(call_ref, str) or not call_ref:
        raise ServiceError("invalid-fact-scope", 400)
    if (field not in ("arguments", "evidence")
            or type(offset) is not int
            or not 0 <= offset <= facts._SAFE_INTEGER
            or type(max_bytes) is not int or not 1 <= max_bytes <= 65536):
        raise ServiceError("invalid-fact-range", 400)
    usage._metadata_open(session)
    physical_seq = session._journal.seq
    facts._check_commit(until_commit, physical_seq)
    full = session._journal.snapshot(until_seq=physical_seq)
    owner = usage._metadata_owner(full)
    location_error = None
    try:
        index = timeline.checked_timeline(full)
        origin, producer_scope = facts._origin(
            session, full, index, scope, physical_seq, set())
        upper = origin.until_commit if until_commit is None else until_commit
        facts._check_commit(upper, origin.until_commit)
        view = facts._path(session, index, origin.branch_id, upper)
        selected = fact_scope.selected_calls(view.records, producer_scope)
        producer = next(((view, call, cid) for call, cid, _root in selected
                         if call["callRef"] == call_ref), None)
        if producer is None:
            raise ServiceError("investigation-forbidden", 403)
    except ServiceError as error:
        location_error = error
    usage._authorize_metadata_read(session, owner)
    if session.kind == "generation":
        raise ServiceError("unsupported-capability", 400)
    if location_error is not None:
        raise location_error
    call = producer[1]
    saved = call.get("prepared" if field == "arguments" else "evidence")
    if saved is None:
        raise ServiceError("tool-value-not-found", 404)
    material = MaterialRead(session, owner, full)
    material.authorize([producer])
    data = material.value_bytes(call, field)
    result = _slice(data, offset, max_bytes)
    usage._authorize_metadata_read(session, owner)
    material.authorize([producer])
    usage._metadata_open(session)
    usage._belongs(session, owner)
    return result


def _slice(data, offset, max_bytes):
    if offset > len(data) or (offset < len(data)
                              and data[offset] & 0xC0 == 0x80):
        raise ServiceError("invalid-fact-range", 400)
    end = min(len(data), offset + max_bytes)
    while end > offset and end < len(data) and data[end] & 0xC0 == 0x80:
        end -= 1
    if end == offset and offset < len(data):
        raise ServiceError("fact-page-too-small", 400)
    return {"text": data[offset:end].decode("utf-8"), "nextOffset": end,
            "done": end == len(data), "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest()}
