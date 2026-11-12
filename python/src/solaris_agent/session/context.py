"""Authorized numeric budget read over one fixed physical request snapshot."""

from ..core.surface import context_budget
from ..errors import ServiceError
from .usage import (_authorize_metadata_read, _metadata_open, _metadata_owner)


def read(session, request_ref) -> dict:
    """Capture before host callbacks; qualify metadata before and after projection."""
    if not isinstance(request_ref, str) or not request_ref:
        raise ServiceError("invalid-context-scope", 400)
    _metadata_open(session)
    commit_seq = session._journal.seq
    records = session._journal.snapshot(until_seq=commit_seq)
    owner = _metadata_owner(records)
    _authorize_metadata_read(session, owner)
    result = context_budget(records, commit_seq, request_ref)
    _authorize_metadata_read(session, owner)
    return result
