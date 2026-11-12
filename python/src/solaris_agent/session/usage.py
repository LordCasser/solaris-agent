"""One authorized numeric read over a fixed physical journal snapshot."""

from ..core.surface import usage_view
from ..errors import ServiceError


def read(session, *, request_id=None, investigation_ref=None) -> dict:
    """Capture all branches before host callbacks, then qualify delivery."""
    _metadata_open(session)
    commit_seq = session._journal.seq
    records = session._journal.snapshot(until_seq=commit_seq)
    owner = _metadata_owner(records)
    _authorize_metadata_read(session, owner)
    result = usage_view(records, commit_seq, request_id=request_id,
                        investigation_ref=investigation_ref)
    _authorize_metadata_read(session, owner)
    return result


def _metadata_open(session) -> None:
    if session._closing or session._journal.closed:
        raise ServiceError("session-closed", 503)


def _metadata_owner(records) -> tuple[str, str]:
    record = records.get("session")
    owner = record.get("owner") if isinstance(record, dict) else None
    if (not isinstance(owner, dict)
            or not isinstance(owner.get("namespace"), str)
            or not isinstance(owner.get("id"), str)):
        raise ServiceError("corrupt-session", 503)
    return owner["namespace"], owner["id"]


def _belongs(session, owner) -> None:
    principal = session.principal
    if (not isinstance(principal, dict)
            or (principal.get("namespace"), principal.get("id")) != owner):
        raise ServiceError("forbidden", 403)


def _authorize_metadata_read(session, owner) -> None:
    """Recheck lifecycle and identity after the reentrant host callback too."""
    _metadata_open(session)
    _belongs(session, owner)
    allowed = session.authorize({
        "action": "read", "channel": session.channel.name,
        "sessionId": session.session_id, "principal": session.principal,
        "sources": [],
    })
    _metadata_open(session)
    _belongs(session, owner)
    if allowed is False:
        raise ServiceError("forbidden", 403)
    if allowed is not True:
        raise ServiceError("authorization-unavailable", 503)
