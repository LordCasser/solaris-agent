"""Authorize a request's sources at each send; attach its skill text.

The frozen request keeps ``skill:<id>`` sources only. The session snapshot
supplies the body for the protocol copy, so ``outbound`` is the one projection
every provider dispatch passes through. The whole source set is checked by
each send point before it registers the attempt: material an internal message
relayed may have been readable when it was admitted and revoked before this
send, and a refused dispatch must leave no attempt behind. The generation
driver registers its attempt before its last host callback, so it checks the
same set again after that callback and before the stream; a refusal there
settles the registered attempt as failed instead of sending.
"""

from ...errors import ServiceError
from .selection import checked_sources


def skill_source_names(sources) -> list:
    """``skill:<id>`` entries, in order. Anything else is left out."""
    if not isinstance(sources, list):
        return []
    return [item for item in sources
            if isinstance(item, str) and item.startswith("skill:")
            and len(item) > len("skill:")]


def source_decision(session, sources):
    """The host's current ``read`` decision for one material source set.

    The access names sources only: the tool that produced them need not be
    executable by the caller, and each caller decides what a refusal or an
    unavailable answer means at its own boundary.
    """
    return session.authorize({
        "action": "read",
        "channel": session.channel.name,
        "sessionId": session.session_id,
        "principal": session.principal,
        "sources": list(sources),
    })


def _authorize(session, sources) -> None:
    """Current ``read`` of one source set. Empty asks for nothing."""
    if not sources:
        return
    allowed = source_decision(session, sources)
    if allowed is True:
        return
    if allowed is False:
        raise ServiceError("forbidden")
    raise ServiceError("authorization-unavailable")


def authorize_skill_read(session, sources) -> None:
    """Current ``read`` of these skill sources. Empty asks for nothing."""
    _authorize(session, sources)


def authorize_request_read(session, request) -> None:
    """Current ``read`` of every source one frozen request is about to send.

    Not only the ``skill:`` ones: a refusal here keeps the provider from
    seeing material this conversation may no longer read. Every send point
    calls this after its last host callback; the round, ask, summary and
    direct-request points do it before registering the pending attempt, while
    generation checks once before registration and again after its last
    execute callback. The caller maps the result through its existing failure
    or blocked path.
    """
    if not isinstance(request, dict):
        return
    _authorize(session, checked_sources(request.get("sources")))


def authorize_saved_skills(session, request) -> None:
    """Check the skill sources saved on one frozen request, if it has any."""
    if not isinstance(request, dict):
        return
    authorize_skill_read(session, skill_source_names(request.get("sources")))


def outbound(session, request) -> dict:
    """Copy a request for the provider, adding its selected skill bodies.

    `session` is the snapshot owner, not the calling carrier: a child or
    investigation round sends a request frozen from the input that created it
    and still takes its text from the session that admitted that input. The
    carrier never holds a snapshot copy, and the journal copy is not modified.
    Selected bodies come from the session snapshot, not from the directory,
    and are absent when nothing was selected. Source authorization is the
    caller's own step before it registers the attempt; this projection only
    turns the frozen ``skill:<id>`` sources into the protocol messages the
    provider reads.
    """
    names = skill_source_names(request.get("sources"))
    if not names:
        return request
    snapshot = getattr(session, "skill_snapshot", None)
    if not isinstance(snapshot, dict):
        raise ServiceError("corrupt-session", 503)
    extra = []
    for source in names:
        body = snapshot.get(source[len("skill:"):])
        if not isinstance(body, str):
            raise ServiceError("corrupt-session", 503)
        extra.append({"role": "system", "content": source + "\n" + body})
    return {**request, "messages": [*request["messages"], *extra]}
