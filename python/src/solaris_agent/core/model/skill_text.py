"""Attach selected skill text at send time, without writing it back.

The frozen request keeps ``skill:<id>`` sources only. The session snapshot
supplies the body for the protocol copy.
"""

from ...errors import ServiceError


def skill_source_names(sources) -> list:
    """``skill:<id>`` entries, in order. Anything else is left out."""
    if not isinstance(sources, list):
        return []
    return [item for item in sources
            if isinstance(item, str) and item.startswith("skill:")
            and len(item) > len("skill:")]


def authorize_skill_read(session, sources) -> None:
    """Current ``read`` of these skill sources. Empty asks for nothing."""
    if not sources:
        return
    allowed = session.authorize({
        "action": "read",
        "channel": session.channel.name,
        "sessionId": session.session_id,
        "principal": session.principal,
        "sources": list(sources),
    })
    if allowed is True:
        return
    if allowed is False:
        raise ServiceError("forbidden")
    raise ServiceError("authorization-unavailable")


def authorize_saved_skills(session, request) -> None:
    """Check the skill sources saved on one frozen request, if it has any."""
    if not isinstance(request, dict):
        return
    authorize_skill_read(session, skill_source_names(request.get("sources")))


def outbound(session, request) -> dict:
    """Copy a request for the provider, appending snapshot text.

    The journal copy is not modified. Selected bodies come from the session
    snapshot, not from the directory, and are absent when nothing was selected.
    """
    sources = skill_source_names(request.get("sources"))
    if not sources:
        return request
    authorize_skill_read(session, sources)
    snapshot = getattr(session, "skill_snapshot", None)
    if not isinstance(snapshot, dict):
        raise ServiceError("corrupt-session", 503)
    extra = []
    for source in sources:
        body = snapshot.get(source[len("skill:"):])
        if not isinstance(body, str):
            raise ServiceError("corrupt-session", 503)
        extra.append({"role": "system", "content": source + "\n" + body})
    return {**request, "messages": [*request["messages"], *extra]}
