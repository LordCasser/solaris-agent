"""Authorize a request's sources at each send; attach its skill text.

The frozen request keeps ``skill:<id>`` sources only. The session snapshot
supplies the body for the protocol copy, so ``outbound`` is the one projection
every provider dispatch passes through. ``projected_input_tokens`` estimates
that same copy. The whole source set is checked by
each send point before it registers the attempt: material an internal message
relayed may have been readable when it was admitted and revoked before this
send, and a refused dispatch must leave no attempt behind. The generation
driver registers its attempt before its last host callback, so it checks the
same set again after that callback and before the stream; a refusal there
settles the registered attempt as failed instead of sending.
"""

from ...errors import ServiceError
from ...llm import estimate_input_tokens
from .selection import checked_sources, skill_sources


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


def source_read(session, sources):
    """The normalized ``read`` decision: True, False, or None when the
    current decision is unavailable."""
    decision = source_decision(session, sources)
    if decision is True or decision is False:
        return decision
    return None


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


def _preselected_skills(session, request):
    """Skill ids the input itself preselected.

    A session that cannot resolve the input returns None, and the request's
    own ``skill:`` list is still expanded. A resolved record with no
    knowledge selection expands nothing: a directory or relayed tag stays a
    read check and does not add the body.
    """
    finder = getattr(session, "_input_record_of", None)
    if not callable(finder):
        finder = getattr(session, "input_record_of", None)
    if not callable(finder):
        return None
    owner = request.get("owner") if isinstance(request, dict) else None
    submission = owner.get("submissionId") if isinstance(owner, dict) else None
    if not isinstance(submission, str) or not submission:
        return []
    return skill_sources(finder(submission)) or []


def projected_input_tokens(session, request) -> int:
    """Token estimate of the model-visible copy ``outbound`` would send.

    The figure counts skill bodies from the session snapshot together with
    the instructions, history and tools on that copy. Authentication,
    addresses and HTTP framing are absent. The frozen record is not
    modified, and the body is not written back into the journal.
    """
    return estimate_input_tokens(outbound(session, request))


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
    provider reads. A ``skill:<id>`` tag that is only a directory or relayed
    source stays a read check: it does not add the body unless this input's
    own selection named that id. Catalog tags — a listing, a search receipt or
    a load this conversation already delivered — authorize a read and never
    expand a body: when the input can be resolved they are already outside
    its preselection, and when it cannot the catalog tags themselves are
    dropped. ``submitterInputId``, ``recallSynthesis``,
    ``recallFor``, ``summaryMaterialVersion``, ``discoverableTools``,
    ``admittedTools``, ``skillDisclosure`` and ``catalogSkills`` are dropped
    from this copy.
    They name an input, the auxiliary candidate link, the summary filter
    version, the frozen deferred-directory ceiling, the schemas this answer
    admitted, the frozen skill catalog, or the skill sources that answer
    disclosed — and neither the provider nor a custom protocol receives them.
    """
    names = skill_source_names(request.get("sources"))
    private = {"submitterInputId", "recallSynthesis", "recallFor",
               "summaryMaterialVersion", "discoverableTools", "admittedTools",
               "skillDisclosure", "catalogSkills"}
    if private.intersection(request):
        # Input, synthesis flag, candidate link, filter version, the
        # deferred-directory ceiling, the admitted fingerprints, the frozen
        # skill catalog, and the disclosed skill tags are dispatch facts.
        # They never become protocol input.
        request = {key: value for key, value in request.items()
                   if key not in private}
    selected = _preselected_skills(session, request)
    if selected is not None:
        names = [source for source in names if source in selected]
    else:
        catalog = request.get("catalogSkills")
        if isinstance(catalog, list):
            disclosed = set(catalog)
            names = [source for source in names if source not in disclosed]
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
