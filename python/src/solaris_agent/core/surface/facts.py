"""Tool facts: bounded, read-only pages of committed calls over one snapshot.

Each fact carries the call's identity, its public status and the validated
argument snapshot in the form the writer already bounded it (inline, or a
content-addressed marker turned into a reference). The result value is never
inlined: the fact carries a reference — callRef, field, byte length and content
address — which is also the shard entry for a later authorized read of the
original value.

Statuses use the public fact vocabulary of the tool-conversations contract. A
call record still marked `running` is published as `running` only while the
caller's runtime summary lists that dispatch; otherwise its outcome is
`unknown`, never a guessed success and never a guessed non-execution.
"""

import hashlib

from ...errors import ServiceError
from ...util.json_copy import clone
from ..tool.evidence import serialize
from . import snapshot

DEFAULT_LIMIT = 50
MAX_LIMIT = 100
SCOPE_KEYS = ("turnId", "conversationId", "investigationRef")
_PREPARED_KEYS = ("preparedRef", "bytes")
_EVIDENCE_KEYS = ("artifactRef", "bytes")


def tool_facts(records, commit_seq, *, scope=None, runtime=None, cursor=0,
               limit=DEFAULT_LIMIT) -> dict:
    """Project one bounded page of committed tool facts.

    `scope` narrows the page to one turn, one conversation or one investigation.
    An unknown or empty scope key is refused: a filter this projection silently
    ignored would widen the read. `cursor` is the offset into the ordered facts
    of this fixed snapshot and `nextCursor` continues after the page, so a
    resumed page keeps reading the same commit boundary.
    """
    if (type(cursor) is not int or cursor < 0
            or type(limit) is not int or not 1 <= limit <= MAX_LIMIT):
        raise ServiceError("invalid-input", 400)
    filters = _scope(scope)
    active = frozenset(snapshot.runtime_list(runtime, "active_tool_calls"))
    facts = _facts(records, filters, active)
    page = facts[cursor:cursor + limit]
    return {"untilCommit": commit_seq, "items": page,
            "nextCursor": cursor + limit if len(facts) > cursor + limit else None}


def _scope(scope) -> dict:
    """Read one fact scope: exactly the declarable narrowing keys."""
    filters = {name: None for name in SCOPE_KEYS}
    if scope is None:
        return filters
    if not isinstance(scope, dict) or set(scope) - set(SCOPE_KEYS):
        raise ServiceError("invalid-input", 400)
    for name, value in scope.items():
        if not isinstance(value, str) or not value:
            raise ServiceError("invalid-input", 400)
        filters[name] = value
    return filters


def _facts(records, filters, active) -> list:
    """Every committed call fact in one scope, ordered by call reference."""
    calls = snapshot.calls(records)
    conversations = snapshot.conversations(records)
    by_turn = snapshot.turn_conversations(snapshot.requests(records))
    items = []
    for ref in sorted(calls):
        call = calls[ref]
        turn_id = _turn_id(call)
        conversation = _conversation(conversations, by_turn, turn_id)
        if filters["turnId"] is not None and turn_id != filters["turnId"]:
            continue
        if (filters["conversationId"] is not None
                and conversation != filters["conversationId"]):
            continue
        items.append(_fact(call, conversation, filters["investigationRef"], active))
    return items


def _turn_id(call) -> str:
    """The turn one committed call was issued in."""
    turn_id = call.get("turnId") if isinstance(call, dict) else None
    if not isinstance(turn_id, str) or not turn_id:
        raise snapshot.corrupt()
    return turn_id


def _conversation(conversations, by_turn, turn_id) -> str | None:
    """The real conversation id of one turn; None when it has no conversation."""
    key = by_turn.get(turn_id)
    if key is None:
        return None
    record = conversations.get(key)
    if record is None:
        raise snapshot.corrupt()
    return record["conversationId"]


def _fact(call, conversation, investigation_ref, active) -> dict:
    """One public fact: identity, status, bounded arguments, result reference."""
    item = {"callRef": call["callRef"], "name": _name(call),
            "status": _status(call, active), "turnId": _turn_id(call)}
    if conversation is not None:
        item["conversationId"] = conversation
    if investigation_ref is not None:
        item["investigationRef"] = investigation_ref
    error = call.get("error")
    if error is not None:
        item["code"] = _error_code(error)
    prepared = _prepared(call)
    if prepared is not None:
        item["prepared"] = prepared
    evidence = _evidence(call)
    if evidence is not None:
        item["evidence"] = evidence
    return item


def _name(call) -> str:
    """The tool identity one committed call names."""
    name = call.get("name")
    if not isinstance(name, str) or not name:
        raise snapshot.corrupt()
    return name


def _error_code(error) -> str:
    """The closing reason a failed or refused call carries."""
    code = error.get("code") if isinstance(error, dict) else None
    if not isinstance(code, str) or not code:
        raise snapshot.corrupt()
    return code


def _status(call, active) -> str:
    """The public fact status of one committed call.

    A stored `running` is only a dispatch; the fact is running while the runtime
    summary still lists it and unknown once the dispatch is gone. A stop closes
    a running call as failed with the stopping cause, which surfaces as
    `cancelled` rather than a business failure.
    """
    status = call.get("status")
    if status == "running":
        return "running" if call["callRef"] in active else "unknown"
    if status == "succeeded":
        return "completed"
    if status == "not-executed":
        return "not-executed"
    if status == "failed":
        return ("cancelled" if _error_code(call.get("error")) == "cancelled"
                else "failed")
    raise snapshot.corrupt()


def _prepared(call) -> dict | None:
    """The validated argument snapshot: inline as stored, or one reference.

    The writer already bounded this value — inline within its own limit, a
    content-addressed marker beyond it — so the projection republishes exactly
    what was committed instead of applying a second bound.
    """
    value = call.get("prepared")
    if value is None:
        return None
    marker = _marker(value, _PREPARED_KEYS, "preparedRef")
    if marker is not None:
        return {"ref": _ref(call["callRef"], "arguments", marker[1], marker[0])}
    return {"value": clone(value)}


def _evidence(call) -> dict | None:
    """The result reference and its shard entry; the stored value never rides along."""
    saved = call.get("evidence")
    if saved is None:
        return None
    if not isinstance(saved, dict):
        raise snapshot.corrupt()
    marker = _marker(saved, _EVIDENCE_KEYS, "artifactRef")
    if marker is not None:
        return {"ref": _ref(call["callRef"], "evidence", marker[1], marker[0])}
    if set(saved) != {"value"}:
        raise snapshot.corrupt()
    data = _stored_bytes(saved["value"])
    return {"ref": _ref(call["callRef"], "evidence", len(data),
                        hashlib.sha256(data).hexdigest())}


def _stored_bytes(value) -> bytes:
    """The stored form of one evidence value: the writer's canonical bytes."""
    try:
        return serialize(value)
    except ServiceError:
        raise snapshot.corrupt() from None


def _marker(value, keys, reference) -> tuple | None:
    """Read one content-addressed marker exactly as the writer shaped it."""
    if not isinstance(value, dict) or set(value) != set(keys):
        return None
    ref = value.get(reference)
    size = value.get("bytes")
    if not isinstance(ref, str) or not ref or type(size) is not int or size < 0:
        return None
    return ref, size


def _ref(call_ref, field, size, digest) -> dict:
    """One value reference: shard-entry identity, byte length, content address."""
    if type(size) is not int or size < 0 or not isinstance(digest, str):
        raise snapshot.corrupt()
    return {"callRef": call_ref, "field": field, "bytes": size, "sha256": digest}
