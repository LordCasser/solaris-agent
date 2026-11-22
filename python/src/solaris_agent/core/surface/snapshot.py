"""One fixed records snapshot read as projection inputs.

A surface projection is a pure function of committed records plus a runtime
summary. This module is the only place that knows which journal key prefix
carries which kind of fact and how one frozen request's owner is resolved
through its summary chain; the projections above it read no session object,
authorize nothing and write nothing.

The journal key carries the identity of the fact it stores: a request is
`request:<requestRef>`, an attempt is `attempt:<requestRef>:<number>`. A value
field of the same name must agree with its key when it is present; a
disagreement is a damaged session, not a second identity. Older journals store
an attempt under `attempt:<requestRef>` with no ordinal; that form stays
readable and takes its ordinal from the record. When both forms of one identity
exist, the suffixed record wins, a superseded pending form is not a fact, and
two settled forms that disagree are damage rather than a silent choice between
them. A record of a selected kind that is not an object, or that lacks the
ordinal its key did not supply, raises corrupt-session instead of disappearing
from the read: a silently skipped attempt would silently change a usage total.
"""

import re

from ...errors import ServiceError
from ..conversation import RECORD_KEY

SESSION_KEY = "session"
INPUT_PREFIX = "input:"
TURN_PREFIX = "turn:"
REQUEST_PREFIX = "request:"
ATTEMPT_PREFIX = "attempt:"
CALL_PREFIX = "call:"
CONVERSATION_PREFIX = "conversation:"

_MAX_ATTEMPT_NUMBER = 9007199254740991

_ORDINAL = re.compile(r"[1-9][0-9]*")
_RUNTIME_LISTS = (list, tuple, set, frozenset)


def corrupt() -> ServiceError:
    """The one error a damaged snapshot raises; never a bare lookup failure."""
    return ServiceError("corrupt-session", 503)


def identity(records) -> dict:
    """The committed session identity every read echoes: channel and sessionId."""
    record = records.get(SESSION_KEY) if isinstance(records, dict) else None
    if not isinstance(record, dict):
        raise corrupt()
    session_id = record.get("sessionId")
    channel = record.get("channel")
    if not isinstance(session_id, str) or not isinstance(channel, str):
        raise corrupt()
    return {"sessionId": session_id, "channel": channel}


def _pairs(records, prefix) -> list:
    """Every `(journal key, record)` of one kind, ordered by journal key."""
    if not isinstance(records, dict):
        raise corrupt()
    return [(key, value) for key, value in sorted(records.items())
            if key.startswith(prefix)]


def _rows(records, prefix) -> list:
    """Every record value of one kind, in journal-key order."""
    return [value for _, value in _pairs(records, prefix)]


def _index(records, prefix, field) -> dict:
    """One kind indexed by its record-carried identity; duplicates are damage."""
    index = {}
    for value in _rows(records, prefix):
        if not isinstance(value, dict):
            raise corrupt()
        key = value.get(field)
        if not isinstance(key, str) or not key or key in index:
            raise corrupt()
        index[key] = value
    return index


def _key_ref(key, prefix) -> str:
    """The non-empty identity a prefixed journal key carries."""
    ref = key[len(prefix):]
    if not ref:
        raise corrupt()
    return ref


def _agrees(value, field, identity) -> None:
    """A same-name value field must agree with its key; absence is fine."""
    if field not in value:
        return
    given = value[field]
    if not isinstance(given, str) or given != identity:
        raise corrupt()


def _attempt_number(value) -> int:
    """The ordinal an attempt record carries; a suffixed key must agree."""
    if not isinstance(value, dict):
        raise corrupt()
    number = value.get("number")
    if type(number) is not int or not 1 <= number <= _MAX_ATTEMPT_NUMBER:
        raise corrupt()
    return number


def _authoritative(forms) -> dict:
    """The authoritative record of one attempt identity.

    The suffixed form wins; a superseded pending form is not a fact, and two
    settled forms that disagree are damage rather than a silent choice.
    """
    chosen = next((value for number, value in forms if number is not None),
                  forms[0][1])
    for _, value in forms:
        if value is chosen:
            continue
        if (chosen.get("status") == "pending"
                or value.get("status") == "pending"):
            continue
        if value != chosen:
            raise corrupt()
    return chosen


def parse_attempt_key(key) -> tuple[str, int | None]:
    """Split one attempt journal key into its reference and optional ordinal.

    The ordinal is split at the last colon, so a reference that itself contains
    a colon still separates from its trailing number. A legacy key without a
    suffix has no ordinal of its own: the record supplies it.
    """
    rest = key[len(ATTEMPT_PREFIX):]
    colon = rest.rfind(":")
    if colon < 0:
        return _key_ref(key, ATTEMPT_PREFIX), None
    ref = rest[:colon]
    ordinal = rest[colon + 1:]
    if not ref or _ORDINAL.fullmatch(ordinal) is None:
        raise corrupt()
    number = int(ordinal)
    if number > _MAX_ATTEMPT_NUMBER:
        raise corrupt()
    return ref, number


def inputs(records) -> dict:
    """Committed inputs by request id."""
    return _index(records, INPUT_PREFIX, "requestId")


def turns(records) -> dict:
    """Committed turns by turn id, each agreeing with the id its key carries."""
    index = {}
    for key, value in _pairs(records, TURN_PREFIX):
        ref = _key_ref(key, TURN_PREFIX)
        if not isinstance(value, dict) or value.get("turnId") != ref:
            raise corrupt()
        index[ref] = value
    return index


def requests(records) -> dict:
    """Frozen requests by the request reference their journal key carries."""
    index = {}
    for key, value in _pairs(records, REQUEST_PREFIX):
        ref = _key_ref(key, REQUEST_PREFIX)
        if not isinstance(value, dict):
            raise corrupt()
        _agrees(value, "requestRef", ref)
        index[ref] = value
    return index


def calls(records) -> dict:
    """Committed tool calls by call reference."""
    return _index(records, CALL_PREFIX, "callRef")


def conversations(records) -> dict:
    """Committed conversations by their public conversation key.

    The public key is the record's own `key` (the value the journal stores it
    under), so a request owner, an investigation reference and a fact all name
    the same conversation with one identity.
    """
    index = {}
    for key, value in _pairs(records, CONVERSATION_PREFIX):
        if not isinstance(value, dict):
            raise corrupt()
        if not isinstance(value.get("conversationId"), str):
            raise corrupt()
        public = value.get("key", key)
        if not isinstance(public, str) or public in index:
            raise corrupt()
        index[public] = value
    return index


def attempts(records) -> dict:
    """Committed attempts by request reference, each list by attempt number.

    The journal key carries the attempt's identity; the record's own ordinal
    must match a suffixed key, and a legacy key takes it from the record. Both
    key forms of one identity collapse to the authoritative record before the
    per-request lists are built, so a retry keeps distinct attempts and a
    superseded pending half is never counted as a second one.
    """
    groups = {}
    for key, value in _pairs(records, ATTEMPT_PREFIX):
        ref, key_number = parse_attempt_key(key)
        number = _attempt_number(value)
        if key_number is not None and number != key_number:
            raise corrupt()
        _agrees(value, "requestRef", ref)
        groups.setdefault((ref, number), []).append((key_number, value))
    index = {}
    for (ref, _), forms in groups.items():
        index.setdefault(ref, []).append(_authoritative(forms))
    for items in index.values():
        items.sort(key=lambda attempt: attempt["number"])
    return index


def _owner(request) -> dict:
    """The persisted owner of one request: input id, turn and conversation key."""
    if not isinstance(request, dict) or not isinstance(request.get("owner"), dict):
        raise corrupt()
    owner = request["owner"]
    submission = owner.get("submissionId")
    turn_id = owner.get("turnId")
    conversation = owner.get("conversationKey")
    if not isinstance(submission, str) or not submission:
        raise corrupt()
    if turn_id is not None and not isinstance(turn_id, str):
        raise corrupt()
    if conversation is not None and not isinstance(conversation, str):
        raise corrupt()
    return {"submissionId": submission, "turnId": turn_id,
            "conversationKey": conversation}


def manual_owner(records, ref, request) -> dict:
    """The operation that owns one manual summary. No business input.

    The owner is exactly ``operationId`` plus ``conversationKey``
    ``conversation``. An empty owner, a borrowed ``interactive-turn``, or a
    summary that does not name this operation is a damaged record.
    """
    owner_value = request.get("owner") if isinstance(request, dict) else None
    operation_id = owner_value.get("operationId") if isinstance(owner_value, dict) else None
    if (not isinstance(request, dict)
            or request.get("origin") != "manual-compaction"
            or request.get("purpose") != "summary"
            or not isinstance(owner_value, dict)
            or set(owner_value) != {"operationId", "conversationKey"}
            or not isinstance(operation_id, str) or not operation_id
            or owner_value.get("conversationKey") != "conversation"
            or request.get("summaryFor") != "manual:" + operation_id):
        raise corrupt()
    operation = records.get("compaction-op:" + operation_id)
    span = records.get("compaction:" + request["summaryFor"])
    conversation = records.get(RECORD_KEY)
    history_id = conversation.get("conversationId") if isinstance(conversation, dict) else None
    if (not isinstance(operation, dict)
            or operation.get("operationId") != operation_id
            or operation.get("model") != request.get("model")
            or not isinstance(span, dict)
            or span.get("source") != request["summaryFor"]
            or span.get("summary") != ref
            or not isinstance(history_id, str) or not history_id
            or span.get("historyId") != history_id):
        raise corrupt()
    return {"operationId": operation_id, "conversationKey": "conversation",
            "turnId": None}


def owner(requests_index, request) -> dict:
    """The owner of one frozen request, following its summary chain.

    A manual compaction summary is owned by its operation. It is not a link
    to a business request, so the summary chain is not walked for it.

    A request's `owner` names the business input, turn and conversation it
    belongs to. A summary request belongs to the same origin as the request it
    serves, so its own owner must name that same input, turn and conversation;
    a broken chain or a disagreement is a damaged record, not an unattributed attempt.
    The execution class the sampling ran under is the separate `origin` field
    and is not resolved here: ownership follows the summary link, the
    execution class never does.
    """
    if isinstance(request, dict) and request.get("origin") == "manual-compaction":
        return _manual_shape(request)
    seen = set()
    current = request
    while True:
        resolved = _owner(current)
        source_ref = current.get("summaryFor")
        if source_ref is None:
            return resolved
        if not isinstance(source_ref, str) or source_ref in seen:
            raise corrupt()
        seen.add(source_ref)
        source = requests_index.get(source_ref)
        if source is None:
            raise corrupt()
        served = _owner(source)
        if resolved != served:
            raise corrupt()
        current = source


def _manual_shape(request) -> dict:
    """Shape-only manual owner. The record closure is ``manual_owner``."""
    owner_value = request.get("owner") if isinstance(request, dict) else None
    operation_id = owner_value.get("operationId") if isinstance(owner_value, dict) else None
    if (request.get("purpose") != "summary"
            or not isinstance(owner_value, dict)
            or set(owner_value) != {"operationId", "conversationKey"}
            or not isinstance(operation_id, str) or not operation_id
            or owner_value.get("conversationKey") != "conversation"
            or request.get("summaryFor") != "manual:" + operation_id):
        raise corrupt()
    return {"operationId": operation_id, "conversationKey": "conversation",
            "turnId": None}


def checked_owner(records, requests, request) -> dict:
    """Validate only the frozen ownership closure of a selected request."""
    if isinstance(request, dict) and request.get("origin") == "manual-compaction":
        ref = next((key for key, value in requests.items() if value is request), None)
        if ref is None:
            raise corrupt()
        return manual_owner(records, ref, request)
    resolved = owner(requests, request)
    check_recall_owner(records, requests, request, resolved)
    submission = resolved["submissionId"]
    item = records.get(INPUT_PREFIX + submission)
    if not isinstance(item, dict) or item.get("requestId") != submission:
        raise corrupt()
    turn_id = resolved["turnId"]
    if turn_id is not None:
        turn = records.get(TURN_PREFIX + turn_id)
        if (not isinstance(turn, dict) or turn.get("turnId") != turn_id
                or turn.get("requestId") != submission):
            raise corrupt()
    key = resolved["conversationKey"]
    if (turn_id is None) != (key is None):
        raise corrupt()
    if key == RECORD_KEY and item.get("turnId") != turn_id:
        raise corrupt()
    checked_conversation(records, key, submission)
    return resolved


def check_recall_owner(records, requests, request, resolved) -> None:
    """A recall request must name the answer and call it actually serves."""
    linked = "recallFor" in request
    if request.get("purpose") != "recall" and not linked:
        return
    if request.get("purpose") != "recall" or not linked:
        raise corrupt()
    from ..model.request import parse_recall_link

    link = parse_recall_link(request.get("recallFor"))
    source = requests.get(link["answerRef"])
    if not isinstance(source, dict) or source.get("purpose") != "answer":
        raise corrupt()
    if owner(requests, source) != resolved:
        raise corrupt()
    call = records.get("call:" + link["callRef"])
    if (not isinstance(call, dict) or call.get("callRef") != link["callRef"]
            or call.get("turnId") != resolved["turnId"]
            or call.get("requestId") != resolved["submissionId"]):
        raise corrupt()


def checked_conversation(records, key, submission) -> None:
    """Follow frozen parent keys; latest ids may change after root recovery."""
    seen = set()
    while key is not None:
        if key in seen:
            raise corrupt()
        seen.add(key)
        conversation = records.get(key)
        if (not key.startswith(CONVERSATION_PREFIX)
                or not isinstance(conversation, dict)
                or conversation.get("key") != key
                or not isinstance(conversation.get("conversationId"), str)
                or not conversation["conversationId"]):
            raise corrupt()
        current_turn = conversation.get("turnId")
        if current_turn is not None:
            if not isinstance(current_turn, str):
                raise corrupt()
            turn = records.get(TURN_PREFIX + current_turn)
            if (not isinstance(turn, dict)
                    or turn.get("turnId") != current_turn
                    or turn.get("requestId") != submission):
                raise corrupt()
        parent = conversation.get("parent")
        if parent is None:
            return
        if (not isinstance(parent, dict)
                or not isinstance(parent.get("conversationKey"), str)
                or not isinstance(parent.get("conversationId"), str)
                or not parent["conversationId"]
                or not isinstance(parent.get("turnId"), str)):
            raise corrupt()
        turn_id = parent["turnId"]
        turn = records.get(TURN_PREFIX + turn_id)
        if (not isinstance(turn, dict) or turn.get("turnId") != turn_id
                or turn.get("requestId") != submission):
            raise corrupt()
        key = parent["conversationKey"]


def conversation_id(conversations_index, owner) -> str | None:
    """The committed conversation id one request owner belongs to, if any."""
    key = owner["conversationKey"]
    if key is None:
        return None
    record = conversations_index.get(key)
    if record is None:
        raise corrupt()
    return record["conversationId"]


def turn_conversations(requests_index) -> dict:
    """The conversation key each frozen request attributes to its turn."""
    index = {}
    for request in requests_index.values():
        resolved = owner(requests_index, request)
        if resolved["turnId"] is None or resolved["conversationKey"] is None:
            continue
        known = index.setdefault(resolved["turnId"], resolved["conversationKey"])
        if known != resolved["conversationKey"]:
            raise corrupt()
    return index


def runtime_list(runtime, name) -> list:
    """One section of the caller's runtime summary; a missing one is empty.

    An absent section can only narrow a projection — a dispatch without a live
    entry reads as unknown and no preview is bound — so a missing runtime view
    is not an error. A present section that is not a collection is refused
    instead of being silently ignored.
    """
    value = runtime.get(name) if isinstance(runtime, dict) else None
    if value is None:
        return []
    if not isinstance(value, _RUNTIME_LISTS):
        raise ServiceError("invalid-input", 400)
    return list(value)
