"""Lazy tool metadata from one fixed records path and ordinary runtime.

Session owns capture, current authorization, notifications and lifecycle. This
iterator only interprets original identities and saved fields; it reads no
artifacts, parses no arguments and never copies or serializes tool bodies.
"""

import hashlib
import re
from collections.abc import Iterator

from ...errors import ServiceError
from . import activity, facts, snapshot

_ARGUMENTS_MARKER = re.compile(
    r'\{"argumentsRef":"[0-9a-f]{64}","bytes":(?:0|[1-9][0-9]*)\}')


def iter_tool_events(records, commit_seq, *, runtime=None,
                     conversation_id=None, call_refs=None) -> Iterator[dict]:
    """Yield fixed eleven-field events in original call or supplied ref order.

    A selected call is interpreted only when reached. Global frozen ownership
    and lifecycle bindings are checked first, so laziness cannot hide damaged
    identities. Supplied refs select existing calls once, without a cache or
    synthetic deletion events; an unknown conversation remains a scope error.
    """
    yield from _ToolEventCursor(
        records, commit_seq, runtime=runtime,
        conversation_id=conversation_id, call_refs=call_refs)


class _ToolEventCursor:
    """One fixed projection with scalar selection and an exact remaining count.

    The watch owner can release a whole notification immediately after its last
    delivery, including an empty initial set, without looking ahead at another
    event's fields. Only this surface owner resolves tool identity and scope.
    """

    def __init__(self, records, commit_seq, *, runtime=None,
                 conversation_id=None, call_refs=None):
        if conversation_id is not None and (
                not isinstance(conversation_id, str) or not conversation_id):
            raise ServiceError("invalid-activity-scope", 400)
        if call_refs is not None and (
                not isinstance(call_refs, (tuple, list))
                or any(not isinstance(ref, str) or not ref for ref in call_refs)):
            raise ServiceError("invalid-input", 400)
        identity = snapshot.identity(records)
        inputs = snapshot.inputs(records)
        turns = snapshot.turns(records)
        requests = snapshot.requests(records)
        calls = snapshot.calls(records)
        conversations = snapshot.conversations(records)
        bindings = activity._bindings(
            records, inputs, turns, requests, conversations)
        owners = _call_owners(records, inputs, turns, calls, bindings)
        selected_input = activity._loop_input(records, inputs)
        visible = activity._visible_conversations(
            conversations, turns, selected_input)
        visible_ids = {record["conversationId"] for record in visible.values()}
        if conversation_id is not None and conversation_id not in visible_ids:
            raise ServiceError("conversation-not-found", 404)
        self._active = facts._active(runtime)
        selected = []
        for ref in _refs(records, calls, call_refs):
            call = calls[ref]
            owner, cid = owners[call["turnId"]]
            if (cid not in visible_ids
                    or (conversation_id is not None and cid != conversation_id)
                    or (selected_input is not None
                        and owner["submissionId"] != selected_input)):
                continue
            selected.append((ref, cid, call["turnId"]))
        self._selected = tuple(selected)
        self._position = 0
        self._records = records
        self._commit_seq = commit_seq
        self._session_id = identity["sessionId"]

    @property
    def remaining(self) -> int:
        return len(self._selected) - self._position

    def __iter__(self):
        return self

    def __next__(self) -> dict:
        if not self.remaining:
            raise StopIteration
        ref, cid, turn = self._selected[self._position]
        call = self._records[snapshot.CALL_PREFIX + ref]
        result = {
            "type": "tool", "sessionId": self._session_id,
            "commitSeq": self._commit_seq, "conversationId": cid,
            "turnId": turn, "callRef": ref,
            "name": facts._name(call),
            "status": facts._status(self._records, call, cid, self._active),
            "startedAt": _saved_time(call, "startedAt"),
            "finishedAt": _saved_time(call, "finishedAt"),
            "argsDigest": _args_digest(call),
        }
        self._position += 1
        return result


def _call_owners(records, inputs, turns, calls, bindings) -> dict:
    """Every call must agree with its original frozen turn/input/CID owner."""
    owners = {}
    for owner, cid in bindings.values():
        tid, key = owner["turnId"], owner["conversationKey"]
        if (tid is None) != (key is None):
            raise snapshot.corrupt()
        if tid is None:
            continue
        rid = owner["submissionId"]
        if (turns[tid].get("requestId") != rid
                or records.get(snapshot.INPUT_PREFIX + rid) is not inputs[rid]):
            raise snapshot.corrupt()
        known = owners.setdefault(tid, (owner, cid))
        if known != (owner, cid):
            raise snapshot.corrupt()
    for ref, call in calls.items():
        tid = call.get("turnId")
        if (records.get(snapshot.CALL_PREFIX + ref) is not call
                or not isinstance(tid, str) or tid not in owners
                or call.get("requestId") != owners[tid][0]["submissionId"]):
            raise snapshot.corrupt()
    return owners


def _refs(records, calls, call_refs) -> Iterator[str]:
    """Keep physical first insertion or notification order, never ref sorting."""
    if call_refs is None:
        for key in records:
            if key.startswith(snapshot.CALL_PREFIX):
                yield key[len(snapshot.CALL_PREFIX):]
        return
    seen = set()
    for ref in call_refs:
        if ref in calls and ref not in seen:
            seen.add(ref)
            yield ref


def _saved_time(call, field) -> str | None:
    value = call.get(field)
    if value is not None:
        activity._timestamp(value)
    return value


def _args_digest(call) -> str | None:
    if "argsDigest" in call:
        digest = call["argsDigest"]
        if (not isinstance(digest, str)
                or facts._SHA256.fullmatch(digest) is None):
            raise snapshot.corrupt()
        return digest
    raw = call.get("rawArguments")
    if not isinstance(raw, str) or _ARGUMENTS_MARKER.fullmatch(raw) is not None:
        return None
    try:
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()
    except UnicodeError:
        raise snapshot.corrupt() from None
