"""Resolve fact scopes inside an already selected, fixed records path.

This is metadata interpretation, not authorization or branch selection. Frozen
request owners give logical keys; opening metadata and frozen parents preserve
old root lifecycles after recovery. No latest id can rename an original call.
"""

from ...errors import ServiceError
from . import snapshot

_MAIN = "conversation:main"
_ROOT = "conversation:investigation:"


def selected_calls(records, scope) -> list:
    """Return `(original call, real conversation id, program root or None)`.

    The caller can use each callRef to retrieve the same producer from its
    fixed records for authorization. This function grants no material access.
    """
    _check_scope(scope)
    index = _Scope(records)
    canonical, main_turn = index.input(scope["requestId"])
    kind = records["session"].get("kind")
    if kind == "interactive" and "conversationId" in scope:
        target = index.conversation(scope["conversationId"], canonical, main_turn)
        root = None
    elif kind in ("workflow", "loop") and "investigationRef" in scope:
        root = scope["investigationRef"]
        index.program(root, canonical)
        target = None
    else:
        raise _forbidden()
    rows = []
    for ref, call in snapshot.calls(records).items():
        if records.get(snapshot.CALL_PREFIX + ref) is not call:
            raise snapshot.corrupt()
        turn = _text(call, "turnId")
        if turn not in index.turns:
            raise snapshot.corrupt()
        owner = index.owners.get(turn)
        if owner is None:
            raise snapshot.corrupt()
        if call.get("requestId") != owner["submissionId"]:
            raise snapshot.corrupt()
        if owner["submissionId"] != canonical:
            continue
        key = owner["conversationKey"]
        if target is not None and (key, turn) != target:
            continue
        cid = index.identity(key, turn, canonical)
        tree = index.tree(key, turn, cid, canonical)
        if root is not None and tree[0] != root:
            continue
        rows.append((call, cid, root))
    return rows


def _check_scope(scope) -> None:
    if (not isinstance(scope, dict)
            or set(scope) not in ({"requestId", "conversationId"},
                                  {"requestId", "investigationRef"})
            or any(not isinstance(value, str) or not value
                   for value in scope.values())):
        raise ServiceError("invalid-fact-scope", 400)


def _forbidden() -> ServiceError:
    return ServiceError("investigation-forbidden", 403)


def _text(record, field) -> str:
    value = record.get(field) if isinstance(record, dict) else None
    if not isinstance(value, str) or not value:
        raise snapshot.corrupt()
    return value


class _Scope:
    """The original ownership and identity metadata of one projection call."""

    def __init__(self, records):
        snapshot.identity(records)
        self.records = records
        self.inputs = snapshot.inputs(records)
        self.turns = snapshot.turns(records)
        self.conversations = snapshot.conversations(records)
        self.owners = {}
        requests = snapshot.requests(records)
        for ref, request in requests.items():
            if request.get("origin") == "manual-compaction":
                snapshot.manual_owner(records, ref, request)
                continue
            owner = snapshot.owner(requests, request)
            tid, key = owner["turnId"], owner["conversationKey"]
            if (tid is None) != (key is None):
                raise snapshot.corrupt()
            if tid is None:
                continue
            self.turn(tid, owner["submissionId"])
            if key not in self.conversations:
                raise snapshot.corrupt()
            known = self.owners.setdefault(tid, owner)
            if known != owner:
                raise snapshot.corrupt()

    def input(self, request_id) -> tuple:
        item = self.inputs.get(request_id)
        if item is None:
            raise _forbidden()
        if self.records.get(snapshot.INPUT_PREFIX + request_id) is not item:
            raise snapshot.corrupt()
        status = item.get("status")
        tid = item.get("turnId")
        if status in ("queued", "pending", "discarded"):
            # Pending names a target turn but has not joined it. A discard
            # before claim may keep that turn id and still has no main range.
            if status == "queued" and tid is not None:
                raise snapshot.corrupt()
            if status == "pending" and (not isinstance(tid, str) or not tid):
                raise snapshot.corrupt()
            if (status == "discarded" and (tid is not None or item.get("interrupt") is not None)
                    and (not isinstance(tid, str) or not tid)):
                raise snapshot.corrupt()
            return request_id, None
        if tid is None:
            # Queued/discarded inputs never acquire a main conversation merely
            # because the fixed path contains another input's main carrier.
            return request_id, None
        if not isinstance(tid, str) or tid not in self.turns:
            raise snapshot.corrupt()
        canonical = _text(self.turns[tid], "requestId")
        self.turn(tid, canonical)
        original = self.inputs[canonical]
        if original.get("turnId") != tid:
            raise snapshot.corrupt()
        return canonical, tid

    def turn(self, tid, canonical) -> None:
        turn = self.turns.get(tid)
        if (turn is None or _text(turn, "requestId") != canonical
                or canonical not in self.inputs
                or self.records.get(snapshot.INPUT_PREFIX + canonical)
                is not self.inputs[canonical]):
            raise snapshot.corrupt()

    def record(self, key) -> dict:
        record = self.conversations.get(key)
        if (record is None or self.records.get(key) is not record
                or record.get("key") != key):
            raise snapshot.corrupt()
        _text(record, "conversationId")
        return record

    def identity(self, key, tid, canonical) -> str:
        """Resolve a turn through its original key, never through a cid alias."""
        self.turn(tid, canonical)
        record = self.record(key)
        if key == _MAIN:
            if self.inputs[canonical].get("turnId") != tid:
                raise snapshot.corrupt()
            return record["conversationId"]
        current_turn = _text(record, "turnId")
        self.turn(current_turn, canonical)
        candidates = set()
        if current_turn == tid:
            candidates.add(record["conversationId"])
        elif not key.startswith(_ROOT) or record.get("parent") is not None:
            raise snapshot.corrupt()
        for child in self.conversations.values():
            parent = child.get("parent")
            if (isinstance(parent, dict)
                    and parent.get("conversationKey") == key
                    and parent.get("turnId") == tid):
                candidates.add(_text(parent, "conversationId"))
        opening = set()
        for journal_key, message in self.records.items():
            if not journal_key.startswith("message:"):
                continue
            cid, separator, ordinal = journal_key[len("message:"):].rpartition(":")
            if (separator and ordinal == "1" and isinstance(message, dict)
                    and message.get("turnId") == tid):
                if message.get("index") != 1 or not cid:
                    raise snapshot.corrupt()
                opening.add(cid)
        if current_turn != tid:
            if len(opening) != 1:
                raise snapshot.corrupt()
            candidates.update(opening)
        elif opening and opening != candidates:
            raise snapshot.corrupt()
        if len(candidates) != 1:
            raise snapshot.corrupt()
        cid = next(iter(candidates))
        if any(other_key != key and other.get("conversationId") == cid
               for other_key, other in self.conversations.items()):
            raise snapshot.corrupt()
        return cid

    def tree(self, key, tid, cid, canonical) -> tuple:
        """Follow frozen parent keys and lifecycle identities to one real root."""
        seen = set()
        while True:
            if key in seen or self.identity(key, tid, canonical) != cid:
                raise snapshot.corrupt()
            seen.add(key)
            record = self.record(key)
            parent = record.get("parent")
            if parent is None:
                if key != _MAIN and not key.startswith(_ROOT):
                    raise snapshot.corrupt()
                return key, tid
            if key == _MAIN or not isinstance(parent, dict):
                raise snapshot.corrupt()
            key = _text(parent, "conversationKey")
            tid = _text(parent, "turnId")
            cid = _text(parent, "conversationId")

    def conversation(self, cid, canonical, main_turn) -> tuple:
        if main_turn is None:
            raise _forbidden()
        matches = [(key, record) for key, record in self.conversations.items()
                   if record.get("conversationId") == cid]
        if not matches:
            raise _forbidden()
        if len(matches) != 1:
            raise snapshot.corrupt()
        key, record = matches[0]
        if key == _MAIN:
            if self.identity(key, main_turn, canonical) != cid:
                raise snapshot.corrupt()
            return key, main_turn
        tid = _text(record, "turnId")
        # A well-formed but foreign conversation is a forbidden scope, not a
        # legal empty page and not damaged ownership in the requested tree.
        turn = self.turns.get(tid)
        if turn is None:
            raise snapshot.corrupt()
        if turn.get("requestId") != canonical:
            raise _forbidden()
        if self.tree(key, tid, cid, canonical) != (_MAIN, main_turn):
            raise _forbidden()
        return key, tid

    def program(self, key, canonical) -> None:
        record = self.conversations.get(key)
        if (not key.startswith(_ROOT) or record is None
                or record.get("parent") is not None):
            raise _forbidden()
        self.record(key)
        tid = _text(record, "turnId")
        turn = self.turns.get(tid)
        if turn is None:
            raise snapshot.corrupt()
        if turn.get("requestId") != canonical:
            raise _forbidden()
        self.tree(key, tid, record["conversationId"], canonical)
