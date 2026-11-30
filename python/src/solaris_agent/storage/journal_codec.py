"""Journal line decoding, change validation, codec reference collection, and lazy record view."""

import copy
import json
import re

from ..errors import ServiceError

MAX_RECORD_BYTES = 1024 * 1024
_VALID_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]*$")
_ABSENT = object()
_DELETED_KEY = "deleted"


def _corrupt() -> ServiceError:
    return ServiceError("corrupt-session", 503)


class _DigestDrift(Exception):
    """The open-side codec derived a different logical value than the publisher."""


def _valid_change(change) -> None:
    if not isinstance(change, dict) or "value" not in change:
        raise ServiceError("invalid-change")
    identifier = change.get("id")
    if not isinstance(identifier, str) or identifier in (".", ".."):
        raise ServiceError("invalid-change")
    if _VALID_ID.fullmatch(identifier) is None:
        raise ServiceError("invalid-change")


def _isolate(value):
    """Return one caller-owned JSON value. Primitives share no mutable state."""
    if value is None or type(value) in (str, int, float, bool):
        return value
    return copy.deepcopy(value)


def _published_values(changes: list[dict]) -> tuple[tuple[str, object], ...]:
    """Copy logical values once, before a later encode can rewrite the batch."""
    return tuple((change["id"], _isolate(change["value"])) for change in changes)


def _decode(line: str, expected_seq: int) -> dict:
    """Parse one replayed line; any deviation from the batch shape is corruption."""
    try:
        row = json.loads(line)
    except ValueError:
        raise _corrupt() from None
    if not isinstance(row, dict) or type(row.get("version")) is not int or row["version"] != 1:
        raise _corrupt()
    if type(row.get("seq")) is not int or row["seq"] != expected_seq:
        raise _corrupt()
    if not isinstance(row.get("changes"), list):
        raise _corrupt()
    for change in row["changes"]:
        if not isinstance(change, dict) or not isinstance(change.get("id"), str) or "value" not in change:
            raise _corrupt()
    return row


def _nonempty(value) -> bool:
    return isinstance(value, str) and value != ""


def _collect_codec_refs(changes) -> tuple[set, bool]:
    """Record ids one batch's codec validation may look up, plus a timeline flag.

    Mirrors the lookups in ``response.decode`` / ``response.encode``. The
    workflow cache's continuation check walks the timeline, so its caller adds
    the complete timeline set.
    """
    ids = set()
    needs_timeline = False
    for change in changes:
        identifier, value = change["id"], change["value"]
        if not isinstance(value, dict):
            continue
        if identifier.startswith("request:"):
            messages = value.get("messages")
            if not isinstance(messages, list):
                continue
            owner = value.get("owner")
            owner_cid = owner.get("conversationId") if isinstance(owner, dict) else None
            source = value.get("historySource")
            located = None
            if (isinstance(source, dict) and _nonempty(source.get("conversationKey"))
                    and _nonempty(source.get("conversationId"))):
                located = (source["conversationKey"], source["conversationId"])
            for message in messages:
                if not isinstance(message, dict) or not _nonempty(message.get("responseRef")):
                    continue
                if _nonempty(owner_cid) and type(message.get("index")) is int:
                    ids.add(f"conv:{owner_cid}:msg:{message['index']}")
                elif located is not None and type(message.get("index")) is int:
                    key, cid = located
                    if key == "conversation":
                        ids.add(f"message:{message['index']}")
                    else:
                        ids.add(f"message:{cid}:{message['index']}")
                ids.add("request:" + message["responseRef"])
        elif identifier.startswith("attempt:") and "responseRef" in value:
            rest = identifier[len("attempt:"):]
            colon = rest.rfind(":")
            ids.add("request:" + (rest if colon < 0 else rest[:colon]))
        elif (identifier.startswith("message:") or ":msg:" in identifier) and _nonempty(value.get("responseRef")):
            ids.add("request:" + value["responseRef"])
        elif (identifier.startswith("turn:") or ":turn:" in identifier) and "responseRef" in value and _nonempty(value.get("responseRef")):
            ids.add("request:" + value["responseRef"])
        elif identifier == "workflow":
            requests = value.get("requests")
            if isinstance(requests, dict):
                for entry in requests.values():
                    if isinstance(entry, dict) and _nonempty(entry.get("responseRef")):
                        ids.add("request:" + entry["responseRef"])
                        needs_timeline = True
            if _nonempty(value.get("inputRef")):
                ids.add("input:" + value["inputRef"])
            ids.add("session")
    return ids, needs_timeline


class _LazyRecords(dict):
    """Hydrate-path record map. Keys and membership do not materialize.

    ``get`` resolves one id. During the restore window, iteration yields the
    parsed physical value of each id's latest line (no codec, no closed body).
    After that window, iteration resolves each id the way ``get`` does.
    A dict subclass is required: snapshot code checks ``isinstance(records, dict)``
    and ``dict(records)`` follows ``items``.
    """

    def __init__(self, journal):
        super().__init__()
        self._journal = journal

    def peek(self, key):
        if super().__contains__(key):
            return super().__getitem__(key)
        return _ABSENT

    def clear_backing(self) -> None:
        super().clear()

    def __contains__(self, key) -> bool:
        fast = self._journal.fast
        return super().__contains__(key) or (fast is not None and key in fast["keyset"])

    def __getitem__(self, key):
        if super().__contains__(key):
            return super().__getitem__(key)
        value = self.get(key, _ABSENT)
        if value is _ABSENT:
            raise KeyError(key)
        return value

    def get(self, key, default=None):
        if super().__contains__(key):
            return super().__getitem__(key)
        fast = self._journal.fast
        if fast is None or key not in fast["keyset"]:
            return default
        value = self._journal._after_drift(lambda: self._journal._record_value(key))
        return default if value is _ABSENT else value

    def __setitem__(self, key, value) -> None:
        fast = self._journal.fast
        if fast is not None and not super().__contains__(key) and key not in fast["keyset"]:
            fast["keyset"].add(key)
            fast["key_order"].append(key)
        super().__setitem__(key, value)

    def __len__(self) -> int:
        fast = self._journal.fast
        return super().__len__() if fast is None else len(fast["keyset"])

    def __iter__(self):
        fast = self._journal.fast
        if fast is None:
            return super().__iter__()
        return iter(fast["key_order"])

    def keys(self):
        fast = self._journal.fast
        if fast is None:
            return super().keys()
        return list(fast["key_order"])

    def items(self):
        if self._journal.fast is None:
            return super().items()
        return list(self._journal._journal_entries())

    def values(self):
        if self._journal.fast is None:
            return super().values()
        return [value for _, value in self.items()]

    def __eq__(self, other):
        # Dict equality reads the backing table and would miss unmaterialized
        # ids. Compare the logical keyspace, including during the restore window.
        if not isinstance(other, dict):
            return NotImplemented
        if self._journal.fast is None:
            return dict.__eq__(self, other)
        if len(other) != len(self):
            return False
        for identifier in self._journal.fast["key_order"]:
            value = self._journal._after_drift(
                lambda identifier=identifier: self._journal._record_value(identifier))
            if value is _ABSENT or other.get(identifier, _ABSENT) != value:
                return False
        return True
