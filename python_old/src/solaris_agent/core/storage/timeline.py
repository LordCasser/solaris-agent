"""Rebuildable immutable indexes; journal bytes remain the source of truth."""
from collections.abc import Mapping, MutableMapping
import json
from dataclasses import dataclass
from hashlib import blake2b

from ...errors import ServiceError


@dataclass(frozen=True, slots=True)
class Sequence:
    count: int
    height: int = 1
    entries: tuple = ()
    left: object = None
    right: object = None


def _branch(left, right):
    if left is None:
        return right
    if right is None:
        return left
    return Sequence(left.count + right.count, max(left.height, right.height) + 1, (), left, right)


def append(root, entry):
    if root is None:
        return Sequence(1, entries=(entry,))
    if root.entries:
        if root.count < 32:
            return Sequence(root.count + 1, entries=root.entries + (entry,))
        return _branch(root, Sequence(1, entries=(entry,)))
    right = append(root.right, entry)
    left = root.left
    if right.height > left.height + 1:
        if right.left.height > right.right.height:
            pivot = right.left
            return _branch(_branch(left, pivot.left), _branch(pivot.right, right.right))
        return _branch(_branch(left, right.left), right.right)
    return _branch(left, right)


def entries(root, start=0, stop=None):
    if root is None:
        return
    stop = root.count if stop is None else min(stop, root.count)
    if start >= stop:
        return
    if root.entries:
        yield from root.entries[max(0, start):stop]
    else:
        yield from entries(root.left, start, stop)
        yield from entries(root.right, start-root.left.count, stop-root.left.count)


def at(root, position):
    if root is None or not 0 <= position < root.count:
        raise ServiceError("corrupt-session", 503)
    while not root.entries:
        if position < root.left.count:
            root = root.left
        else:
            position -= root.left.count
            root = root.right
    return root.entries[position]


@dataclass(frozen=True, slots=True)
class MapNode:
    key: str
    value: object
    priority: int
    left: object = None
    right: object = None


def put(root, key, value):
    if root is None:
        return MapNode(key, value, int.from_bytes(blake2b(key.encode(), digest_size=8).digest(), "big"))
    if key == root.key:
        return MapNode(key, value, root.priority, root.left, root.right)
    if key < root.key:
        left = put(root.left, key, value)
        node = MapNode(root.key, root.value, root.priority, left, root.right)
        if left.priority < root.priority:
            return MapNode(left.key, left.value, left.priority, left.left,
                           MapNode(node.key, node.value, node.priority, left.right, node.right))
    else:
        right = put(root.right, key, value)
        node = MapNode(root.key, root.value, root.priority, root.left, right)
        if right.priority < root.priority:
            return MapNode(right.key, right.value, right.priority,
                           MapNode(node.key, node.value, node.priority, node.left, right.left), right.right)
    return node


def call_key(turn, provider_call_id):
    return "@call:" + json.dumps([turn, provider_call_id], ensure_ascii=False, separators=(",", ":"))


def put_record(root, key, value):
    root = put(root, key, value)
    if key.startswith("request:") and isinstance(value, dict) and isinstance(value.get("requestRef"), str) and value["requestRef"]:
        index = "@request:" + value["requestRef"]
        try:
            origin = lookup(root, index)
        except KeyError:
            origin = None
        if origin is not None and origin != key:
            raise ServiceError("corrupt-session", 503)
        root = put(root, index, key)
    if key.startswith("input:") and value.get("turnId"):
        root = put(root, "@turn:" + value["turnId"], key)
    if key.startswith("call:"):
        root = put(root, call_key(value["turnId"], value["providerCallId"]), key)
    return root


def lookup(root, key):
    while root:
        if key == root.key:
            return root.value
        root = root.left if key < root.key else root.right
    raise KeyError(key)


def scan(root, lower="", upper="\U0010ffff"):
    if root is None:
        return
    if root.key > lower:
        yield from scan(root.left, lower, upper)
    if lower <= root.key < upper:
        yield root.key, root.value
    if root.key < upper:
        yield from scan(root.right, lower, upper)


class View(Mapping):
    def __init__(self, root, indexes):
        self.root, self.indexes = root, indexes

    def __getitem__(self, key):
        return lookup(self.root, key)

    def __iter__(self):
        return (key for key, _ in scan(self.root) if not key.startswith("@"))

    def __len__(self):
        return sum(1 for _ in self)

    def prefix(self, prefix):
        return scan(self.root, prefix, prefix + "\U0010ffff")


@dataclass(frozen=True, slots=True)
class History:
    messages: object = None
    inputs: object = None


@dataclass(frozen=True, slots=True)
class Version:
    root: object
    path: object
    points: object


class Indexes:
    def __init__(self):
        self.histories = {}
        self.versions = {}
        self.turns = {}

    def prepare(self, records, changes):
        """Candidate roots are private until the journal publishes the batch."""
        histories, versions, turns = {}, {}, {}
        for item in changes:
            key, value = item["id"], item["value"]
            if key.startswith("input:") and value.get("turnId"):
                origin = turns.get(value["turnId"]) or self.turns.get(value["turnId"])
                if origin is not None and origin != key:
                    raise ServiceError("corrupt-session", 503)
                turns[value["turnId"]] = key
            if key.startswith("history:"):
                parent = value.get("parent")
                base = (histories.get(parent) or self.histories.get(parent)) if parent else History()
                if base is None:
                    raise ServiceError("corrupt-session", 503)
                messages, inputs = base.messages, base.inputs
                for ref in value["entries"]:
                    message = records[ref]
                    if message["role"] == "user" and message.get("turnId"):
                        inputs = append(inputs, (messages.count if messages else 0, ref))
                    messages = append(messages, ref)
                if (messages.count if messages else 0) != value["count"]:
                    raise ServiceError("corrupt-session", 503)
                histories[key[8:]] = History(messages, inputs)
        nodes = [item for item in changes if item["id"].startswith("node:")]
        for item in nodes:
            if item["id"][5:] in self.versions:
                raise ServiceError("corrupt-session", 503)
            node = item["value"]
            parent = self.versions.get(node.get("parent"))
            if node.get("parent") and parent is None:
                raise ServiceError("corrupt-session", 503)
            root, path, points = (parent.root, parent.path, parent.points) if parent else (None, None, None)
            for entry in changes:
                key, value = entry["id"], entry["value"]
                if key.startswith(("node:", "branch:", "rewind:")) or key == "current":
                    continue
                root = put_record(root, key, value)
                if key.startswith("point:"):
                    points = append(points, key)
            path = append(path, item["id"][5:])
            versions[item["id"][5:]] = Version(root, path, points)
        return histories, versions, turns

    def publish(self, prepared):
        histories, versions, turns = prepared
        self.histories.update(histories)
        self.versions.update(versions)
        self.turns.update(turns)

    def view(self, head):
        try:
            return View(self.versions[head].root, self)
        except KeyError:
            raise ServiceError("corrupt-session", 503) from None


class Records(MutableMapping):
    """Insertion ordered, persistent record roots; copies retain no parent chain."""
    def __init__(self, source=(), *, indexes=None):
        self.indexes = indexes or getattr(source, "indexes", None) or Indexes()
        self.candidate_versions = {}
        self.commit_seq = 0
        if isinstance(source, Records):
            self.root, self.order = source.root, source.order
        else:
            self.root = self.order = None
            self.update(source)

    def __getitem__(self, key):
        return lookup(self.root, key)

    def __contains__(self, key):
        try:
            lookup(self.root, key)
            return True
        except KeyError:
            return False

    def __setitem__(self, key, value):
        if key not in self:
            self.order = append(self.order, key)
        self.root = put_record(self.root, key, value)

    def __delitem__(self, key):
        raise TypeError("journal records cannot be deleted")

    def __iter__(self):
        return entries(self.order)

    def __len__(self):
        return self.order.count if self.order else 0

    def copy(self):
        return Records(self, indexes=self.indexes)


def overlay(records, changes):
    result = Records(records, indexes=getattr(records, "indexes", None))
    result.update((entry["id"], entry["value"]) for entry in changes)
    return result


def history_root(records, history):
    ref = history.get("ref")
    if not ref:
        return None
    indexes = getattr(records, "indexes", None)
    if "history:" + ref not in records:
        raise ServiceError("corrupt-session", 503)
    if indexes and ref in indexes.histories:
        return indexes.histories[ref]
    saved = records.get("history:" + ref)
    if not saved:
        raise ServiceError("corrupt-session", 503)
    parent = history_root(records, {"ref": saved["parent"]}) if saved.get("parent") else History()
    messages, inputs = parent.messages, parent.inputs
    for key in saved["entries"]:
        message = records[key]
        if message["role"] == "user" and message.get("turnId"):
            inputs = append(inputs, (messages.count if messages else 0, key))
        messages = append(messages, key)
    return History(messages, inputs)
