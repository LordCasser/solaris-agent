"""Write-set validation over a verified prefix; nothing here is persisted."""
from ...errors import ServiceError
from .timeline import at


def _dependencies(key, value, kind):
    if key.startswith("call:"):
        return ("conversation:" + value["conversationKey"],)
    if key.startswith("conversation:"):
        terminal = value.get("turn", {}).get("terminal")
        result = ("call:" + terminal["callRef"],) if terminal and "callRef" in terminal else ()
        if value.get("parent"):
            result += ("conversation:" + value["parent"]["key"], "call:" + value["parent"]["callRef"])
        return result
    if key.startswith("inbox:"):
        return ("call:" + value["messageId"], "conversation:" + value["targetKey"], "conversation:" + value["senderKey"])
    if key.startswith("input:") and kind in ("interactive", "workflow"):
        return ("inputs@branch:" + value["branchId"],)
    if key.startswith("request:"):
        h = value["payload"]["history"]
        return (f"compaction:{h.get('compaction')}",) if not h.get("head") else ()
    if key.startswith("rewind:") and kind in ("interactive", "workflow"):
        return ("branch:" + value["from"]["branchId"], "branch:" + value["branch"]["branchId"], "point:" + value["pointId"])
    return ()


def _covered(key, covers, staged):
    prefix, _, position = key.rpartition(":")
    return position.isdecimal() and str(int(position)) == position and int(position) < staged.get(prefix, covers.get(prefix, 0))


class CandidateValidation:
    """Only mutable references need reverse edges; immutable bodies are checked at birth."""
    def __init__(self, full, record, timeline, current):
        self.full, self.record, self.timeline, self.current = full, record, timeline, current
        self.ready = False
        self.kind = None
        self.reverse = {}
        self.dependencies = {}
        self.history_refs = set()
        self.covers = {}
        self.unfixed_requests = set()

    def _metadata(self, key, value):
        dependencies = _dependencies(key, value, self.kind)
        prefix = None
        count = 0
        unfixed = False
        refs = ()
        if key.startswith("request:"):
            h = value["payload"]["history"]
            unfixed = not h.get("head")
            if not h.get("ref"):
                prefix, count = f"message:{h['id']}", h["count"]
        elif key.startswith("history:"):
            refs = tuple(value["entries"])
        return dependencies, prefix, count, unfixed, refs

    def _remember(self, key, metadata):
        dependencies, prefix, count, unfixed, refs = metadata
        for dependency in self.dependencies.pop(key, ()):
            self.reverse[dependency].discard(key)
            if not self.reverse[dependency]:
                del self.reverse[dependency]
        if dependencies:
            self.dependencies[key] = dependencies
        for dependency in dependencies:
            self.reverse.setdefault(dependency, set()).add(key)
        if unfixed:
            self.unfixed_requests.add(key)
        if prefix is not None:
            self.covers[prefix] = max(self.covers.get(prefix, 0), count)
        self.history_refs.update(refs)

    def _install(self, state):
        self.ready, self.kind = state.ready, state.kind
        self.reverse, self.dependencies = state.reverse, state.dependencies
        self.history_refs, self.covers = state.history_refs, state.covers
        self.unfixed_requests = state.unfixed_requests

    def _rebuild(self, records):
        self.kind = records.get("init", {}).get("kind")
        self.reverse.clear()
        self.dependencies.clear()
        self.history_refs.clear()
        self.covers.clear()
        self.unfixed_requests.clear()
        for key, value in records.items():
            self._remember(key, self._metadata(key, value))
        self.ready = True

    @staticmethod
    def _extends(records, before, after):
        if {k: v for k, v in before.items() if k not in ("head", "frozen")} != {k: v for k, v in after.items() if k not in ("head", "frozen")}:
            return False
        version = records.candidate_versions.get(after["head"]) or records.indexes.versions.get(after["head"])
        node = records["node:" + before["head"]]
        return version is not None and node["depth"] <= version.path.count and at(version.path, node["depth"]-1) == before["head"]

    def prepare(self, records, previous, changes):
        if not self.ready:
            self._rebuild(previous)
        keys = {item["id"] for item in changes}
        # Rewriting init changes the interpretation of every invariant. Non-timeline
        # histories are mutable in the full validator, so their replacement also
        # needs a fresh ownership proof rather than an append-only shortcut.
        fallback = "init" in keys or any(key.startswith("history:") and key in previous and previous[key] != records[key] and records["init"]["kind"] not in ("interactive", "workflow") for key in keys)
        if fallback:
            self.full(records, previous)
            staged = CandidateValidation(self.full, self.record, self.timeline, self.current)
            staged._rebuild(records)
            return lambda: self._install(staged)
        try:
            init = records["init"]
            affected = set(keys)
            for key in keys:
                if key.startswith("branch:") and key in previous and self._extends(records, previous[key], records[key]):
                    # Every old input endpoint remains an ancestor; receipts can
                    # depend on baseHead/createdSeq, already compared above.
                    affected.update(self.reverse.get(key, ()))
                else:
                    affected.update(self.reverse.get(key, ()))
                    if key.startswith("branch:"):
                        affected.update(self.reverse.get("inputs@" + key, ()))
                if key.startswith("turn:"):
                    affected.update(self.unfixed_requests)
                if key.startswith("input:") and key in previous and any(previous[key].get(field) != records[key].get(field) for field in ("content", "turnId", "requestId", "submissionId")):
                    affected.update(self.unfixed_requests)
            for key in affected:
                self.record(records, previous, key, records[key], init)
                if init["kind"] in ("interactive", "workflow"):
                    self.timeline(records, previous, key, records[key], init)
            added_refs = set()
            covers = {}
            for item in changes:
                key, value = item["id"], item["value"]
                if key.startswith("history:") and key not in previous:
                    refs = value["entries"]
                    if len(set(refs)) != len(refs) or self.history_refs.intersection(refs) or added_refs.intersection(refs) or any(_covered(ref, self.covers, covers) for ref in refs) or any(not ref.startswith("message:" + value["conversationId"] + ":") for ref in refs):
                        raise ValueError()
                    if value.get("parent") and records["history:" + value["parent"]]["conversationId"] != value["conversationId"]:
                        raise ValueError()
                    added_refs.update(refs)
                elif key.startswith("request:"):
                    h = value["payload"]["history"]
                    if not h.get("ref"):
                        prefix = f"message:{h['id']}"
                        covers[prefix] = max(covers.get(prefix, self.covers.get(prefix, 0)), h["count"])
            for key in keys:
                if key.startswith("message:") and key not in previous and key not in self.history_refs and key not in added_refs and not _covered(key, self.covers, covers):
                    raise ValueError()
            if init["kind"] in ("interactive", "workflow"):
                self.current(records)
            metadata = [(item["id"], self._metadata(item["id"], item["value"])) for item in changes]
        except (KeyError, TypeError, ValueError, ServiceError):
            raise ServiceError("corrupt-session", 503) from None
        def publish():
            for key, value in metadata:
                self._remember(key, value)
        return publish
