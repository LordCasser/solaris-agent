"""Reproducible CPU/access measurements, deliberately excluding file append I/O."""
import json
import platform
import statistics
import time
from unittest.mock import patch

from solaris_agent.core.storage import timeline
from solaris_agent.core.storage.candidate_validation import CandidateValidation
from solaris_agent.core import _validate, _validate_record, _validate_timeline_record, _validate_current
from solaris_agent.core.storage.journal import _json_value, _decode_log
from solaris_agent.core.storage.timeline import Records


class CountRecords(Records):
    reads = 0
    def __getitem__(self, key):
        self.reads += 1
        return super().__getitem__(key)


class CountDict(dict):
    reads = 0
    def __getitem__(self, key):
        self.reads += 1
        return super().__getitem__(key)


def elapsed(fn, repetitions=5):
    values = []
    for _ in range(repetitions):
        start = time.perf_counter()
        fn()
        values.append((time.perf_counter() - start) * 1000)
    return round(statistics.median(values), 4)


def fixture(size):
    data = {"init": {"kind": "generation", "sessionId": "00000000-0000-0000-0000-000000000001",
                     "owner": {"namespace": "measure", "id": "owner", "scope": "test"}}}
    data["input:fixture"] = dict(requestId="fixture", submissionId="fixture", acceptedAt=0, deadlineAt=1)
    for i in range(size):
        data[f"message:h:{i}"] = {"role": "assistant", "content": "x" * 32}
        data[f"request:r{i}"] = dict(requestRef=f"r{i}", model="fixture/model", purpose="answer", owner=dict(submissionId="fixture"), payload={"model": "model", "history": {"id": "h", "count": i+1}})
    return data


def measure(size):
    original = fixture(size)
    previous = Records(original)
    candidate = CountRecords(previous)
    changes = [{"id": "control", "value": {"working": True}}]
    candidate["control"] = changes[0]["value"]
    state = CandidateValidation(_validate, _validate_record, _validate_timeline_record, _validate_current)
    state._rebuild(previous)
    state.prepare(candidate, previous, changes)
    optimized_reads = candidate.reads
    full = CountDict({**original, "control": changes[0]["value"]})
    _validate(full, original)
    plain_full = dict(full)
    plain_candidate = Records(candidate)
    row = (json.dumps({"version": 1, "seq": 1, "changes": [{"id": k, "value": v} for k, v in original.items()]}) + "\n").encode()
    counts = {"map_nodes": 0, "sequence_nodes": 0}
    node, sequence = timeline.MapNode, timeline.Sequence
    def map_node(*args):
        counts["map_nodes"] += 1
        return node(*args)
    def sequence_node(*args, **kwargs):
        counts["sequence_nodes"] += 1
        return sequence(*args, **kwargs)
    with patch.object(timeline, "MapNode", map_node), patch.object(timeline, "Sequence", sequence_node):
        copy = previous.copy()
        copy["control"] = changes[0]["value"]
    return {"messages": size, "requests": size, "records": len(previous),
            "dict_candidate_entries_copied": len(original), "persistent_copy_tree_nodes": 0,
            "candidate_one_write_allocations": counts,
            "old_values_cloned": 0, "new_values_json_cloned": 1,
            "full_record_reads": full.reads, "optimized_record_reads": optimized_reads,
            "reverse_edges": sum(map(len, state.reverse.values())), "ownership_prefixes": len(state.covers),
            "ms": {"dict_copy": elapsed(original.copy), "persistent_copy": elapsed(previous.copy),
                   "one_value_json_clone": elapsed(lambda: _json_value(changes[0]["value"])),
                   "full_validate": elapsed(lambda: _validate(plain_full, original), 3),
                   "optimized_validate": elapsed(lambda: state.prepare(plain_candidate, previous, changes)),
                   "cold_decode_and_full_validate": elapsed(lambda: _decode_log(row, _validate), 1)}}


def index_measure(size):
    records = Records()
    changes = []
    for i in range(size):
        key = f"message:h:{i}"
        records[key] = {"role": "assistant", "content": "body"}
        changes.append({"id": key, "value": records[key]})
    changes.extend([{"id": "history:base", "value": {"conversationId": "h", "parent": None, "entries": [f"message:h:{i}" for i in range(size)], "count": size}},
                    {"id": "node:base", "value": {"parent": None}}])
    for item in changes:
        records[item["id"]] = item["value"]
    records.indexes.publish(records.indexes.prepare(records, changes))
    delta = [{"id": "message:h:next", "value": {"role": "assistant", "content": "next"}},
             {"id": "history:next", "value": {"conversationId": "h", "parent": "base", "entries": ["message:h:next"], "count": size+1}},
             {"id": "node:next", "value": {"parent": "base"}}]
    candidate = records.copy()
    for item in delta:
        candidate[item["id"]] = item["value"]
    counts = {"map_nodes": 0, "sequence_nodes": 0}
    node, sequence = timeline.MapNode, timeline.Sequence
    def map_node(*args):
        counts["map_nodes"] += 1
        return node(*args)
    def sequence_node(*args, **kwargs):
        counts["sequence_nodes"] += 1
        return sequence(*args, **kwargs)
    with patch.object(timeline, "MapNode", map_node), patch.object(timeline, "Sequence", sequence_node):
        records.indexes.prepare(candidate, delta)
    return {"prefix_messages": size, "one_message_history_and_version_allocations": counts,
            "prepare_ms": elapsed(lambda: records.indexes.prepare(candidate, delta))}


print(json.dumps({"python": platform.python_version(), "platform": platform.platform(),
                  "candidate": [measure(size) for size in (256, 1024)],
                  "indexes": [index_measure(size) for size in (256, 1024)]}, indent=2))
