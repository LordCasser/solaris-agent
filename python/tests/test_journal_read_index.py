"""Read-index equivalence: append invalidation, corruption, replay differential.

The oracle parses retained logical lines from seq 1. The journal answers from
its parsed index. Scale of the random differential: 200 batches × 24 ids,
five until-bounds cycled once per batch, plus an empty seq set and one random
seq set per batch (4 snapshot comparisons), and 3 version comparisons. Every
17th batch adds a rejected append and 2 more comparisons. Cold open adds 2
snapshots and 2 version reads per id. 200×7 + 11×2 + 2 + 24×2 = 1472.
"""

import json
import os
import tempfile
import time
import tracemalloc
import unittest
from pathlib import Path

from solaris_agent import ServiceError
from solaris_agent.storage.journal import Journal

_BATCHES = 200
_IDS = 24


def _logical_line(seq, changes) -> str:
    return json.dumps(
        {"version": 1, "seq": seq, "changes": changes},
        ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def _replay_index(batches):
    """Parse every retained logical line. This is the uncached reader."""
    versions = {}
    for seq, line in enumerate(batches, start=1):
        for change in json.loads(line)["changes"]:
            versions.setdefault(change["id"], []).append((seq, change["value"]))
    return versions


def _replay_snapshot(versions, batch_count, *, seqs=None, until_seq=None):
    upper = batch_count if until_seq is None else until_seq
    selected = None if seqs is None else set(seqs)
    if selected == set():
        return {}
    result = {}
    for identifier, entries in versions.items():
        for seq, value in reversed(entries):
            if seq > upper or (selected is not None and seq not in selected):
                continue
            result[identifier] = value
            break
    return result


def _replay_versions(versions, identifier, batch_count, *, until_seq=None):
    upper = batch_count if until_seq is None else until_seq
    return [(seq, value) for seq, value in versions.get(identifier, ())
            if seq <= upper]


class JournalReadIndexTests(unittest.TestCase):
    def test_append_publishes_a_new_view_and_keeps_returned_copies(self):
        with tempfile.TemporaryDirectory() as temp:
            journal = Journal(Path(temp) / "session.jsonl")
            try:
                journal.append([{"id": "a", "value": {"n": 1, "items": [{"n": 1}]}}])
                before = journal.snapshot()
                versions = journal.versions("a")
                held = journal.snapshot()
                held["a"] = {"n": 99}
                held["extra"] = True
                versions.append((9, "nope"))
                versions[0][1]["n"] = 8

                journal.append([
                    {"id": "a", "value": {"n": 2, "items": [{"n": 2}]}},
                    {"id": "b", "value": True},
                ])

                self.assertEqual(before, {"a": {"n": 1, "items": [{"n": 1}]}})
                self.assertEqual(versions, [
                    (1, {"n": 8, "items": [{"n": 1}]}),
                    (9, "nope"),
                ])
                self.assertEqual(journal.snapshot(), {
                    "a": {"n": 2, "items": [{"n": 2}]},
                    "b": True,
                })
                self.assertEqual(journal.versions("a"), [
                    (1, {"n": 1, "items": [{"n": 1}]}),
                    (2, {"n": 2, "items": [{"n": 2}]}),
                ])
                self.assertEqual(journal.versions("a", until_seq=1), [
                    (1, {"n": 1, "items": [{"n": 1}]}),
                ])
                self.assertEqual(journal.versions("b"), [(2, True)])
                self.assertNotIn("b", journal.snapshot(until_seq=1))

                first = journal.snapshot()
                second = journal.snapshot()
                self.assertIsNot(first, second)
                self.assertIsNot(first["a"], second["a"])
                self.assertIsNot(first["a"]["items"], second["a"]["items"])
                listed = journal.versions("a")
                again = journal.versions("a")
                self.assertIsNot(listed, again)
                self.assertIsNot(listed[0][1], again[0][1])
                self.assertIsNot(listed[0][1]["items"], again[0][1]["items"])
            finally:
                journal.close()

    def test_a_damaged_complete_line_is_still_corrupt_session(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "session.jsonl"
            good = _logical_line(1, [{"id": "a", "value": 1}]) + "\n"
            samples = [
                good + "{broken\n" + _logical_line(
                    2, [{"id": "b", "value": 2}]) + "\n",
                good + _logical_line(3, [{"id": "b", "value": 2}]) + "\n",
            ]
            for sample in samples:
                path.write_bytes(sample.encode("utf-8"))
                before = path.read_bytes()
                with self.assertRaises(ServiceError) as raised:
                    Journal(path)
                self.assertEqual(
                    (raised.exception.code, raised.exception.status),
                    ("corrupt-session", 503))
                self.assertEqual(path.read_bytes(), before)

    def test_cached_reads_match_full_replay_across_a_random_append_sequence(self):
        import random

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "session.jsonl"
            real_fsync = os.fsync
            os.fsync = lambda _fd: None
            journal = Journal(path)
            try:
                batches = []
                identifiers = [f"id{index}" for index in range(_IDS)]
                rng = random.Random(20261113)
                comparisons = 0

                def value_at(batch, slot):
                    kind = (batch + slot) % 6
                    if kind == 0:
                        return batch * 10 + slot
                    if kind == 1:
                        return f"v{batch}.{slot}"
                    if kind == 2:
                        return None
                    if kind == 3:
                        return slot % 2 == 0
                    if kind == 4:
                        return {"nested": {"n": batch, "tag": f"t{slot}"},
                                "items": [batch, {"n": slot}]}
                    return [batch, {"id": slot, "ok": True}]

                def compare(until_seq=None, seqs=None):
                    nonlocal comparisons
                    versions = _replay_index(batches)
                    kwargs = {}
                    if until_seq is not None:
                        kwargs["until_seq"] = until_seq
                    if seqs is not None:
                        kwargs["seqs"] = seqs
                    actual = journal.snapshot(**kwargs)
                    expected = _replay_snapshot(
                        versions, len(batches), seqs=seqs, until_seq=until_seq)
                    self.assertEqual(list(actual), list(expected))
                    self.assertEqual(actual, expected)
                    comparisons += 1

                def compare_versions(identifier, until_seq=None):
                    nonlocal comparisons
                    versions = _replay_index(batches)
                    kwargs = {} if until_seq is None else {"until_seq": until_seq}
                    self.assertEqual(
                        journal.versions(identifier, **kwargs),
                        _replay_versions(
                            versions, identifier, len(batches),
                            until_seq=until_seq))
                    comparisons += 1

                for batch in range(1, _BATCHES + 1):
                    width = 1 + rng.randrange(4)
                    chosen = []
                    while len(chosen) < width:
                        identifier = rng.choice(identifiers)
                        if identifier not in chosen:
                            chosen.append(identifier)
                    changes = [
                        {"id": identifier, "value": value_at(batch, slot)}
                        for slot, identifier in enumerate(chosen)]
                    batches.append(_logical_line(batch, changes))
                    journal.append(changes)
                    compare()
                    compare(seqs=set())
                    until = (0, batch - 0.5, batch, batch + 3, float("nan"))[
                        batch % 5]
                    compare(until)
                    selected = {seq for seq in range(1, batch + 1)
                                if rng.random() < 0.3}
                    selected.add(batch + 5)
                    compare(until, selected)
                    compare_versions(rng.choice(identifiers), until)
                    compare_versions(chosen[0])
                    compare_versions("missing", until)
                    if batch % 17 == 0:
                        with self.assertRaises(ServiceError) as raised:
                            journal.append([
                                {"id": "bad id", "value": 1},
                                {"id": "bad id", "value": 2},
                            ])
                        self.assertEqual(raised.exception.code, "invalid-change")
                        compare()
                        compare_versions(chosen[0])

                self.assertEqual(journal.seq, _BATCHES)
                self.assertEqual(len(batches), _BATCHES)
                journal.close()
                cold = Journal(path)
                try:
                    versions = _replay_index(batches)
                    actual = cold.snapshot()
                    expected = _replay_snapshot(versions, len(batches))
                    self.assertEqual(list(actual), list(expected))
                    self.assertEqual(actual, expected)
                    comparisons += 1
                    filtered = {1, 50, 200, 999}
                    actual = cold.snapshot(seqs=filtered, until_seq=100)
                    expected = _replay_snapshot(
                        versions, len(batches), seqs=filtered, until_seq=100)
                    self.assertEqual(list(actual), list(expected))
                    self.assertEqual(actual, expected)
                    comparisons += 1
                    for identifier in identifiers:
                        self.assertEqual(
                            cold.versions(identifier),
                            _replay_versions(versions, identifier, len(batches)))
                        self.assertEqual(
                            cold.versions(identifier, until_seq=40),
                            _replay_versions(
                                versions, identifier, len(batches),
                                until_seq=40))
                        comparisons += 2
                finally:
                    cold.close()
                self.assertEqual(
                    comparisons,
                    _BATCHES * 7 + 11 * 2 + 2 + _IDS * 2)
            finally:
                journal.close()
                os.fsync = real_fsync

    def test_end_snapshot_cost_stays_flat_when_history_doubles(self):
        """B and 2B share a generator and a prefix, and each reads its own end.

        After values are cached at publish, an end snapshot visits one slot
        per id and does not call json.loads. Doubling the batches must not
        double that work.
        """
        batches_b = 80
        identifiers = [f"id{index}" for index in range(12)]
        body = "x" * 256

        def changes_at(batch):
            return [{
                "id": identifier,
                "value": {"batch": batch, "body": body, "nested": [batch, True]},
            } for identifier in identifiers]

        def build(count):
            journal = Journal(directory / f"session-{count}.jsonl")
            for batch in range(1, count + 1):
                journal.append(changes_at(batch))
            return journal

        def loads_during(journal):
            import solaris_agent.storage.journal as journal_module
            calls = 0
            original = journal_module.json.loads

            def counting(text, *args, **kwargs):
                nonlocal calls
                calls += 1
                return original(text, *args, **kwargs)

            journal_module.json.loads = counting
            try:
                journal.snapshot(until_seq=journal.seq)
            finally:
                journal_module.json.loads = original
            return calls

        def slots_of(journal):
            journal.trace_reads()
            try:
                journal.snapshot(until_seq=journal.seq)
                return journal.take_traced_reads()["slots"]
            finally:
                journal.stop_trace()

        def median_seconds(journal):
            for _ in range(3):
                journal.snapshot(until_seq=journal.seq)
            samples = []
            for _ in range(11):
                started = time.perf_counter()
                for _repeat in range(20):
                    journal.snapshot(until_seq=journal.seq)
                samples.append((time.perf_counter() - started) / 20)
            samples.sort()
            return samples[len(samples) // 2]

        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            real_fsync = os.fsync
            os.fsync = lambda _fd: None
            smaller = larger = None
            peak = 0
            tracemalloc.start()
            try:
                smaller = build(batches_b)
                larger = build(batches_b * 2)
                _current, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
                os.fsync = real_fsync
            try:
                self.assertIsNotNone(smaller)
                self.assertIsNotNone(larger)
                self.assertEqual(smaller.seq, batches_b)
                self.assertEqual(larger.seq, batches_b * 2)
                slots_b = slots_of(smaller)
                slots_2b = slots_of(larger)
                loads_b = loads_during(smaller)
                loads_2b = loads_during(larger)
                median_b = median_seconds(smaller)
                median_2b = median_seconds(larger)
                detail = (
                    f"B={batches_b} slots={slots_b} loads={loads_b} "
                    f"median={median_b:.6f}s; "
                    f"2B={batches_b * 2} slots={slots_2b} loads={loads_2b} "
                    f"median={median_2b:.6f}s; "
                    f"traced_peak={peak}"
                )
                self.assertEqual(slots_b, len(identifiers), detail)
                self.assertEqual(slots_2b, len(identifiers), detail)
                self.assertLess(slots_2b, batches_b * 2, detail)
                self.assertEqual(loads_b, 0, detail)
                self.assertEqual(loads_2b, 0, detail)
                self.assertLess(median_2b, median_b * 1.5 + 0.005, detail)
            finally:
                if smaller is not None:
                    smaller.close()
                if larger is not None:
                    larger.close()

    def test_first_commit_seq_matches_the_first_published_version(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "session.jsonl"
            journal = Journal(path)
            try:
                self.assertIsNone(journal.first_commit_seq("input:a"))
                journal.append([
                    {"id": "input:a", "value": {"n": 1, "body": "a"}},
                    {"id": "input:b", "value": {"n": 1, "body": "b"}},
                ])
                journal.append([{"id": "note", "value": {"n": 1}}])
                journal.append([
                    {"id": "input:a", "value": {"n": 2, "body": "later"}},
                ])
                born = journal.versions("input:a")[0][0]
                self.assertEqual(journal.first_commit_seq("input:a"), born)
                self.assertEqual(
                    journal.first_commit_seq("input:b"),
                    journal.versions("input:b")[0][0])
                self.assertEqual(
                    journal.first_commit_seq("input:a", until_seq=born), born)
                self.assertIsNone(journal.first_commit_seq(
                    "input:a", until_seq=born - 1))
                self.assertIsNone(journal.first_commit_seq(
                    "input:a", until_seq=float("nan")))
                self.assertIsNone(journal.first_commit_seq("missing"))
                self.assertEqual(
                    journal.first_commit_seq("note"),
                    journal.versions("note")[0][0])
                seq = journal.seq
                with self.assertRaises(ServiceError) as raised:
                    journal.append([
                        {"id": "input:a", "value": 1},
                        {"id": "input:a", "value": 2},
                    ])
                self.assertEqual(raised.exception.code, "invalid-change")
                self.assertEqual(journal.seq, seq)
                self.assertEqual(journal.first_commit_seq("input:a"), born)
            finally:
                journal.close()

            cold = Journal(path)
            try:
                self.assertEqual(cold.first_commit_seq("input:a"), born)
                self.assertEqual(
                    cold.first_commit_seq("input:b"),
                    journal.first_commit_seq("input:b"))
                self.assertEqual(cold.versions("input:a")[0][0], born)
            finally:
                cold.close()

    def test_first_commit_seq_touches_the_target_first_slot_only(self):
        with tempfile.TemporaryDirectory() as temp:
            journal = Journal(Path(temp) / "session.jsonl")
            try:
                body = "x" * 128
                for version in range(12):
                    changes = [{"id": "input:target",
                                "value": {"version": version, "body": body}}]
                    for other in range(8):
                        changes.append({
                            "id": f"input:other-{other}",
                            "value": {"version": version, "body": body},
                        })
                    changes.append({
                        "id": f"note:{version}", "value": {"body": body}})
                    journal.append(changes)
                journal.trace_reads()
                self.assertEqual(journal.first_commit_seq("input:target"), 1)
                trace = journal.take_traced_reads()
                journal.stop_trace()
                self.assertEqual(trace["births"], ["input:target"])
                self.assertEqual(trace["versions"], [])
                self.assertEqual(trace["ids"], 1)
                self.assertEqual(trace["slots"], 1)
                self.assertEqual(trace["clones"], 0)
                self.assertEqual(journal.take_traced_reads()["ids"], 0)
            finally:
                journal.close()


if __name__ == "__main__":
    unittest.main()
