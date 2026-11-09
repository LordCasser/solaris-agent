"""Explicit direct caches through real Journal commits and exact head versions."""

import copy
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from solaris_agent import ServiceError
from solaris_agent.records import timeline
from solaris_agent.storage import response
from solaris_agent.storage.journal import Journal, MAX_RECORD_BYTES

from .test_response_codec import changes_for, large_changes, serialized


def cache_changes(kind="workflow", large=False, ref="original", owner="A"):
    changes = large_changes() if large else changes_for()
    request, attempt = changes
    request["id"] = "request:" + ref
    request["value"].update(
        requestRef=ref, purpose="answer",
        origin="investigation" if kind == "workflow" else "loop-round",
        owner={"submissionId": owner, "unknown": {"retained": True}},
    )
    attempt["id"] = "attempt:" + ref + ":1"
    attempt["value"]["responseRef"] = ref
    entry = {"status": "completed", "text": request["value"]["result"]["text"],
             "responseRef": ref,
             "metadata": {"flag": False, "ordered": [1, {"empty": []}]}}
    workflow = {"inputRef": owner, "requests": {"stable": entry},
                "state": {}, "saved": {}, "investigations": {},
                "metadata": {"kept": []}}
    input_record = {"requestId": owner}
    if kind == "loop":
        input_record["round"] = workflow["round"] = 2
    return changes + [
        {"id": "session", "value": {"kind": kind}},
        {"id": "input:" + owner, "value": input_record},
        {"id": "workflow", "value": workflow},
    ]


def values(changes):
    return {change["id"]: change["value"] for change in changes}


def node_batch(node_id, parent, seq, branch="A", base="A1", created=1):
    node = timeline.new_node(node_id, parent, seq)
    return [
        {"id": "node:" + node_id, "value": node},
        {"id": "branch:" + branch, "value": timeline.new_branch(
            branch, node_id, base, created)},
        {"id": "current", "value": timeline.new_current(branch, node_id)},
    ], node


class ResponseCacheCodecTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-cache-codec-")
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "session.jsonl"
        self.journal = self.open_journal()

    def open_journal(self):
        journal = Journal(self.path)
        self.addCleanup(journal.close)
        return journal

    def assert_error(self, code, operation):
        with self.assertRaises(ServiceError) as raised:
            operation()
        self.assertEqual((raised.exception.code, raised.exception.status),
                         (code, 503))

    def state(self):
        return (self.journal.seq, copy.deepcopy(self.journal.records),
                list(self.journal.records), self.journal.snapshot(),
                copy.deepcopy(self.journal._versions), self.path.read_bytes())

    def reject_batch(self, changes):
        before, original = self.state(), copy.deepcopy(changes)
        with mock.patch.object(response, "_write_body",
                               side_effect=AssertionError("body write")), \
                mock.patch.object(response, "_read_body",
                                  side_effect=AssertionError("body read")):
            self.assert_error("corrupt-session", lambda: self.journal.append(changes))
        self.assertEqual(changes, original)
        self.assertEqual(self.state(), before)

    def rows(self):
        return [json.loads(line) for line in self.path.read_bytes().splitlines()]

    def test_inline_own_workflow_and_loop_both_orders_and_cross_batch(self):
        for kind in ("workflow", "loop"):
            for mode in ("forward", "reverse", "cross"):
                with self.subTest(kind=kind, mode=mode), tempfile.TemporaryDirectory() as temp:
                    self.path = Path(temp) / "session.jsonl"
                    journal = self.open_journal()
                    changes = cache_changes(kind)
                    workflow = changes[-1]["value"]
                    workflow["requests"]["second"] = copy.deepcopy(workflow["requests"]["stable"])
                    original = copy.deepcopy(changes)
                    # Own-input references must not query historical versions.
                    with mock.patch.object(journal, "snapshot",
                                           side_effect=AssertionError("history lookup")):
                        if mode == "cross":
                            journal.append(changes[:-1])
                            journal.append(changes[-1:])
                        else:
                            journal.append(changes if mode == "forward" else changes[::-1])
                    self.assertEqual(changes, original)
                    self.assertIs(journal.records["workflow"], workflow)
                    physical = next(c["value"] for row in self.rows()
                                    for c in row["changes"] if c["id"] == "workflow")
                    expected = copy.deepcopy(workflow)
                    for entry in expected["requests"].values():
                        del entry["text"]
                    self.assertEqual(physical, expected)
                    warm, order = journal.snapshot(), list(journal.records)
                    versions = journal.versions("workflow")
                    journal.close()
                    with mock.patch.object(Journal, "snapshot",
                                           side_effect=AssertionError("cold own history")):
                        cold = self.open_journal()
                    self.assertEqual(cold.records, warm)
                    self.assertEqual(list(cold.records), order)
                    self.assertEqual(cold.versions("workflow"), versions)

    def test_invalid_explicit_context_and_body_are_pure_batch_rejections(self):
        def entry(c):
            return c[-1]["value"]["requests"]["stable"]

        mutations = [
            lambda c: entry(c).update(responseRef=""),
            lambda c: entry(c).update(responseRef=None),
            lambda c: entry(c).update(responseRef=[]),
            lambda c: entry(c).update(responseRef="missing"),
            lambda c: entry(c).update(status="running"),
            lambda c: entry(c).update(text=None),
            lambda c: entry(c).update(text="wrong"),
            lambda c: entry(c).pop("text"),
            lambda c: c[0]["value"].update(requestRef="wrong"),
            lambda c: c[0]["value"].update(result=None),
            lambda c: c[0]["value"].update(owner=None),
            lambda c: c[0]["value"]["owner"].update(submissionId=""),
            lambda c: c[0]["value"]["owner"].update(submissionId=None),
            lambda c: c[0]["value"]["owner"].update(submissionId="other"),
            lambda c: c[0]["value"]["owner"].update(turnId="turn"),
            lambda c: c[0]["value"]["owner"].update(turnId=None),
            lambda c: c[0]["value"]["owner"].update(conversationKey="conversation:main"),
            lambda c: c[0]["value"]["owner"].update(conversationKey=None),
            lambda c: c[0]["value"].update(purpose="summary"),
            lambda c: c[0]["value"].update(origin="loop-round"),
            lambda c: c[-1]["value"].pop("inputRef"),
            lambda c: c[-1]["value"].update(inputRef=None),
            lambda c: c[-1]["value"].update(inputRef=""),
            lambda c: c[-1]["value"].update(inputRef="missing"),
            lambda c: c[-2].update(value=[]),
            lambda c: c[-2]["value"].update(requestId="other"),
            lambda c: c[-3].update(value={"kind": "interactive"}),
            lambda c: c[-3].update(value=None),
        ]
        for stop in ("tools", "length"):
            def change_stop(c, value=stop):
                c[0]["value"]["result"]["stop"] = c[1]["value"]["stop"] = value
            mutations.append(change_stop)
        self.journal.append([{"id": "existing", "value": {"keep": True}}])
        for index, mutate in enumerate(mutations):
            with self.subTest(case=index):
                changes = cache_changes(large=True)
                mutate(changes)
                self.reject_batch(changes)
                self.assertFalse(self.path.with_suffix(".artifacts").exists())

    def test_loop_round_is_explicit_positive_safe_integer_not_latest_schedule(self):
        for field in ("input", "workflow"):
            for invalid in (None, 0, -1, True, 2.0, "2", 9007199254740992, 3):
                with self.subTest(field=field, invalid=invalid):
                    changes = cache_changes("loop", large=True)
                    target = changes[-2 if field == "input" else -1]["value"]
                    target["round"] = invalid
                    changes.append({"id": "loop", "value": {"round": 2}})
                    self.reject_batch(changes)
        for field in ("input", "workflow"):
            with self.subTest(missing=field):
                changes = cache_changes("loop")
                del changes[-2 if field == "input" else -1]["value"]["round"]
                self.reject_batch(changes)

    def history(self, large=False):
        """A3 is selected after A4 overwrites the singleton and the same key."""
        changes = cache_changes(large=large)
        start = values(changes)
        if large:
            start["workflow"]["requests"]["twin"] = copy.deepcopy(
                start["workflow"]["requests"]["stable"])
        batch, a1 = node_batch("A1", None, 1)
        self.journal.append(batch + [c for c in changes if c["id"] in ("session", "input:A")])
        batch, a2 = node_batch("A2", a1, 2)
        self.journal.append(batch)
        batch, a3 = node_batch("A3", a2, 3)
        self.journal.append(batch + [c for c in changes if c["id"] not in ("session", "input:A")])
        selected = copy.deepcopy(start["workflow"])
        later = cache_changes(ref="later", large=large)
        for key in selected["requests"]:
            later[-1]["value"]["requests"][key] = {
                **copy.deepcopy(selected["requests"][key]), "responseRef": "later"}
        later[-1]["value"]["requests"]["after-head"] = copy.deepcopy(selected["requests"]["stable"])
        batch, _ = node_batch("A4", a3, 4)
        self.journal.append(batch + [c for c in later if c["id"] not in ("session", "input:A")])
        self.journal.append([
            {"id": "branch:B", "value": timeline.new_branch("B", "A3", "A3", 5)},
            {"id": "current", "value": timeline.new_current("B", "A3")},
        ])
        continued = {**copy.deepcopy(selected), "inputRef": "B", "scope": "new-scope"}
        batch, b4 = node_batch("B4", a3, 6, "B", "A3", 5)
        batch += [
            {"id": "input:B", "value": {"requestId": "B", "branchId": "B",
             "continuation": {"requestId": "A", "head": "A3"}}},
            {"id": "workflow", "value": continued},
        ]
        return selected, batch, b4

    def test_exact_head_snapshot_uses_only_ancestor_sequences_and_immutable_versions(self):
        selected, batch, _ = self.history()
        # Mutable mirrors must not become the source of historical membership.
        self.journal.records["workflow"]["requests"]["stable"] = {"damaged": True}
        with mock.patch.object(self.journal, "snapshot", wraps=self.journal.snapshot) as snapshot:
            self.journal.append(batch[::-1])
        self.assertEqual(snapshot.call_count, 1)
        self.assertEqual(snapshot.call_args.kwargs,
                         {"seqs": {1, 2, 3}, "until_seq": 3})
        self.assertEqual(self.journal.records["workflow"]["requests"], selected["requests"])
        self.assertEqual(self.journal.records["workflow"]["inputRef"], "B")
        warm, order = self.journal.snapshot(), list(self.journal.records)
        self.journal.close()
        cold = self.open_journal()
        self.assertEqual(cold.snapshot(), warm)
        self.assertEqual(list(cold.records), order)

    def test_same_key_full_typed_metadata_and_explicit_continuation_are_required(self):
        selected, batch, _ = self.history()
        input_record = values(batch)["input:B"]
        cache = values(batch)["workflow"]
        mutations = [
            lambda v: v["input:B"].pop("continuation"),
            lambda v: v["input:B"].update(continuation=None),
            lambda v: v["input:B"]["continuation"].update(requestId=""),
            lambda v: v["input:B"]["continuation"].update(requestId="other"),
            lambda v: v["input:B"]["continuation"].update(head=""),
            lambda v: v["input:B"]["continuation"].update(head="A4"),
            lambda v: v["input:B"].update(branchId=""),
            lambda v: v["input:B"].update(branchId="A"),
            lambda v: v["input:B"].update(branchId="missing"),
            lambda v: v["workflow"]["requests"].update(
                other=v["workflow"]["requests"].pop("stable")),
            lambda v: v["workflow"]["requests"].update(
                **{"after-head": v["workflow"]["requests"].pop("stable")}),
            lambda v: v["workflow"]["requests"]["stable"].update(responseRef="later"),
            lambda v: v["workflow"]["requests"]["stable"].update(extra=None),
            lambda v: v["workflow"]["requests"]["stable"]["metadata"].update(flag=0),
            lambda v: v["workflow"]["requests"]["stable"]["metadata"]["ordered"].reverse(),
            lambda v: v["workflow"]["requests"]["stable"].pop("metadata"),
        ]
        for index, mutate in enumerate(mutations):
            with self.subTest(case=index):
                candidate = copy.deepcopy(batch)
                mutate(values(candidate))
                self.reject_batch(candidate)
        self.assertEqual(input_record["continuation"]["head"], "A3")
        self.assertEqual(cache["inputRef"], "B")

    def test_nested_continuation_inherits_b_head_and_excludes_sibling_a4(self):
        selected, batch, b4 = self.history()
        self.journal.append(batch)
        # B's own checkpoint may add an alias; C must inherit exact B4, not A4.
        self.journal.append([
            {"id": "branch:C", "value": timeline.new_branch("C", "B4", "B4", 7)},
            {"id": "current", "value": timeline.new_current("C", "B4")},
        ])
        inherited = {**copy.deepcopy(selected), "inputRef": "C", "scope": "C-scope"}
        batch, _ = node_batch("C5", b4, 8, "C", "B4", 7)
        batch += [
            {"id": "input:C", "value": {"requestId": "C", "branchId": "C",
             "continuation": {"requestId": "B", "head": "B4"}}},
            {"id": "workflow", "value": inherited},
        ]
        bad = copy.deepcopy(batch)
        values(bad)["workflow"]["requests"]["after-head"] = copy.deepcopy(selected["requests"]["stable"])
        self.reject_batch(bad)
        with mock.patch.object(self.journal, "snapshot", wraps=self.journal.snapshot) as snapshot:
            self.journal.append(batch)
        self.assertEqual(snapshot.call_args.kwargs,
                         {"seqs": {1, 2, 3, 6}, "until_seq": 6})
        expected, versions = self.journal.snapshot(), self.journal.versions("workflow")
        self.journal.close()
        cold = self.open_journal()
        self.assertEqual(cold.records, expected)
        self.assertEqual(cold.versions("workflow"), versions)
        self.assertEqual(cold.records["workflow"]["requests"], selected["requests"])

    def test_large_single_body_multiple_caches_checkpoint_continuation_and_zero_query_io(self):
        selected, batch, _ = self.history(large=True)
        batch_values = values(batch)
        # This is the same key, original owner A, and a newly rebound input B.
        self.journal.append(batch)
        workflow = copy.deepcopy(batch_values["workflow"])
        workflow["saved"] = {"1": {"business": "kept"}}
        [body] = self.path.with_suffix(".artifacts").glob("*.json")
        hidden = body.with_suffix(".hidden")
        body.rename(hidden)
        with mock.patch.object(response, "_read_body", side_effect=AssertionError("body read")), \
                mock.patch.object(response, "_write_body", side_effect=AssertionError("body write")):
            self.journal.append([{"id": "workflow", "value": workflow}])
            expected = self.journal.snapshot()
            versions = self.journal.versions("workflow")
        hidden.rename(body)
        # Two distinct canonical request refs have byte-identical body addresses.
        original = values(cache_changes(large=True))["request:original"]["result"]
        self.assertEqual(body.read_bytes(), serialized({"blocks": original["blocks"]}))
        self.assertEqual(body.stem, hashlib.sha256(body.read_bytes()).hexdigest())
        self.assertTrue(all(len(line) < MAX_RECORD_BYTES for line in self.path.read_bytes().splitlines(True)))
        for row in self.rows():
            for change in row["changes"]:
                if change["id"] == "workflow":
                    for entry in change["value"]["requests"].values():
                        self.assertNotIn("text", entry)
        self.journal.close()
        cold = self.open_journal()
        self.assertEqual(cold.snapshot(), expected)
        with mock.patch.object(response, "_read_body", side_effect=AssertionError("query read")), \
                mock.patch.object(response, "_write_body", side_effect=AssertionError("query write")):
            self.assertEqual(cold.versions("workflow"), versions)
            snapshot = cold.snapshot()
            snapshot["workflow"]["requests"]["stable"]["metadata"]["ordered"].clear()
            versions[0][1]["requests"]["stable"]["text"] = "mutated clone"
            self.assertEqual(cold.snapshot(), expected)
            self.assertEqual(cold.snapshot(seqs={3})["workflow"], selected)
            self.assertEqual(cold.versions("workflow")[0][1], selected)
        cold.close()
        hidden = body.with_suffix(".hidden")
        body.rename(hidden)
        self.assert_error("corrupt-session", self.open_journal)
        hidden.rename(body)

    def test_current_source_input_revision_cannot_rebind_the_saved_head(self):
        selected, batch, _ = self.history()
        batch.append({"id": "input:A", "value": {"requestId": "later-identity"}})
        self.journal.append(batch)
        self.assertEqual(self.journal.records["workflow"]["requests"], selected["requests"])
        self.assertEqual(self.journal.records["workflow"]["inputRef"], "B")
        self.assertEqual(self.journal.records["request:original"]["owner"]["submissionId"], "A")
        warm = self.journal.snapshot()
        self.journal.close()
        self.assertEqual(self.open_journal().snapshot(), warm)

    def test_sibling_b4_entry_is_not_in_a3_even_with_the_original_ref(self):
        selected, batch, _ = self.history()
        # B4 adds a genuinely B-owned direct cache unavailable on A3.
        own = cache_changes(ref="b-owned", owner="B")
        values(batch)["workflow"]["requests"]["sibling"] = copy.deepcopy(
            values(own)["workflow"]["requests"]["stable"])
        self.journal.append(batch + own[:2])
        self.journal.append([
            {"id": "branch:C", "value": timeline.new_branch("C", "A3", "A3", 7)},
            {"id": "current", "value": timeline.new_current("C", "A3")},
        ])
        candidate, _ = node_batch(
            "C4", self.journal.records["node:A3"], 8, "C", "A3", 7)
        inherited = {**copy.deepcopy(selected), "inputRef": "C"}
        inherited["requests"]["sibling"] = copy.deepcopy(
            values(own)["workflow"]["requests"]["stable"])
        candidate += [
            {"id": "input:C", "value": {"requestId": "C", "branchId": "C",
             "continuation": {"requestId": "A", "head": "A3"}}},
            {"id": "workflow", "value": inherited},
        ]
        self.reject_batch(candidate)
        del inherited["requests"]["sibling"]
        self.journal.append(candidate)
        warm = self.journal.snapshot()
        self.journal.close()
        self.assertEqual(self.open_journal().snapshot(), warm)

    def test_inherited_metadata_type_damage_and_wrong_head_reject_cold_without_repair(self):
        _, batch, _ = self.history()
        self.journal.append(batch)
        self.journal.close()
        good_rows = self.path.read_bytes().splitlines()
        mutations = [
            lambda v: v["workflow"]["requests"]["stable"]["metadata"].update(flag=0),
            lambda v: v["workflow"]["requests"]["stable"]["metadata"].update(extra=None),
            lambda v: v["workflow"]["requests"].update(
                other=v["workflow"]["requests"].pop("stable")),
            lambda v: v["workflow"]["requests"]["stable"].update(responseRef="later"),
            lambda v: v["input:B"]["continuation"].update(head="A4"),
            lambda v: v["input:B"]["continuation"].update(requestId="B"),
        ]
        for index, mutate in enumerate(mutations):
            for newline in (True, False):
                with self.subTest(case=index, newline=newline):
                    row = json.loads(good_rows[-1])
                    mutate(values(row["changes"]))
                    damaged = b"\n".join(good_rows[:-1] + [serialized(row)])
                    damaged += b"\n" if newline else b""
                    self.path.write_bytes(damaged)
                    self.assert_error("corrupt-session", self.open_journal)
                    self.assertEqual(self.path.read_bytes(), damaged)

    def test_typed_json_numbers_optional_request_ref_and_empty_text_round_trip(self):
        for blocks in ([], [{"type": "reasoning", "text": "思考"}]):
            with self.subTest(blocks=blocks):
                changes = cache_changes()
                for change in changes[:2]:
                    result = change["value"].get("result", change["value"])
                    result.update(text="", blocks=copy.deepcopy(blocks))
                del changes[0]["value"]["requestRef"]
                changes[-1]["value"]["requests"]["stable"]["text"] = ""
                self.journal.append(changes)
        expected = self.journal.snapshot()
        self.journal.close()
        self.journal = self.open_journal()
        self.assertEqual(self.journal.snapshot(), expected)
        # Number 1 and 1.0 retain JSON number identity on inherited metadata.
        self.journal.close()
        self.path = Path(self.temp.name) / "numeric.jsonl"
        self.journal = self.open_journal()
        selected, batch, _ = self.history()
        values(batch)["workflow"]["requests"]["stable"]["metadata"]["ordered"][0] = 1.0
        self.journal.append(batch)
        self.assertEqual(self.journal.records["workflow"]["requests"], selected["requests"])
        expected = self.journal.snapshot()
        self.journal.close()
        self.assertEqual(self.open_journal().snapshot(), expected)

    def test_physical_damage_complete_and_no_lf_is_never_truncated(self):
        changes = cache_changes()
        self.journal.append(changes)
        self.journal.close()
        good = self.path.read_bytes()
        mutations = [
            lambda v: v["workflow"]["requests"]["stable"].update(text=None),
            lambda v: v["workflow"]["requests"]["stable"].update(text=""),
            lambda v: v["workflow"]["requests"]["stable"].update(responseRef="missing"),
            lambda v: v["workflow"]["requests"]["stable"].update(responseRef=None),
            lambda v: v["workflow"]["requests"]["stable"].update(status="failed"),
            lambda v: v["workflow"].pop("inputRef"),
            lambda v: v["input:A"].update(requestId="other"),
            lambda v: v["request:original"]["owner"].update(turnId=None),
        ]
        for index, mutate in enumerate(mutations):
            for newline in (True, False):
                with self.subTest(case=index, newline=newline):
                    row = json.loads(good)
                    mutate(values(row["changes"]))
                    damaged = serialized(row) + (b"\n" if newline else b"")
                    self.path.write_bytes(damaged)
                    self.assert_error("corrupt-session", self.open_journal)
                    self.assertEqual(self.path.read_bytes(), damaged)
        self.path.write_bytes(good[:-1])
        cold = self.open_journal()
        self.assertEqual(self.path.read_bytes(), good)
        self.assertEqual(cold.records, values(changes))
        cold.close()
        self.path.write_bytes(good + b'{"version":1,"seq":2,"changes":[')
        cold = self.open_journal()
        self.assertEqual(self.path.read_bytes(), good)
        self.assertEqual(cold.seq, 1)

    def test_body_failure_keeps_journal_usable_for_small_failure_batch(self):
        changes = cache_changes(large=True)
        before = self.state()
        with mock.patch.object(response, "_write_body",
                               side_effect=ServiceError("storage-failed", 503)):
            self.assert_error("storage-failed", lambda: self.journal.append(changes))
        self.assertEqual(self.state(), before)
        self.assertFalse(self.journal._faulted)
        self.journal.append([{"id": "attempt:original:1", "value": {
            "number": 1, "status": "failed", "reason": "storage-failed"}}])
        self.assertEqual(self.journal.seq, 1)
        self.assertNotIn("workflow", self.journal.snapshot())

    def test_legacy_cache_and_business_deep_json_are_opaque_without_backfill(self):
        opaque = {"responseRef": None, "text": {"business": []}, "status": "wrong"}
        workflow = {"inputRef": None, "requests": {
            "legacy": {"status": "completed", "text": "old"},
            "nested": {"business": copy.deepcopy(opaque)},
            "scalar": None,
        }, "state": copy.deepcopy(opaque), "saved": {"1": copy.deepcopy(opaque)},
            "investigations": {"i": {"candidate": copy.deepcopy(opaque)}},
            "candidate": copy.deepcopy(opaque)}
        changes = [{"id": "workflow", "value": workflow}]
        changes += [{"id": key, "value": copy.deepcopy(opaque)} for key in (
            "workflow:other", "business:cache", "input:legacy", "state")]
        with mock.patch.object(response, "_read_body", side_effect=AssertionError("body read")), \
                mock.patch.object(response, "_write_body", side_effect=AssertionError("body write")), \
                mock.patch.object(Journal, "snapshot", side_effect=AssertionError("history")):
            self.journal.append(changes)
            self.assertEqual(self.rows()[0]["changes"], changes)
            self.journal.close()
            cold = self.open_journal()
        self.assertEqual(cold.records, values(changes))
