"""Explicit main turn references at the real Journal boundary, without Session."""

import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from solaris_agent import ServiceError
from solaris_agent.storage import response
from solaris_agent.storage.journal import Journal, MAX_RECORD_BYTES
from .test_response_codec import changes_for, large_changes, serialized


def terminal_changes(large=False):
    changes = large_changes() if large else changes_for()
    request = changes[0]["value"]
    request.update(
        purpose="answer",
        owner={"turnId": "original", "submissionId": "input-original",
               "conversationKey": "conversation:main"},
        historySource={"branchId": None, "head": None, "untilCommit": 0,
                       "conversationKey": "conversation:main",
                       "conversationId": "original-cid"},
    )
    changes.append({"id": "turn:original", "value": {
        "turnId": "original", "requestId": "input-original",
        "status": "completed", "responseRef": request["requestRef"],
        "output": request["result"]["text"], "startedAt": 1, "finishedAt": 2,
        "metadata": {"empty": [], "nested": {"retained": True}},
    }})
    return changes


class ResponseTerminalCodecTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-terminal-codec-")
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "session.jsonl"
        self.journal = self.open_journal()

    def open_journal(self):
        journal = Journal(self.path)
        self.addCleanup(journal.close)
        return journal

    def assert_corrupt(self, operation):
        with self.assertRaises(ServiceError) as raised:
            operation()
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("corrupt-session", 503))

    def state(self):
        return (self.journal.seq, copy.deepcopy(self.journal.records),
                self.journal.snapshot(), copy.deepcopy(self.journal._versions),
                self.path.read_bytes())

    def test_inline_large_orders_cross_batch_cold_versions_and_query_io(self):
        for large in (False, True):
            for mode in ("forward", "reverse", "cross"):
                with self.subTest(large=large, mode=mode), \
                        tempfile.TemporaryDirectory() as temp:
                    self.path = Path(temp) / "session.jsonl"
                    journal = self.open_journal()
                    changes = terminal_changes(large)
                    expected = copy.deepcopy(changes)
                    if large:
                        self.assertGreater(len(serialized(changes)), MAX_RECORD_BYTES)
                    if mode == "cross":
                        journal.append(changes[:2])
                        journal.append(changes[2:])
                    else:
                        journal.append(changes if mode == "forward"
                                       else list(reversed(changes)))
                    self.assertEqual(changes, expected)
                    self.assertIs(journal.records["turn:original"], changes[2]["value"])
                    physical = [c for row in self.path.read_bytes().splitlines()
                                for c in json.loads(row)["changes"]]
                    turn = next(c["value"] for c in physical
                                if c["id"] == "turn:original")
                    self.assertEqual(turn, {k: v for k, v in expected[2]["value"].items()
                                            if k != "output"})
                    canonical = next(c["value"] for c in physical
                                     if c["id"] == expected[0]["id"])
                    blocks = expected[0]["value"]["result"]["blocks"]
                    if large:
                        [body] = self.path.with_suffix(".artifacts").glob("*.json")
                        self.assertEqual(body.read_bytes(), serialized({"blocks": blocks}))
                        self.assertEqual(canonical["result"], {"stop": "stop"})
                    else:
                        self.assertEqual(canonical["result"], {"stop": "stop", "blocks": blocks})
                        self.assertFalse(self.path.with_suffix(".artifacts").exists())
                    self.assertTrue(all(len(line) <= MAX_RECORD_BYTES for line in
                                        self.path.read_bytes().splitlines(True)))
                    seq, saved = journal.seq, journal.snapshot()
                    revised = copy.deepcopy(expected[2])
                    revised["value"]["metadata"]["nested"]["retained"] = False
                    journal.append([revised])
                    latest, order = journal.snapshot(), list(journal.records)
                    journal.close()
                    complete = self.path.read_bytes()
                    self.path.write_bytes(complete[:-1])
                    cold = self.open_journal()
                    self.assertEqual(self.path.read_bytes(), complete)
                    self.assertEqual(cold.records, latest)
                    self.assertEqual(list(cold.records), order)
                    with mock.patch.object(response, "_read_body", side_effect=AssertionError("query IO")):
                        self.assertEqual(cold.snapshot(until_seq=seq), saved)
                        versions = cold.versions("turn:original")
                        self.assertEqual(versions, [(seq, expected[2]["value"]),
                                                    (seq + 1, revised["value"])])
                        versions[0][1]["metadata"]["nested"].clear()
                        snapshot = cold.snapshot()
                        snapshot["turn:original"]["metadata"]["empty"].append(1)
                        self.assertEqual(cold.snapshot(), latest)
                        self.assertEqual(cold.versions("turn:original")[0][1], expected[2]["value"])

    def test_saved_source_identity_survives_latest_main_cid(self):
        changes = terminal_changes()
        self.journal.append(changes[:2])
        self.journal.append([{"id": "conversation:main", "value": {
            "conversationId": "replacement-cid"}}, changes[2]])
        saved = self.journal.snapshot()
        self.journal.close()
        self.assertEqual(self.open_journal().records, saved)

    def test_invalid_reference_or_body_rejects_whole_batch_before_body_io(self):
        mutations = [
            lambda c: c[2].update(id="turn:wrong"),
            lambda c: c[2]["value"].update(turnId=""),
            lambda c: c[2]["value"].update(turnId=[]),
            lambda c: c[2]["value"].update(status="running"),
            lambda c: c[2]["value"].update(responseRef="missing"),
            lambda c: c[2]["value"].update(responseRef=""),
            lambda c: c[2]["value"].update(responseRef=None),
            lambda c: c[2]["value"].update(responseRef=[]),
            lambda c: c[0]["value"].update(requestRef="wrong"),
            lambda c: c[0]["value"].pop("result"),
            lambda c: c[0]["value"].update(result=None),
            lambda c: c[0]["value"].update(owner=[]),
            lambda c: c[0]["value"]["owner"].update(turnId=""),
            lambda c: c[0]["value"]["owner"].update(submissionId=""),
            lambda c: c[0]["value"]["owner"].update(conversationKey=""),
            lambda c: c[0]["value"]["owner"].update(turnId="wrong"),
            lambda c: c[0]["value"]["owner"].update(submissionId="wrong"),
            lambda c: c[2]["value"].pop("requestId"),
            lambda c: c[0]["value"]["owner"].update(conversationKey="conversation:child"),
            lambda c: c[0]["value"]["historySource"].update(conversationKey="conversation:child"),
            lambda c: c[0]["value"]["historySource"].update(conversationId=""),
            lambda c: c[0]["value"].pop("historySource"),
            lambda c: c[2]["value"].update(output="wrong"),
            lambda c: c[2]["value"].update(output={"text": "wrong"}),
            lambda c: c[2]["value"].pop("output"),
        ]
        for purpose in ("ask", "generation", "direct", "summary"):
            mutations.append(lambda c, p=purpose: c[0]["value"].update(purpose=p))
        for stop in ("tools", "length"):
            def change_stop(c, s=stop):
                c[0]["value"]["result"]["stop"] = s
                c[1]["value"]["stop"] = s
            mutations.append(change_stop)
        def other_owner(c):
            other = copy.deepcopy(c[0])
            other["id"] = "request:other"
            other["value"]["requestRef"] = "other"
            other["value"]["owner"]["turnId"] = "other"
            c[2]["value"]["responseRef"] = "other"
            c.append(other)
        mutations.append(other_owner)
        self.journal.append([{"id": "existing", "value": {"keep": True}}])
        for index, mutate in enumerate(mutations):
            with self.subTest(case=index):
                changes = terminal_changes(large=True)
                mutate(changes)
                before, inputs = self.state(), copy.deepcopy(changes)
                with mock.patch.object(response, "_write_body", side_effect=AssertionError("write IO")), \
                        mock.patch.object(response, "_read_body", side_effect=AssertionError("read IO")):
                    self.assert_corrupt(lambda: self.journal.append(changes))
                self.assertEqual(changes, inputs)
                self.assertEqual(self.state(), before)
                self.assertFalse(self.path.with_suffix(".artifacts").exists())

    def test_whole_candidate_revision_cannot_rebind_original_owner(self):
        changes = terminal_changes()
        self.journal.append(changes[:2])
        revised = copy.deepcopy(changes[0])
        revised["value"]["owner"]["submissionId"] = "other-input"
        before = self.state()
        for batch in ([changes[2], revised], [revised, changes[2]]):
            self.assert_corrupt(lambda: self.journal.append(batch))
            self.assertEqual(self.state(), before)

    def test_physical_corruption_complete_line_and_tail_never_truncated(self):
        self.journal.append(terminal_changes())
        self.journal.close()
        good = self.path.read_bytes()
        mutations = [
            lambda v: v.update(responseRef="missing"),
            lambda v: v.update(output=""),
            lambda v: v.update(output=None),
            lambda v: v.update(turnId="wrong"),
            lambda v: v.update(requestId="wrong"),
            lambda v: v.update(status="failed"),
        ]
        for index, mutate in enumerate(mutations):
            for tail in (False, True):
                with self.subTest(case=index, tail=tail):
                    row = json.loads(good)
                    mutate(row["changes"][2]["value"])
                    damaged = serialized(row) + (b"" if tail else b"\n")
                    self.path.write_bytes(damaged)
                    self.assert_corrupt(self.open_journal)
                    self.assertEqual(self.path.read_bytes(), damaged)
        self.path.write_bytes(good + b'{"version":1,"seq":2,"changes":[')
        cold = self.open_journal()
        self.assertEqual(self.path.read_bytes(), good)
        self.assertEqual(cold.seq, 1)

    def test_empty_text_and_reasoning_only_are_valid(self):
        for blocks in ([], [{"type": "reasoning", "text": "private"}]):
            changes = terminal_changes()
            for change in changes[:2]:
                result = change["value"].get("result", change["value"])
                result.update(text="", blocks=copy.deepcopy(blocks))
            changes[2]["value"]["output"] = ""
            self.journal.append(changes)
        saved = self.journal.snapshot()
        self.journal.close()
        self.assertEqual(self.open_journal().records, saved)

    def test_opaque_old_turn_and_other_business_outputs_keep_all_metadata(self):
        text = changes_for()[0]["value"]["result"]["text"]
        values = [
            {"output": text, "status": "completed", "turnId": "legacy",
             "metadata": {"responseRef": "missing", "output": text}},
            {"output": {"end": text, "readOutput": text}, "responseRef": "missing"},
        ]
        changes = [{"id": "turn:legacy", "value": values[0]}]
        changes += [{"id": key, "value": copy.deepcopy(values[1])}
                    for key in ("input:legacy", "workflow:legacy", "business:output",
                                "conversation:child", "cache:legacy")]
        changes.append({"id": "turn:opaque", "value": [values[1]]})
        self.journal.append(changes_for())
        with mock.patch.object(response, "_write_body", side_effect=AssertionError("IO")), \
                mock.patch.object(response, "_read_body", side_effect=AssertionError("IO")):
            self.journal.append(changes)
            row = json.loads(self.path.read_bytes().splitlines()[-1])
            self.assertEqual(row["changes"], changes)
            saved = self.journal.snapshot()
            self.journal.close()
            self.assertEqual(self.open_journal().records, saved)
