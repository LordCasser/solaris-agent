"""Typed JSON equality for explicit frozen response metadata."""

import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from solaris_agent import ServiceError
from solaris_agent.storage import response
from solaris_agent.storage.journal import Journal

from .test_response_payload_codec import payload_changes, serialized


class ResponseJsonIdentityTests(unittest.TestCase):
    def open_journal(self, path):
        journal = Journal(path)
        self.addCleanup(journal.close)
        return journal

    def assert_corrupt(self, operation):
        with self.assertRaises(ServiceError) as raised:
            operation()
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("corrupt-session", 503))

    def metadata_pair(self, original, frozen, left, right):
        original["metadata"] = {
            "flag": left,
            "nested": [{"deep": {"flag": left, "siblings": [left, "x"]}}],
            "sibling": "kept",
        }
        frozen["metadata"] = {
            "flag": right,
            "nested": [{"deep": {"flag": right, "siblings": [right, "x"]}}],
            "sibling": "kept",
        }

    def test_bool_and_number_metadata_are_rejected_in_both_directions(self):
        for left, right in ((False, 0), (0, False), (True, 1), (1, True)):
            with self.subTest(left=left, right=right), tempfile.TemporaryDirectory() as temp:
                path = Path(temp) / "session.jsonl"
                journal = self.open_journal(path)
                changes = payload_changes()
                self.metadata_pair(changes[2]["value"],
                                   changes[3]["value"]["messages"][1],
                                   left, right)
                before = (journal.seq, copy.deepcopy(journal.records),
                          journal.snapshot(), journal.versions(
                              "request:next:request"), path.read_bytes())
                with mock.patch.object(response, "_write_body",
                                       side_effect=AssertionError("body write")), \
                        mock.patch.object(response, "_read_body",
                                          side_effect=AssertionError("body read")):
                    self.assert_corrupt(lambda: journal.append(changes))
                after = (journal.seq, copy.deepcopy(journal.records),
                         journal.snapshot(), journal.versions(
                             "request:next:request"), path.read_bytes())
                self.assertEqual(after, before)
                self.assertFalse(path.with_suffix(".artifacts").exists())

    def test_physical_nested_metadata_type_damage_rejects_complete_and_tail_rows(self):
        for newline in (True, False):
            with self.subTest(newline=newline), tempfile.TemporaryDirectory() as temp:
                path = Path(temp) / "session.jsonl"
                journal = self.open_journal(path)
                changes = payload_changes()
                changes[2]["value"]["metadata"] = {"nested": [{"flag": False}]}
                changes[3]["value"]["messages"][1]["metadata"] = {
                    "nested": [{"flag": False}]}
                journal.append(changes)
                journal.close()
                row = json.loads(path.read_bytes())
                nested = row["changes"][3]["value"]["messages"][1]
                nested["metadata"]["nested"][0]["flag"] = 0
                damaged = serialized(row) + (b"\n" if newline else b"")
                path.write_bytes(damaged)
                self.assert_corrupt(lambda: Journal(path))
                self.assertEqual(path.read_bytes(), damaged)

    def test_matching_typed_metadata_and_json_numbers_round_trip(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "session.jsonl"
            journal = self.open_journal(path)
            changes = payload_changes()
            metadata = {"flag": False, "nested": [{"flag": 0}],
                        "numeric": 1}
            changes[2]["value"]["metadata"] = copy.deepcopy(metadata)
            changes[3]["value"]["messages"][1]["metadata"] = copy.deepcopy(metadata)
            changes[2]["value"]["metadata"]["numeric"] = 1.0
            journal.append(changes)
            warm = journal.snapshot()
            versions = journal.versions("request:next:request")
            journal.close()
            cold = self.open_journal(path)
            self.assertEqual(cold.snapshot(), warm)
            self.assertEqual(cold.versions("request:next:request"), versions)
            self.assertEqual(cold.records["request:next:request"]["messages"][1]["metadata"],
                             metadata)

    def test_unreferenced_and_business_json_remain_opaque(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "session.jsonl"
            journal = self.open_journal(path)
            value = {"nested": [{"flag": False}], "opaque": {"flag": 0}}
            changes = [{"id": "request:legacy", "value": {
                "messages": [{"role": "user", "content": value}],
                "business": value,
            }}]
            with mock.patch.object(response, "_write_body",
                                   side_effect=AssertionError("body IO")), \
                    mock.patch.object(response, "_read_body",
                                      side_effect=AssertionError("body IO")):
                journal.append(changes)
                self.assertEqual(journal.records["request:legacy"], {
                    "messages": [{"role": "user", "content": value}],
                    "business": value,
                })


if __name__ == "__main__":
    unittest.main()
