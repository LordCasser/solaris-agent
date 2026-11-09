"""Committed versions of one Journal record within a fixed upper bound."""

import tempfile
import unittest
from pathlib import Path

from solaris_agent import ServiceError
from solaris_agent.storage.journal import MAX_RECORD_BYTES, Journal


class JournalVersionsTests(unittest.TestCase):
    def test_versions_preserve_order_identity_and_fixed_upper_bound(self):
        with tempfile.TemporaryDirectory() as temp:
            journal = Journal(Path(temp) / "session.jsonl")
            try:
                self.assertEqual(journal.versions("item"), [])
                journal.append([{"id": "item", "value": {"round": 1}}])
                journal.append([{"id": "other", "value": "separate"}])
                journal.append([{"id": "item", "value": None}])
                upper = journal.seq
                captured = journal.versions("item")
                journal.append([{"id": "item", "value": {"round": 2}}])

                expected = [(1, {"round": 1}), (3, None)]
                self.assertEqual(captured, expected)
                self.assertEqual(journal.versions("item", until_seq=upper), expected)
                self.assertEqual(journal.versions("item", until_seq=2), expected[:1])
                self.assertEqual(journal.versions("item", until_seq=0), [])
                self.assertEqual(journal.versions("missing"), [])
                self.assertEqual(journal.versions("other"), [(2, "separate")])
                self.assertEqual(
                    journal.versions("item", until_seq=100),
                    expected + [(4, {"round": 2})],
                )
            finally:
                journal.close()

    def test_mutating_inputs_records_and_results_preserves_versions(self):
        with tempfile.TemporaryDirectory() as temp:
            journal = Journal(Path(temp) / "session.jsonl")
            try:
                value = {"nested": [{"text": "committed"}]}
                journal.append([{"id": "item", "value": value}])
                value["nested"][0]["text"] = "changed input"
                journal.records["item"] = {"nested": [{"text": "replacement"}]}
                journal.records["item"]["nested"][0]["text"] = "changed records"
                result = journal.versions("item")
                result[0][1]["nested"][0]["text"] = "changed result"
                result.append((99, "local"))

                self.assertEqual(
                    journal.versions("item"),
                    [(1, {"nested": [{"text": "committed"}]})],
                )
            finally:
                journal.close()

    def test_rejected_append_and_cold_reopen_preserve_committed_versions(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "session.jsonl"
            journal = Journal(path)
            try:
                journal.append([{"id": "item", "value": "first"}])
                journal.append([{"id": "item", "value": ["second"]}])
                expected = journal.versions("item")
                bytes_before = path.read_bytes()
                with self.assertRaises(ServiceError) as raised:
                    journal.append([{"id": "item", "value": "x" * MAX_RECORD_BYTES}])
                self.assertEqual(
                    (raised.exception.code, raised.exception.status),
                    ("record-too-large", 413),
                )
                self.assertEqual(journal.seq, 2)
                self.assertEqual(journal.versions("item"), expected)
                self.assertEqual(path.read_bytes(), bytes_before)
            finally:
                journal.close()
            self.assertEqual(journal.versions("item"), expected)

            reopened = Journal(path)
            try:
                self.assertEqual(reopened.versions("item"), expected)
                self.assertEqual(reopened.versions("item", until_seq=1), expected[:1])
            finally:
                reopened.close()


if __name__ == "__main__":
    unittest.main()
