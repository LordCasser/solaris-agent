"""Fixed committed-sequence snapshots over the Journal's physical history."""

import tempfile
import unittest
from pathlib import Path

from solaris_agent import ServiceError
from solaris_agent.storage.journal import MAX_RECORD_BYTES, Journal


class JournalSnapshotTests(unittest.TestCase):
    def test_snapshot_uses_selected_versions_and_physical_upper_bound(self):
        with tempfile.TemporaryDirectory(prefix="solaris-journal-snapshot-") as temp:
            journal = Journal(Path(temp) / "session.jsonl")
            try:
                journal.append([
                    {"id": "shared", "value": "A1"},
                    {"id": "nullable", "value": "before"},
                ])
                journal.append([{"id": "shared", "value": "A2"}])
                journal.append([{"id": "other", "value": "value"}])
                journal.append([
                    {"id": "shared", "value": "A3"},
                    {"id": "nullable", "value": None},
                ])
                journal.append([{"id": "shared", "value": "A4"}])

                self.assertEqual(journal.records["shared"], "A4")
                self.assertEqual(
                    journal.snapshot(seqs={1, 3, 4, 5})["shared"], "A4"
                )
                self.assertEqual(
                    journal.snapshot(until_seq=4)["shared"], "A3"
                )
                self.assertEqual(
                    journal.snapshot(seqs={1, 3, 4, 5}, until_seq=4),
                    {"shared": "A3", "nullable": None, "other": "value"},
                )
                self.assertEqual(journal.snapshot(seqs=set()), {})
                self.assertEqual(journal.snapshot(until_seq=0), {})
            finally:
                journal.close()

    def test_live_and_cold_snapshots_match_across_tail_repair(self):
        with tempfile.TemporaryDirectory(prefix="solaris-journal-tail-") as temp:
            path = Path(temp) / "session.jsonl"
            live = Journal(path)
            live.append([{"id": "item", "value": {"version": 1}}])
            live.append([{"id": "item", "value": {"version": 2}}])
            expected = live.snapshot()
            live.close()

            with path.open("ab") as handle:
                handle.write(b'{"version":1,"seq":3,"changes":[')
            repaired_tail = Journal(path)
            try:
                self.assertEqual(repaired_tail.seq, 2)
                self.assertEqual(repaired_tail.snapshot(), expected)
                self.assertEqual(repaired_tail.snapshot(seqs={3}), {})
                repaired_tail.append([{"id": "next", "value": [1, 2]}])
                expected = repaired_tail.snapshot()
            finally:
                repaired_tail.close()

            contents = path.read_bytes()
            self.assertTrue(contents.endswith(b"\n"))
            path.write_bytes(contents[:-1])
            complete_tail = Journal(path)
            try:
                self.assertEqual(complete_tail.seq, 3)
                self.assertEqual(complete_tail.snapshot(), expected)
                self.assertTrue(path.read_bytes().endswith(b"\n"))
            finally:
                complete_tail.close()

    def test_oversized_append_does_not_publish_a_version(self):
        with tempfile.TemporaryDirectory(prefix="solaris-journal-limit-") as temp:
            path = Path(temp) / "session.jsonl"
            journal = Journal(path)
            try:
                journal.append([{"id": "item", "value": "committed"}])
                bytes_before = path.read_bytes()
                with self.assertRaises(ServiceError) as raised:
                    journal.append([
                        {"id": "item", "value": "x" * MAX_RECORD_BYTES}
                    ])

                self.assertEqual(
                    (raised.exception.code, raised.exception.status),
                    ("record-too-large", 413),
                )
                self.assertEqual(journal.seq, 1)
                self.assertEqual(journal.snapshot(), {"item": "committed"})
                self.assertEqual(journal.snapshot(seqs={2}), {})
                self.assertEqual(path.read_bytes(), bytes_before)
            finally:
                journal.close()

    def test_mutating_inputs_records_and_results_cannot_change_history(self):
        with tempfile.TemporaryDirectory(prefix="solaris-journal-copy-") as temp:
            journal = Journal(Path(temp) / "session.jsonl")
            try:
                changes = [{
                    "id": "item",
                    "value": {"nested": [{"text": "committed"}]},
                }]
                journal.append(changes)
                committed = {"item": {"nested": [{"text": "committed"}]}}

                changes[0]["value"] = {"nested": [{"text": "changed input"}]}
                journal.records["item"]["nested"][0]["text"] = "changed records"
                result = journal.snapshot(seqs={1})
                result["item"]["nested"][0]["text"] = "changed result"

                self.assertEqual(journal.snapshot(seqs={1}), committed)
            finally:
                journal.close()


if __name__ == "__main__":
    unittest.main()
