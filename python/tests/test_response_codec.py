"""Request canonical bodies through the real Journal persistence boundary."""

import copy
import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from solaris_agent import ServiceError
from solaris_agent.storage import response
from solaris_agent.storage.journal import Journal, MAX_RECORD_BYTES


def serialized(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def changes_for(blocks=None, ref="original:request", number=1):
    if blocks is None:
        blocks = [
            {"type": "reasoning", "text": "先想🤔\"\\"},
            {"type": "text", "text": "第一\"段"},
            {"type": "reasoning", "text": ""},
            {"type": "text", "text": "\n第二段🌞"},
        ]
    result = {"text": "".join(b["text"] for b in blocks if b["type"] == "text"),
              "blocks": blocks, "stop": "stop"}
    return [
        {"id": "request:" + ref,
         "value": {"requestRef": ref, "model": "provider/model",
                   "result": result}},
        {"id": f"attempt:{ref}:{number}",
         "value": {"number": number, "status": "succeeded", "responseRef": ref,
                   **copy.deepcopy(result), "usage": {"output": 7},
                   "toolCalls": [], "metadata": {"original": True}}},
    ]


def large_changes():
    # 300k text characters plus interleaved reasoning, escaping and Unicode.
    return changes_for([
        {"type": "text", "text": '界"\\' * 50_000},
        {"type": "reasoning", "text": '思考🌞"\\' * 10_000},
        {"type": "text", "text": '文"\\' * 50_000},
    ])


class ResponseCodecTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-response-")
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
        self.assertEqual(raised.exception.code, code)
        return raised.exception

    def state(self):
        return (self.journal.seq, self.journal.snapshot(),
                copy.deepcopy(self.journal._versions), self.path.read_bytes())

    def physical(self):
        return [json.loads(line) for line in self.path.read_bytes().splitlines()]

    def body_file(self):
        [body] = self.path.with_suffix(".artifacts").glob("*.json")
        return body

    def test_small_same_batch_both_orders_and_cold_insertion_order(self):
        for reverse in (False, True):
            with self.subTest(reverse=reverse):
                changes = changes_for(ref="request" + str(reverse))
                if reverse:
                    changes.reverse()
                before = copy.deepcopy(changes)
                self.journal.append(changes)
                self.assertEqual(changes, before)
                for change in changes:
                    self.assertIs(self.journal.records[change["id"]], change["value"])
                physical = self.physical()[-1]["changes"]
                request = next(c["value"] for c in physical if c["id"].startswith("request:"))
                attempt = next(c["value"] for c in physical if c["id"].startswith("attempt:"))
                self.assertEqual(set(request["result"]), {"blocks", "stop"})
                self.assertNotIn("resultBody", request)
                self.assertNotIn("text", attempt)
                self.assertNotIn("blocks", attempt)
                self.assertEqual(attempt["usage"], {"output": 7})
        expected = self.journal.snapshot()
        expected_ids = list(self.journal.records)
        self.journal.close()
        cold = self.open_journal()
        self.assertEqual(cold.records, expected)
        self.assertEqual(list(cold.records), expected_ids)
        self.assertEqual(list(cold.snapshot()), expected_ids)
        self.assertFalse(self.path.with_suffix(".artifacts").exists())

    def test_later_batch_attempt_uses_exact_original_request(self):
        request, attempt = changes_for()
        self.journal.append([request])
        self.journal.append([attempt])
        self.assertEqual(self.journal.versions(attempt["id"]), [(2, attempt["value"])])
        self.journal.close()
        cold = self.open_journal()
        self.assertEqual(cold.records[attempt["id"]], attempt["value"])
        self.assertEqual(cold.snapshot(seqs={2}), {attempt["id"]: attempt["value"]})

    def test_large_body_single_physical_copy_full_versions_and_tail_repair(self):
        changes = large_changes()
        naive = serialized({"version": 1, "seq": 1, "changes": changes})
        self.assertGreater(len(naive), MAX_RECORD_BYTES)
        before = copy.deepcopy(changes)
        self.journal.append(changes)
        self.assertEqual(changes, before)
        [row] = self.physical()
        request, attempt = [change["value"] for change in row["changes"]]
        self.assertEqual(request["result"], {"stop": "stop"})
        self.assertEqual(set(request["resultBody"]), {"artifactRef", "bytes"})
        self.assertNotIn("text", attempt)
        self.assertNotIn("blocks", attempt)
        body = self.body_file().read_bytes()
        self.assertEqual(body, serialized({"blocks": changes[0]["value"]["result"]["blocks"]}))
        self.assertEqual(request["resultBody"], {
            "artifactRef": hashlib.sha256(body).hexdigest(), "bytes": len(body),
        })
        self.assertLess(len(self.path.read_bytes()), MAX_RECORD_BYTES)
        expected = self.journal.snapshot()
        versions = {c["id"]: [(1, c["value"])] for c in changes}
        self.journal.close()
        complete = self.path.read_bytes()
        self.path.write_bytes(complete[:-1])
        cold = self.open_journal()
        self.assertEqual(cold.records, expected)
        self.assertEqual(self.path.read_bytes(), complete)
        with mock.patch.object(response, "_read_body", side_effect=AssertionError("body I/O")):
            self.assertEqual(cold.snapshot(), expected)
            for identifier in expected:
                self.assertEqual(cold.versions(identifier), versions[identifier])
        cold.close()
        with self.path.open("ab") as handle:
            handle.write(b'{"version":1,"seq":2,"changes":[')
        repaired = self.open_journal()
        self.assertEqual(repaired.snapshot(), expected)
        self.assertEqual(repaired.seq, 1)
        self.assertEqual(self.path.read_bytes(), complete)

    def test_actual_utf8_threshold_and_empty_adjacent_blocks(self):
        for size, external in ((8151, False), (8152, True)):
            # {"blocks":[{"type":"text","text":"..."}]} is 38 bytes overhead.
            blocks = [{"type": "text", "text": "界" + "a" * size}]
            body = serialized({"blocks": blocks})
            self.assertEqual(len(body), 8192 + int(external))
            changes = changes_for(blocks, ref="size" + str(size))
            self.journal.append(changes)
            request = self.physical()[-1]["changes"][0]["value"]
            self.assertEqual("resultBody" in request, external)
        for blocks in ([], [{"type": "text", "text": ""}, {"type": "text", "text": ""}]):
            self.journal.append(changes_for(blocks, ref="empty" + str(len(blocks))))
        self.journal.close()
        self.open_journal()

    def test_inputs_live_mirrors_and_query_returns_cannot_mutate_versions(self):
        changes = changes_for()
        expected = {c["id"]: copy.deepcopy(c["value"]) for c in changes}
        self.journal.append(changes)
        changes[0]["value"]["result"]["blocks"][0]["text"] = "mutated original"
        self.journal.records[changes[1]["id"]]["blocks"][0]["text"] = "mutated live mirror"
        snap = self.journal.snapshot()
        snap[changes[0]["id"]]["result"]["blocks"].clear()
        versions = self.journal.versions(changes[1]["id"])
        versions[0][1]["blocks"].clear()
        self.assertEqual(self.journal.snapshot(), expected)
        self.assertEqual(self.journal.versions(changes[1]["id"]), [(1, expected[changes[1]["id"]])])

    def test_invalid_logical_results_and_references_publish_nothing(self):
        mutations = [
            lambda c: c[0]["value"].update(requestRef="wrong"),
            lambda c: c[0]["value"].update(resultBody={}),
            lambda c: c[0]["value"]["result"].update(text="wrong"),
            lambda c: c[0]["value"]["result"].update(stop="wrong"),
            lambda c: c[0]["value"]["result"].update(usage={}),
            lambda c: c[0]["value"]["result"].update(blocks=[{"type": "tool", "text": ""}]),
            lambda c: c[0]["value"]["result"]["blocks"][0].update(extra=True),
            lambda c: c[0]["value"]["result"].update(blocks="wrong"),
            lambda c: c[1]["value"].update(responseRef="different"),
            lambda c: c[1]["value"].update(requestRef="different"),
            lambda c: c[1]["value"].update(number=2),
            lambda c: c[1]["value"].update(number=True),
            lambda c: c[1]["value"].update(status="failed"),
            lambda c: c[1]["value"].update(text="wrong"),
            lambda c: c[1]["value"].update(stop="length"),
            lambda c: c[1]["value"].update(blocks=[]),
            lambda c: c[1]["value"].pop("blocks"),
            lambda c: c[0]["value"].pop("result"),
        ]
        for mutate in mutations:
            with self.subTest(mutate=mutate):
                changes = changes_for()
                mutate(changes)
                before = self.state()
                self.assert_error("corrupt-session", lambda: self.journal.append(changes))
                self.assertEqual(self.state(), before)
        # Both requests have identical text. Explicit ref still must match key.
        original = changes_for(ref="original")
        other = changes_for(ref="other")
        original[1]["value"]["responseRef"] = "other"
        self.assert_error("corrupt-session", lambda: self.journal.append([original[0], other[0], original[1]]))
        self.assertEqual(self.journal.seq, 0)

    def test_original_validation_precedes_artifact_io(self):
        for invalid, code in (([{"id": "bad/key", "value": 1}], "invalid-change"),
                              (changes_for() * 2, "invalid-change"),
                              (changes_for() + [{"id": "other", "value": object()}], "invalid-json")):
            with mock.patch.object(response, "encode", side_effect=AssertionError("codec ran")):
                self.assert_error(code, lambda: self.journal.append(invalid))

    def test_no_result_legacy_rows_and_unreferenced_attempts_have_no_body_io(self):
        changes = [
            {"id": "request:old", "value": {"model": "old"}},
            {"id": "request:null", "value": {"result": None}},
            {"id": "attempt:old", "value": {"number": 1, "status": "succeeded", "text": "old", "stop": "stop"}},
        ]
        with mock.patch.object(response, "_write_body", side_effect=AssertionError("write body")), mock.patch.object(response, "_read_body", side_effect=AssertionError("read body")):
            self.journal.append(changes)
            self.assertEqual(self.physical()[0]["changes"], changes)
            self.journal.close()
            cold = self.open_journal()
            self.assertEqual(cold.records, {c["id"]: c["value"] for c in changes})

    def test_referenced_legacy_attempt_keeps_original_number_and_shape(self):
        changes = changes_for(ref="legacy")
        changes[1]["id"] = "attempt:legacy"
        self.journal.append(changes)
        self.journal.close()
        cold = self.open_journal()
        self.assertEqual(cold.records["attempt:legacy"], changes[1]["value"])

    def test_body_write_or_fsync_failure_allows_small_retry(self):
        for failure in ("write", "fsync"):
            with self.subTest(failure=failure):
                before = self.state()
                if failure == "write":
                    real_temporary_file = response.tempfile.NamedTemporaryFile
                    def fail_body_write(*args, **kwargs):
                        handle = real_temporary_file(*args, **kwargs)
                        handle.write = mock.Mock(side_effect=OSError("disk full"))
                        return handle
                    patcher = mock.patch.object(
                        response.tempfile, "NamedTemporaryFile",
                        side_effect=fail_body_write)
                else:
                    real_fsync = os.fsync
                    def fail_body_fsync(fd):
                        import stat
                        if stat.S_ISREG(os.fstat(fd).st_mode):
                            raise OSError("body fsync failed")
                        real_fsync(fd)
                    patcher = mock.patch.object(response.os, "fsync", side_effect=fail_body_fsync)
                with patcher:
                    self.assert_error("storage-failed", lambda: self.journal.append(large_changes()))
                self.assertEqual(self.state(), before)
                self.assertFalse(self.journal._faulted)
                self.journal.append(changes_for(ref="retry" + failure))

    def test_existing_hash_file_verified_and_idempotent_before_journal_fsync(self):
        changes = large_changes()
        real_fsync = os.fsync
        observed = []
        def check_journal_fsync(fd):
            if fd == self.journal._handle.fileno():
                observed.append(self.body_file().read_bytes())
            real_fsync(fd)
        with mock.patch.object(response.os, "fsync", side_effect=check_journal_fsync):
            self.journal.append(changes)
            self.journal.append(changes)
        self.assertEqual(len(observed), 2)
        self.assertEqual(observed[0], observed[1])
        self.assertEqual(len(list(self.path.with_suffix(".artifacts").glob("*.json"))), 1)
        body = self.body_file()
        original = body.read_bytes()
        body.write_bytes(b"x" * len(original))
        before = self.state()
        self.assert_error("storage-failed", lambda: self.journal.append(changes))
        self.assertEqual(self.state(), before)
        self.assertFalse(self.journal._faulted)
        body.write_bytes(original[:-1])
        self.assert_error("storage-failed", lambda: self.journal.append(changes))
        self.assertEqual(self.state(), before)

    def test_other_large_field_still_rejected_after_body_persisted(self):
        changes = large_changes()
        changes[0]["value"]["metadata"] = "x" * MAX_RECORD_BYTES
        before = self.state()
        error = self.assert_error("record-too-large", lambda: self.journal.append(changes))
        self.assertEqual(error.status, 413)
        self.assertEqual(self.state(), before)
        self.assertTrue(self.body_file().exists())
        self.journal.close()
        cold = self.open_journal()
        self.assertEqual((cold.seq, cold.records, cold.snapshot()), (0, {}, {}))

    def test_journal_write_flush_and_fsync_failure_still_faults(self):
        for operation in ("write", "flush", "fsync"):
            with self.subTest(operation=operation):
                journal = self.open_journal()
                before = (journal.seq, journal.snapshot(), copy.deepcopy(journal._versions))
                if operation == "fsync":
                    patcher = mock.patch("solaris_agent.storage.journal.os.fsync", side_effect=OSError("journal fsync"))
                else:
                    patcher = mock.patch.object(journal, "_handle", wraps=journal._handle)
                with patcher as patched:
                    if operation != "fsync":
                        getattr(patched, operation).side_effect = OSError("journal " + operation)
                    self.assert_error("storage-failed", lambda: journal.append(changes_for(ref=operation)))
                self.assertEqual((journal.seq, journal.snapshot(), journal._versions), before)
                self.assertTrue(journal._faulted)
                self.assert_error("storage-failed", lambda: journal.append([{"id": "small", "value": 1}]))
                journal.close()
                # A failed fsync may leave a whole row; isolate each fault case.
                self.path.write_bytes(b"")


class ResponseCorruptionTests(unittest.TestCase):
    def assert_corrupt(self, path):
        before = path.read_bytes()
        with self.assertRaises(ServiceError) as raised:
            Journal(path)
        self.assertEqual((raised.exception.code, raised.exception.status), ("corrupt-session", 503))
        self.assertEqual(path.read_bytes(), before)

    def test_mandatory_body_damage_complete_lines_and_complete_tails(self):
        for damage in ("missing", "hash", "length", "utf8", "json", "shape", "blocks", "descriptor"):
            for tail in (False, True):
                with self.subTest(damage=damage, tail=tail), tempfile.TemporaryDirectory() as temp:
                    path = Path(temp) / "session.jsonl"
                    journal = Journal(path)
                    journal.append(large_changes())
                    journal.close()
                    row = json.loads(path.read_bytes())
                    request = row["changes"][0]["value"]
                    descriptor = request["resultBody"]
                    body_path = path.with_suffix(".artifacts") / (descriptor["artifactRef"] + ".json")
                    if damage == "missing":
                        body_path.unlink()
                    elif damage == "hash":
                        body_path.write_bytes(b"x" * descriptor["bytes"])
                    elif damage == "length":
                        descriptor["bytes"] += 1
                    elif damage == "descriptor":
                        descriptor["bytes"] = True
                    else:
                        bodies = {"utf8": b"\xff", "json": b"{broken", "shape": b'[]',
                                  "blocks": b'{"blocks":[{"type":"other","text":"x"}]}'}
                        body = bodies[damage]
                        digest = hashlib.sha256(body).hexdigest()
                        (body_path.parent / (digest + ".json")).write_bytes(body)
                        request["resultBody"] = {"artifactRef": digest, "bytes": len(body)}
                    path.write_bytes(serialized(row) + (b"" if tail else b"\n"))
                    self.assert_corrupt(path)

    def test_physical_inline_and_cross_reference_damage_never_truncated(self):
        mutations = [
            lambda row: row["changes"][0]["value"].update(requestRef="wrong"),
            lambda row: row["changes"][0]["value"]["result"].update(text="duplicated"),
            lambda row: row["changes"][0]["value"]["result"].update(stop="invalid"),
            lambda row: row["changes"][0]["value"]["result"]["blocks"][0].update(type="tool"),
            lambda row: row["changes"][1]["value"].update(responseRef="other"),
            lambda row: row["changes"][1]["value"].update(stop="length"),
            lambda row: row["changes"][1]["value"].update(text="duplicated"),
            lambda row: row["changes"][1]["value"].update(blocks=[]),
            lambda row: row["changes"][1]["value"].update(number=2),
            lambda row: row["changes"][1]["value"].update(status="pending"),
        ]
        for mutate in mutations:
            for tail in (False, True):
                with self.subTest(mutate=mutate, tail=tail), tempfile.TemporaryDirectory() as temp:
                    path = Path(temp) / "session.jsonl"
                    journal = Journal(path)
                    journal.append(changes_for())
                    journal.close()
                    row = json.loads(path.read_bytes())
                    mutate(row)
                    path.write_bytes(serialized(row) + (b"" if tail else b"\n"))
                    self.assert_corrupt(path)
