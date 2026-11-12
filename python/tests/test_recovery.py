"""Recovery tests: replay idempotency, interrupted finalize, corruption, volume lock."""

import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ServiceError
from solaris_agent.core.surface import snapshot, usage

from .fakes import FakeProtocol, PRINCIPAL, make_server


class RecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-recovery-")
        self.data_dir = Path(self._temp.name)

    async def asyncTearDown(self):
        self._temp.cleanup()

    def _journal_path(self, session_id) -> Path:
        return self.data_dir / "gen" / (session_id + ".jsonl")

    def _write_journal(self, session_id, complete: bytes, tail: bytes = b"") -> Path:
        path = self._journal_path(session_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(complete + tail)
        return path

    @staticmethod
    def _line(record) -> bytes:
        return (json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8")

    def _session_line(self, session_id) -> bytes:
        value = {"sessionId": session_id, "channel": "gen", "kind": "generation",
                 "createdAt": "2026-01-01T00:00:00Z"}
        return self._line({"version": 1, "seq": 1,
                           "changes": [{"id": "session", "value": value}]})

    def _input_line(self, seq, request_id, value) -> bytes:
        return self._line({"version": 1, "seq": seq,
                           "changes": [{"id": "input:" + request_id, "value": value}]})

    async def test_completed_input_survives_restart_without_rerun(self):
        first_protocol = FakeProtocol(text="answer")
        first = make_server(self.data_dir, first_protocol)
        session_id = str(uuid4())
        session = first.create_session(channel="gen", session_id=session_id,
                                       principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        await first.close()
        second_protocol = FakeProtocol(text="other")
        reopened = make_server(self.data_dir, second_protocol)
        restored = reopened.create_session(channel="gen", session_id=session_id,
                                           principal=PRINCIPAL)
        self.assertEqual(restored.view()["status"], "completed")
        again = await restored.submit(request_id="r1", content="hello")
        self.assertEqual(await again.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        self.assertEqual(first_protocol.calls, 1)
        self.assertEqual(second_protocol.calls, 0)
        await reopened.close()

    async def test_interrupted_input_fails_on_recover(self):
        session_id = str(uuid4())
        accepted = {"requestId": "r1", "content": "hello", "status": "accepted",
                    "acceptedAt": "2026-01-01T00:00:01Z"}
        complete = self._session_line(session_id) + self._input_line(2, "r1", accepted)
        self._write_journal(session_id, complete)
        server = make_server(self.data_dir, FakeProtocol())
        session = server.create_session(channel="gen", session_id=session_id,
                                        principal=PRINCIPAL)
        self.assertEqual(session.view()["status"], "accepted")
        submission = await session.submit(request_id="r1", content="hello")
        server.recover()
        self.assertEqual(await submission.wait(), {"status": "failed", "code": "result-unknown"})
        self.assertEqual(session.view()["status"], "failed")
        records = [json.loads(line)
                   for line in self._journal_path(session_id).read_text(encoding="utf-8").splitlines()]
        self.assertEqual([record["seq"] for record in records], [1, 2, 3])
        terminal = records[-1]["changes"][0]["value"]
        self.assertEqual(terminal["status"], "failed")
        self.assertEqual(terminal["code"], "result-unknown")
        server.recover()
        self.assertEqual(session.view()["status"], "failed")
        await server.close()

    async def test_incomplete_tail_line_is_truncated_on_reopen(self):
        session_id = str(uuid4())
        completed = {"requestId": "r1", "content": "hello", "status": "completed",
                     "output": {"text": "ANSWER"}, "completedAt": "2026-01-01T00:00:02Z"}
        complete = self._session_line(session_id) + self._input_line(2, "r1", completed)
        torn = b'{"version":1,"seq":3,"chang'
        path = self._write_journal(session_id, complete, torn)
        server = make_server(self.data_dir, FakeProtocol())
        session = server.create_session(channel="gen", session_id=session_id,
                                        principal=PRINCIPAL)
        self.assertEqual(session.view()["status"], "completed")
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        repaired = path.read_bytes()
        self.assertTrue(repaired.startswith(complete))
        self.assertFalse(torn in repaired)
        self.assertEqual(len(repaired.decode("utf-8").splitlines()), 2)
        await server.close()

    async def test_mid_file_corruption_is_rejected_without_repair(self):
        session_id = str(uuid4())
        completed = {"requestId": "r1", "content": "hello", "status": "completed",
                     "output": {"text": "ANSWER"}, "completedAt": "2026-01-01T00:00:02Z"}
        complete = (self._session_line(session_id) + b'{"broken":\n'
                    + self._input_line(3, "r1", completed))
        path = self._write_journal(session_id, complete)
        server = make_server(self.data_dir, FakeProtocol())
        with self.assertRaises(ServiceError) as raised:
            server.create_session(channel="gen", session_id=session_id,
                                  principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "corrupt-session")
        self.assertEqual(raised.exception.status, 503)
        self.assertEqual(path.read_bytes(), complete)
        await server.close()

    async def test_a_numbered_attempt_key_survives_reopen(self):
        """The written `attempt:<ref>:<number>` key reads back after a restart.

        The read side splits the reference at the last colon and takes the
        ordinal from the record, so a reopened session — and every usage total
        over it — sees the same attempt instead of corrupting on the new shape.
        """
        session_id = str(uuid4())
        first = make_server(self.data_dir, FakeProtocol(text="answer"))
        session = first.create_session(channel="gen", session_id=session_id,
                                       principal=PRINCIPAL)
        await (await session.submit(request_id="r1", content="hello")).wait()
        await first.close()
        reopened = make_server(self.data_dir, FakeProtocol(text="other"))
        restored = reopened.create_session(channel="gen", session_id=session_id,
                                           principal=PRINCIPAL)
        records = dict(restored._journal.records)
        keys = [key for key in records if key.startswith("attempt:")]
        self.assertEqual(len(keys), 1)
        ref, _, number = keys[0][len("attempt:"):].rpartition(":")
        self.assertEqual(number, "1")
        self.assertEqual(records[keys[0]]["number"], 1)
        self.assertEqual([item["number"] for item in snapshot.attempts(records)[ref]],
                         [1])
        self.assertEqual(usage.usage_view(records, restored._journal.seq)
                         ["totals"]["attempts"], 1)
        self.assertEqual((await (await restored.submit(
            request_id="r1", content="hello")).wait())["status"], "completed")
        await reopened.close()

    async def test_both_attribution_axes_read_back_after_reopen(self):
        """A reopened volume still reads origin and purpose off its requests.

        The attribution is frozen into the request record, so a cold replay
        needs no re-derivation: both axes and the owner come back from the
        journal and every grouping over them still partitions the attempts.
        """
        session_id = str(uuid4())
        first = make_server(self.data_dir, FakeProtocol(text="answer"))
        session = first.create_session(channel="gen", session_id=session_id,
                                       principal=PRINCIPAL)
        await (await session.submit(request_id="r1", content="hello")).wait()
        await first.close()
        reopened = make_server(self.data_dir, FakeProtocol(text="other"))
        restored = reopened.create_session(channel="gen", session_id=session_id,
                                           principal=PRINCIPAL)
        records = dict(restored._journal.records)
        [request] = snapshot.requests(records).values()
        self.assertEqual((request["origin"], request["purpose"]),
                         ("generation", "answer"))
        self.assertEqual(request["owner"], {"submissionId": "r1"})
        view = usage.usage_view(records, restored._journal.seq)
        self.assertEqual([group["origin"] for group in view["byOrigin"]],
                         ["generation"])
        self.assertEqual([group["purpose"] for group in view["byPurpose"]],
                         ["answer"])
        await reopened.close()

    async def test_second_server_on_same_volume_is_rejected(self):
        first = make_server(self.data_dir, FakeProtocol())
        with self.assertRaises(ServiceError) as raised:
            make_server(self.data_dir, FakeProtocol())
        self.assertEqual(raised.exception.code, "volume-already-open")
        self.assertEqual(raised.exception.status, 409)
        self.assertEqual(raised.exception.details, {"constraint": "storage-owner"})
        await first.close()
        third = make_server(self.data_dir, FakeProtocol())
        await third.close()


if __name__ == "__main__":
    unittest.main()
