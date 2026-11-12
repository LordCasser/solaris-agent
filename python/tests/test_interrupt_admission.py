"""Admission rejection at the real Journal size boundary."""

import asyncio
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ServiceError
from solaris_agent.storage.journal import MAX_RECORD_BYTES

from .fakes import PendingProtocol, PRINCIPAL, make_interactive_server


class InterruptAdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def test_oversized_batch_keeps_the_running_turn_unchanged(self):
        """A refused combined append creates no facts or submission handle."""
        with tempfile.TemporaryDirectory(
                prefix="solaris-interrupt-admission-") as temporary:
            data_dir = Path(temporary)
            protocol = PendingProtocol(text="r1 completed")
            server = make_interactive_server(data_dir, protocol)
            session = server.create_session(
                channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
            try:
                active = await asyncio.wait_for(
                    session.submit(request_id="r1", content="question-1"), 2)
                await asyncio.wait_for(protocol.started.wait(), 2)

                journal_path = (data_dir / "chat" /
                                f"{session.session_id}.jsonl")
                journal_before = journal_path.read_bytes()
                submissions_before = dict(session._submissions)
                content = "x" * (MAX_RECORD_BYTES + 1)
                self.assertGreater(len(content.encode("utf-8")),
                                   MAX_RECORD_BYTES)

                with self.assertRaises(ServiceError) as raised:
                    await asyncio.wait_for(
                        session.interrupt_and_send(
                            request_id="oversized", content=content), 2)

                self.assertEqual(
                    (raised.exception.code, raised.exception.status),
                    ("record-too-large", 413))
                self.assertEqual(journal_path.read_bytes(), journal_before,
                                 "拒绝必须让 journal 字节完全不变")
                self.assertEqual(session._submissions, submissions_before,
                                 "拒绝不得登记新的 Submission")
                self.assertNotIn("oversized", session._submissions)
                self.assertNotIn("input:oversized", session._journal.records)
                self.assertNotIn("stop", session._journal.records)

                turn_id = session._journal.records["input:r1"]["turnId"]
                self.assertEqual(
                    session._journal.records[f"turn:{turn_id}"]["status"],
                    "running", "旧 turn 在拒绝后仍保持 running")

                protocol.release.set()
                result = await asyncio.wait_for(active.wait(), 2)
                self.assertEqual(result["status"], "completed")
            finally:
                protocol.release.set()
                await asyncio.wait_for(server.close(), 3)
