"""End-to-end tests of the minimal generation loop with an injected fake protocol."""

import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ModelError, ServiceError

from .fakes import FakeProtocol, PRINCIPAL, make_server


class GenerationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-generation-")
        self.data_dir = Path(self._temp.name)

    async def asyncTearDown(self):
        self._temp.cleanup()

    def _server(self, protocol):
        return make_server(self.data_dir, protocol)

    def _create(self, server):
        return server.create_session(channel="gen", session_id=str(uuid4()), principal=PRINCIPAL)

    def _journal(self, session):
        path = self.data_dir / "gen" / (session.session_id + ".jsonl")
        self.assertTrue(path.exists())
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]

    async def test_completed_submission_persists_jsonl(self):
        protocol = FakeProtocol(text="answer")
        session = self._create(self._server(protocol))
        submission = await session.submit(request_id="r1", content="hello")
        result = await submission.wait()
        self.assertEqual(result, {"status": "completed", "output": {"text": "ANSWER"}})
        self.assertEqual(session.view()["status"], "completed")
        records = self._journal(session)
        self.assertEqual([record["seq"] for record in records], list(range(1, len(records) + 1)))
        self.assertEqual(records[0]["changes"][0]["id"], "session")
        requests = [change for record in records for change in record["changes"]
                    if change["id"].startswith("request:")]
        # One completed generation is exactly one request: the freeze and the
        # response adoption land as two revisions of the same id.
        self.assertEqual(len({change["id"] for change in requests}), 1)
        frozen, answered = requests
        self.assertNotIn("result", frozen["value"])
        self.assertEqual(answered["id"], frozen["id"])
        # The physical result keeps stop and blocks; text is derivable from the
        # text blocks, so only the logical record carries it.
        self.assertEqual(set(answered["value"]["result"]), {"blocks", "stop"})
        self.assertNotIn("text", answered["value"]["result"])
        self.assertEqual(session._journal.records[answered["id"]]["result"],
                         {"text": "answer", "stop": "stop",
                          "blocks": [{"type": "text", "text": "answer"}]})
        self.assertEqual(frozen["value"]["model"], "prov/text")
        self.assertEqual(len(frozen["value"]["messages"]), 2)

    async def test_same_request_id_returns_original_submission(self):
        protocol = FakeProtocol(text="answer")
        session = self._create(self._server(protocol))
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual((await submission.wait())["status"], "completed")
        again = await session.submit(request_id="r1", content="hello")
        self.assertIs(again, submission)
        self.assertEqual((await again.wait())["status"], "completed")
        self.assertEqual(protocol.calls, 1)

    async def test_model_error_fails_submission_with_attempt_record(self):
        protocol = FakeProtocol(error=ModelError("model-auth"))
        session = self._create(self._server(protocol))
        submission = await session.submit(request_id="r1", content="hello")
        result = await submission.wait()
        self.assertEqual(result, {"status": "failed", "code": "model-auth", "retryable": False})
        self.assertEqual(session.view()["status"], "failed")
        attempts = [change for record in self._journal(session) for change in record["changes"]
                    if change["id"].startswith("attempt:")]
        self.assertEqual([change["value"]["status"] for change in attempts],
                         ["pending", "failed"])
        self.assertEqual(attempts[-1]["value"]["error"]["code"], "model-auth")
        self.assertEqual(attempts[-1]["value"]["startedAt"],
                         attempts[0]["value"]["startedAt"])

    async def test_attempt_key_carries_the_attempt_number(self):
        """Both attempt writes land under one numbered key built from the record.

        The pending registration and its terminal are the same attempt, so they
        share `attempt:<requestRef>:<number>`; a retry's second attempt would
        then take its own id instead of overwriting the first one.
        """
        protocol = FakeProtocol(error=ModelError("model-auth"))
        session = self._create(self._server(protocol))
        await (await session.submit(request_id="r1", content="hello")).wait()
        changes = [change for record in self._journal(session)
                   for change in record["changes"]]
        ref = next(change["id"] for change in changes
                   if change["id"].startswith("request:"))[len("request:"):]
        attempts = [change for change in changes
                    if change["id"].startswith("attempt:")]
        self.assertEqual({change["id"] for change in attempts},
                         {"attempt:" + ref + ":1"})
        self.assertEqual([change["value"]["number"] for change in attempts],
                         [1, 1])
        self.assertEqual([change["value"]["status"] for change in attempts],
                         ["pending", "failed"])

    async def test_second_input_id_is_rejected(self):
        session = self._create(self._server(FakeProtocol()))
        await session.submit(request_id="r1", content="hello")
        with self.assertRaises(ServiceError) as raised:
            await session.submit(request_id="r2", content="again")
        self.assertEqual(raised.exception.code, "input-limit")
        self.assertEqual(raised.exception.status, 409)

    async def test_truncated_or_tool_call_result_fails(self):
        first = self._server(FakeProtocol(text="partial", stop="length"))
        truncated = self._create(first)
        submission = await truncated.submit(request_id="r1", content="hello")
        self.assertEqual(await submission.wait(), {"status": "failed", "code": "truncated-output"})
        await first.close()
        calls = [{"id": "c1", "name": "lookup", "arguments": "{}"}]
        second = self._server(FakeProtocol(tool_calls=calls))
        tools = self._create(second)
        submission = await tools.submit(request_id="r1", content="hello")
        self.assertEqual(await submission.wait(), {"status": "failed", "code": "unexpected-tool-call"})
        await second.close()

    async def test_same_session_id_returns_original_session(self):
        server = self._server(FakeProtocol())
        session = self._create(server)
        again = server.create_session(channel="gen", session_id=session.session_id,
                                      principal=PRINCIPAL)
        self.assertIs(again, session)


if __name__ == "__main__":
    unittest.main()
