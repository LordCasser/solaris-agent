"""Execute is rechecked after a generation attempt is registered, before send."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from .fakes import PRINCIPAL, FakeProtocol, make_server


class GenerationReauthorizeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-reauthorize-")
        self.data_dir = Path(self._temp.name)

    async def asyncTearDown(self):
        self._temp.cleanup()

    async def _session(self, protocol):
        server = make_server(self.data_dir, protocol)
        return server.create_session(channel="gen", session_id=str(uuid4()),
                                     principal=PRINCIPAL)

    def _attempts(self, session):
        path = self.data_dir / "gen" / (session.session_id + ".jsonl")
        records = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
        return [change for record in records for change in record["changes"]
                if change["id"].startswith("attempt:")]

    @staticmethod
    def _commit_stop(session):
        """Commit the stop batch without joining the driver from inside it."""
        cancellation = session.cancel()
        try:
            cancellation.send(None)
        except StopIteration:
            pass
        finally:
            cancellation.close()

    async def test_revoke_during_credential_resolution_does_not_send(self):
        """A denial armed while resolving the credential closes the pending attempt."""
        protocol = FakeProtocol(text="answer")
        session = await self._session(protocol)
        execute = {"allow": True, "checks": 0}

        def authorize(access):
            if access["action"] != "execute":
                return True
            execute["checks"] += 1
            return execute["allow"]

        def resolve_credential(_principal, _reference):
            execute["allow"] = False
            return "secret"

        session.authorize = authorize
        session.resolve_credential = resolve_credential
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "forbidden"})
        self.assertEqual(protocol.calls, 0)
        self.assertGreaterEqual(execute["checks"], 2)
        attempts = self._attempts(session)
        self.assertEqual([change["value"]["status"] for change in attempts],
                         ["pending", "failed"])
        pending, failed = attempts
        self.assertEqual(failed["id"], pending["id"])
        self.assertEqual(failed["value"]["number"], pending["value"]["number"])
        self.assertEqual(failed["value"]["startedAt"], pending["value"]["startedAt"])
        self.assertEqual(failed["value"]["error"], {"code": "forbidden"})
        self.assertNotIn("usage", failed["value"])

    async def test_unconfirmed_execute_after_registration_blocks(self):
        """An unconfirmed recheck blocks and does not leave the attempt pending."""
        protocol = FakeProtocol(text="answer")
        session = await self._session(protocol)
        execute = {"decision": True}

        def authorize(access):
            if access["action"] == "execute":
                return execute["decision"]
            return True

        def resolve_credential(_principal, _reference):
            execute["decision"] = None
            return "secret"

        session.authorize = authorize
        session.resolve_credential = resolve_credential
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await submission.wait(),
                         {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(protocol.calls, 0)
        attempts = self._attempts(session)
        self.assertEqual([change["value"]["status"] for change in attempts],
                         ["pending", "failed"])
        self.assertEqual(attempts[-1]["value"]["error"],
                         {"code": "authorization-unavailable"})
        self.assertNotIn("usage", attempts[-1]["value"])
        self.assertNotEqual(attempts[-1]["value"]["status"], "pending")

    async def test_stop_before_recheck_stays_cancelled(self):
        """A stop saved before the post-registration recheck wins, with no send."""
        protocol = FakeProtocol(text="answer")
        session = await self._session(protocol)
        execute_checks = []

        def authorize(access):
            if access["action"] != "execute":
                return True
            execute_checks.append(access["action"])
            return len(execute_checks) == 1

        def resolve_credential(_principal, _reference):
            self._commit_stop(session)
            return "secret"

        session.authorize = authorize
        session.resolve_credential = resolve_credential
        submission = await session.submit(request_id="r1", content="hello")
        self.assertTrue(await submission._join(1))
        self.assertEqual(protocol.calls, 0)
        self.assertEqual(execute_checks, ["execute"])
        self.assertEqual(session.view()["status"], "cancelled")
        self.assertFalse(any(change["value"]["status"] == "pending"
                             for change in self._attempts(session)))

    async def test_allowed_recheck_sends_once(self):
        protocol = FakeProtocol(text="answer")
        session = await self._session(protocol)
        submission = await session.submit(request_id="r1", content="hello")
        result = await submission.wait()
        self.assertEqual(result["status"], "completed")
        self.assertEqual(protocol.calls, 1)


if __name__ == "__main__":
    unittest.main()
