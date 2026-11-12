"""P0 persistence-invariant regressions: lock lifetime, faulted journal,
tail repair, and session registry ownership."""

import gc
import json
import tempfile
import unittest
import weakref
from pathlib import Path
from uuid import uuid4

from solaris_agent import ServiceError, create_agent_server, define_generation_channel

from .fakes import PROVIDER, PRINCIPAL, FakeProtocol, make_server

BOB = {"namespace": "test", "id": "bob"}


class _FailingWrite:
    """Handle stand-in that fails its first write(s); models a storage fault.

    Later writes delegate to the real handle, so a journal without the
    faulted invariant would silently retry and keep appending.
    """

    def __init__(self, inner, failures=1):
        self._inner = inner
        self._failures = failures

    def write(self, text):
        if self._failures > 0:
            self._failures -= 1
            raise OSError("no space left on device")
        return self._inner.write(text)

    def flush(self):
        self._inner.flush()

    def fileno(self):
        return self._inner.fileno()

    def close(self):
        self._inner.close()


def make_two_channel_server(data_dir, protocol):
    """Assemble one server exposing two generation channels."""
    first = define_generation_channel(
        name="gen", version="1", model="prov/text", instructions="Answer briefly.",
        read_output=lambda text, _content: {"text": text.upper()})
    second = define_generation_channel(
        name="gen2", version="1", model="prov/text", instructions="Answer again.",
        read_output=lambda text, _content: {"text": text.upper()})
    return create_agent_server(
        data_dir=data_dir, channels=[first, second], providers=[PROVIDER],
        authorize=lambda _access: True,
        resolve_credential=lambda _principal, _ref: "secret",
        protocol=protocol)


class P0RegressionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-p0-")
        self.data_dir = Path(self._temp.name)
        self._servers = []

    async def asyncTearDown(self):
        for server in self._servers:
            await server.close()
        self._temp.cleanup()

    def _track(self, server):
        self._servers.append(server)
        return server

    def _line(self, record) -> bytes:
        return (json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8")

    def _session_line(self, session_id, channel="gen", owner=PRINCIPAL) -> bytes:
        value = {"sessionId": session_id, "channel": channel, "kind": "generation",
                 "owner": owner, "createdAt": "2026-01-01T00:00:00Z"}
        return self._line({"version": 1, "seq": 1,
                           "changes": [{"id": "session", "value": value}]})

    def _input_line(self, seq, request_id, value) -> bytes:
        return self._line({"version": 1, "seq": seq,
                           "changes": [{"id": "input:" + request_id, "value": value}]})

    async def test_a_volume_lock_survives_garbage_collection(self):
        first = make_server(self.data_dir, FakeProtocol())
        reference = weakref.ref(first)
        del first
        gc.collect()
        with self.assertRaises(ServiceError) as raised:
            make_server(self.data_dir, FakeProtocol())
        self.assertEqual(raised.exception.code, "volume-already-open")
        self.assertEqual(raised.exception.status, 409)
        owner = reference()
        self.assertIsNotNone(owner)
        await owner.close()
        second = self._track(make_server(self.data_dir, FakeProtocol()))
        await second.close()

    async def test_b_closed_server_rejects_create_session(self):
        server = self._track(make_server(self.data_dir, FakeProtocol()))
        await server.close()
        with self.assertRaises(ServiceError) as raised:
            server.create_session(channel="gen", session_id=str(uuid4()),
                                  principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "server-closed")
        self.assertEqual(raised.exception.status, 503)

    async def test_c_journal_write_failure_poisons_the_journal(self):
        server = self._track(make_server(self.data_dir, FakeProtocol()))
        session = server.create_session(channel="gen", session_id=str(uuid4()),
                                        principal=PRINCIPAL)
        journal = session._journal
        size_before = journal.path.stat().st_size
        journal._handle = _FailingWrite(journal._handle)
        with self.assertRaises(ServiceError) as raised:
            await session.submit(request_id="r1", content="hello")
        self.assertEqual(raised.exception.code, "storage-failed")
        self.assertEqual(raised.exception.status, 503)
        self.assertEqual(journal.seq, 1)
        with self.assertRaises(ServiceError) as again:
            journal.append([{"id": "attempt:r1", "value": {"note": "later"}}])
        self.assertEqual(again.exception.code, "storage-failed")
        self.assertEqual(journal.path.stat().st_size, size_before)

    async def test_d_completed_tail_without_newline_is_repaired_and_kept(self):
        session_id = str(uuid4())
        completed = {"requestId": "r1", "content": "hello", "status": "completed",
                     "output": {"text": "ANSWER"}, "completedAt": "2026-01-01T00:00:02Z"}
        complete = (self._session_line(session_id)
                    + self._input_line(2, "r1", completed))
        path = self.data_dir / "gen" / (session_id + ".jsonl")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(complete[:-1])
        protocol = FakeProtocol(text="other")
        server = self._track(make_server(self.data_dir, protocol))
        session = server.create_session(channel="gen", session_id=session_id,
                                        principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        self.assertEqual(protocol.calls, 0)
        repaired = path.read_bytes()
        self.assertEqual(repaired, complete)
        self.assertTrue(repaired.endswith(b"\n"))

    async def test_e_registry_is_channel_scoped(self):
        server = self._track(make_two_channel_server(self.data_dir, FakeProtocol()))
        session_id = str(uuid4())
        gen_session = server.create_session(channel="gen", session_id=session_id,
                                            principal=PRINCIPAL)
        other = server.create_session(channel="gen2", session_id=session_id,
                                      principal=PRINCIPAL)
        self.assertIsNot(other, gen_session)
        self.assertEqual(other.channel.name, "gen2")
        self.assertTrue((self.data_dir / "gen2" / (session_id + ".jsonl")).exists())

    async def test_e_misplaced_channel_record_is_corrupt(self):
        session_id = str(uuid4())
        path = self.data_dir / "gen2" / (session_id + ".jsonl")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(self._session_line(session_id, channel="gen"))
        server = self._track(make_two_channel_server(self.data_dir, FakeProtocol()))
        with self.assertRaises(ServiceError) as raised:
            server.create_session(channel="gen2", session_id=session_id,
                                  principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "corrupt-session")
        self.assertEqual(raised.exception.status, 503)

    async def test_e_other_principal_cannot_reopen_a_session(self):
        session_id = str(uuid4())
        server = self._track(make_server(self.data_dir, FakeProtocol()))
        server.create_session(channel="gen", session_id=session_id, principal=PRINCIPAL)
        with self.assertRaises(ServiceError) as raised:
            server.create_session(channel="gen", session_id=session_id, principal=BOB)
        self.assertEqual(raised.exception.code, "forbidden")
        self.assertEqual(raised.exception.status, 403)
        await server.close()
        reopened = self._track(make_server(self.data_dir, FakeProtocol()))
        with self.assertRaises(ServiceError) as cold:
            reopened.create_session(channel="gen", session_id=session_id, principal=BOB)
        self.assertEqual(cold.exception.code, "forbidden")
        self.assertEqual(cold.exception.status, 403)
        same = reopened.create_session(channel="gen", session_id=session_id,
                                       principal=PRINCIPAL)
        self.assertEqual(same.view()["status"], "open")


if __name__ == "__main__":
    unittest.main()
