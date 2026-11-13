"""P1 fix regressions: recovery stop priority, replay shape, attempt order,
crash terminals, close cleanup, bounded stop waits, limits and budget."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import ServiceError, define_generation_channel
from solaris_agent.session import session as session_module
from solaris_agent.session.submission import Submission

from .fakes import (FakeProtocol, PendingProtocol, PRINCIPAL, make_interactive_server,
                    make_server)


class _HostPanic(BaseException):
    """Raised outside `Exception`; stands in for a crash no handler catches."""


class _WatchingProtocol:
    """Protocol double that reads the journal at dispatch time."""

    def __init__(self, path):
        self._path = path
        self.seen = []

    def stream(self, request):
        self.seen = [change for line in self._path.read_text(encoding="utf-8").splitlines()
                     for change in json.loads(line)["changes"]]
        return self._stream()

    async def _stream(self):
        yield {"type": "result", "text": "answer", "stop": "stop"}


class _HangingProtocol:
    """Protocol double that ignores cooperative cancellation until released."""

    def __init__(self):
        self.calls = 0
        self.ignored = 0
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    def stream(self, request):
        self.calls += 1
        return self._stream()

    async def _stream(self):
        self.started.set()
        while not self.release.is_set():
            try:
                await asyncio.sleep(0.01)
            except asyncio.CancelledError:
                self.ignored += 1
        yield {"type": "result", "text": "late", "stop": "stop"}


class P1FixTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-p1-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _journal_path(self, session_id, channel="gen") -> Path:
        return self.data_dir / channel / (session_id + ".jsonl")

    def _write(self, session_id, *batches) -> Path:
        path = self._journal_path(session_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        lines = [json.dumps({"version": 1, "seq": seq, "changes": changes},
                            ensure_ascii=False) + "\n"
                 for seq, changes in enumerate(batches, 1)]
        path.write_text("".join(lines), encoding="utf-8")
        return path

    def _changes(self, session) -> list:
        lines = self._journal_path(session.session_id).read_text(encoding="utf-8").splitlines()
        return [change for line in lines for change in json.loads(line)["changes"]]

    @staticmethod
    def _values(changes, identifier):
        return [change["value"] for change in changes if change["id"] == identifier]

    def _session_values(self, session_id) -> list:
        return [{"id": "session", "value": {"sessionId": session_id, "channel": "gen",
                                            "kind": "generation",
                                            "createdAt": "2026-01-01T00:00:00Z"}}]

    def _create(self, protocol, **assembly):
        self.server = make_server(self.data_dir, protocol, **assembly)
        return self.server.create_session(channel="gen", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    async def test_saved_stop_finishes_the_interrupted_input_as_cancelled(self):
        """P1-1: recover() must finalize by the saved stop, not report a false success."""
        session_id = str(uuid4())
        accepted = {"requestId": "r1", "content": "hello", "status": "accepted",
                    "acceptedAt": "2026-01-01T00:00:01Z"}
        self._write(session_id, self._session_values(session_id),
                    [{"id": "stop", "value": {"status": "cancelled",
                                              "requestedAt": "2026-01-01T00:00:02Z"}}],
                    [{"id": "input:r1", "value": accepted}])
        self.server = make_server(self.data_dir, FakeProtocol())
        session = self.server.create_session(channel="gen", session_id=session_id,
                                             principal=PRINCIPAL)
        self.assertEqual(session.view()["status"], "accepted")
        submission = await session.submit(request_id="r1", content="hello")
        self.assertTrue(session.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                         {"status": "cancelled"})
        self.assertEqual(session.view()["status"], "cancelled")
        terminal = self._values(self._changes(session), "input:r1")[-1]
        self.assertEqual((terminal["status"], terminal["cancelledAt"]),
                         ("cancelled", "2026-01-01T00:00:02Z"))

    async def test_saved_stop_does_not_cancel_inputs_admitted_after_it(self):
        """P1-1: a stop decision names its own input, not later admissions."""
        protocol = PendingProtocol()
        self.server = make_interactive_server(self.data_dir, protocol)
        session_id = str(uuid4())
        session = self.server.create_session(channel="chat", session_id=session_id,
                                             principal=PRINCIPAL)
        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await first.wait(), {"status": "cancelled"})
        await session.submit(request_id="r2", content="question-2")
        await self.server.close()
        self.server = None
        self.server = make_interactive_server(self.data_dir, FakeProtocol(text="fresh"))
        restored = self.server.create_session(channel="chat", session_id=session_id,
                                              principal=PRINCIPAL)
        self.assertTrue(restored.recover())
        again = await restored.submit(request_id="r2", content="question-2")
        self.assertEqual(await asyncio.wait_for(again.wait(), 1),
                         {"status": "failed", "code": "result-unknown"})

    async def test_incomplete_replayed_input_is_a_corrupt_session(self):
        """P1-2: a missing required field is corrupt-session, never a bare KeyError."""
        cases = {
            "no-request-id": {"content": "hello", "status": "failed", "code": "x"},
            "no-status": {"requestId": "r1", "content": "hello"},
            "no-output": {"requestId": "r1", "content": "hello", "status": "completed"},
            "no-code": {"requestId": "r1", "content": "hello", "status": "failed"},
        }
        for name, record in cases.items():
            with self.subTest(name):
                session_id = str(uuid4())
                self._write(session_id, self._session_values(session_id),
                            [{"id": "input:r1", "value": record}])
                self.server = make_server(self.data_dir, FakeProtocol())
                with self.assertRaises(ServiceError) as raised:
                    self.server.create_session(channel="gen", session_id=session_id,
                                               principal=PRINCIPAL)
                self.assertEqual((raised.exception.code, raised.exception.status),
                                 ("corrupt-session", 503))
                await self.server.close()
                self.server = None

    async def test_attempt_is_registered_before_dispatch(self):
        """P1-3: the model call is persisted before it is sent, then completed."""
        session_id = str(uuid4())
        protocol = _WatchingProtocol(self._journal_path(session_id))
        self.server = make_server(self.data_dir, protocol)
        session = self.server.create_session(channel="gen", session_id=session_id,
                                             principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        dispatched = [change for change in protocol.seen
                      if change["id"].startswith("attempt:")]
        self.assertEqual(len(dispatched), 1)
        self.assertEqual(dispatched[0]["value"]["status"], "pending")
        completed = self._values(self._changes(session), dispatched[0]["id"])
        self.assertEqual([value["status"] for value in completed],
                         ["pending", "succeeded"])
        self.assertEqual(completed[-1]["startedAt"], dispatched[0]["value"]["startedAt"])

    async def test_unexpected_crash_persists_the_internal_error_terminal(self):
        """P1-4: even an exception outside `Exception` leaves a persisted terminal."""
        protocol = FakeProtocol(error=_HostPanic())
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                         {"status": "failed", "code": "internal-error"})
        terminal = self._values(self._changes(session), "input:r1")[-1]
        self.assertEqual((terminal["status"], terminal["code"]),
                         ("failed", "internal-error"))
        self.assertEqual(session.view()["status"], "failed")

    async def test_close_closes_the_journal_when_settling_fails(self):
        """P1-5: a non-service cleanup failure still closes the journal."""
        session = self._create(FakeProtocol())
        submission = await session.submit(request_id="r1", content="hello")
        await submission.wait()

        async def broken_join(*_args, **_kwargs):
            raise RuntimeError("broken join")

        with mock.patch.object(Submission, "_join", broken_join):
            with self.assertRaises(RuntimeError):
                await session.close()
        with self.assertRaises(ServiceError) as raised:
            session._journal.append([{"id": "attempt:x", "value": {}}])
        self.assertEqual(raised.exception.code, "session-closed")

    async def test_server_close_finishes_cleanup_after_a_session_failure(self):
        """P1-5: one session's unexpected failure still closes the rest and the volume."""
        self.server = make_server(self.data_dir, FakeProtocol())
        first = self.server.create_session(channel="gen", session_id=str(uuid4()),
                                           principal=PRINCIPAL)
        second = self.server.create_session(channel="gen", session_id=str(uuid4()),
                                            principal=PRINCIPAL)
        await (await first.submit(request_id="r1", content="hello")).wait()
        await (await second.submit(request_id="r1", content="hello")).wait()

        async def broken_close():
            raise RuntimeError("broken close")

        with mock.patch.object(first, "close", broken_close):
            with self.assertRaises(RuntimeError):
                await self.server.close()
        self.server = None
        # 失败的那个 session 自己没关成;其余 session 照常关闭,卷占用已释放。
        with self.assertRaises(ServiceError) as raised:
            second._journal.append([{"id": "attempt:x", "value": {}}])
        self.assertEqual(raised.exception.code, "session-closed")
        first._journal.close()
        reopened = make_server(self.data_dir, FakeProtocol())
        await reopened.close()

    async def test_cancel_stops_waiting_when_the_provider_ignores_cancellation(self):
        """P1-6: the saved stop wins and the abandoned attempt is recorded."""
        protocol = _HangingProtocol()
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="hello")
        await asyncio.wait_for(protocol.started.wait(), 1)
        with mock.patch.object(session_module, "STOP_WAIT_SECONDS", 0.05):
            view = await asyncio.wait_for(session.cancel(), 2)
        self.assertEqual(view, {"status": "cancelled"})
        self.assertGreaterEqual(protocol.ignored, 1)
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        protocol.release.set()
        self.assertTrue(await submission._join(1))
        changes = self._changes(session)
        self.assertEqual(self._values(changes, "input:r1")[-1]["status"], "cancelled")
        attempts = [change for change in changes if change["id"].startswith("attempt:")]
        self.assertEqual([change["value"]["status"] for change in attempts],
                         ["pending", "failed"])
        self.assertEqual(attempts[-1]["value"]["error"]["code"], "stop-unknown")

    async def test_close_stops_waiting_and_keeps_the_recoverable_checkpoint(self):
        """P1-6: close releases the waiter and leaves the input recoverable."""
        protocol = _HangingProtocol()
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="hello")
        await asyncio.wait_for(protocol.started.wait(), 1)
        with mock.patch.object(session_module, "STOP_WAIT_SECONDS", 0.05):
            await asyncio.wait_for(self.server.close(), 2)
        self.server = None
        changes = self._changes(session)
        self.assertEqual(self._values(changes, "input:r1")[-1]["status"], "accepted")
        attempts = [change for change in changes if change["id"].startswith("attempt:")]
        self.assertEqual([change["value"]["status"] for change in attempts],
                         ["pending", "failed"])
        self.assertEqual(attempts[-1]["value"]["error"]["code"], "stop-unknown")
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "stop-unknown"})
        protocol.release.set()
        self.assertTrue(await submission._join(1))

    def test_generation_limit_validation_reports_invalid_limits(self):
        """P1-7: a bad execution limit is invalid-limits, not invalid-sampling."""
        with self.assertRaises(ServiceError) as raised:
            define_generation_channel(name="gen", version="1", model="prov/text",
                                      instructions="x", limits={"timeoutMs": 0})
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("invalid-limits", 400))
        with self.assertRaises(ServiceError) as raised:
            define_generation_channel(name="gen", version="1", model="prov/text",
                                      instructions="x", limits={"maxQueuedInputs": 1})
        self.assertEqual(raised.exception.code, "invalid-limits")

    async def test_context_budget_fails_before_dispatch(self):
        """P1-8: a request over the declared window fails without a model call."""
        protocol = FakeProtocol(text="answer")
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="x" * 40000)
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "context-budget", "retryable": False})
        self.assertEqual(protocol.calls, 0)
        changes = self._changes(session)
        self.assertEqual(self._values(changes, "input:r1")[-1]["code"], "context-budget")
        self.assertFalse([change for change in changes
                          if change["id"].startswith("attempt:")])

    async def test_output_limit_is_the_smaller_of_sampling_and_model(self):
        """P1-8: the frozen request never exceeds the model's declared output cap."""
        for sampling, expected in (({"maxOutputTokens": 4096}, 512),
                                   ({"maxOutputTokens": 64}, 64)):
            with self.subTest(sampling):
                session = self._create(FakeProtocol(text="answer"), sampling=sampling)
                await (await session.submit(request_id="r1", content="hello")).wait()
                requests = [change for change in self._changes(session)
                            if change["id"].startswith("request:")]
                self.assertEqual(requests[0]["value"]["maxOutputTokens"], expected)
                await self.server.close()
                self.server = None


if __name__ == "__main__":
    unittest.main()
