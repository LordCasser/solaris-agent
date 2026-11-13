"""Model failure diagnostics reach the attempt record and the input terminal.

A model failure has always kept its stable `code`; what the provider itself
said about the failure used to be dropped at the dispatch boundary. The
attempt record and the terminal that follows it now carry the one bounded
diagnostic the cause is allowed to expose — `{"upstream": {"type": "…"}}` —
through `core.model.attempt.public_diagnostics`, and nothing else: upstream
prose is not reliably redactable and takes no part in the classification, so
a details block carrying it is rejected whole. These cases drive the real
dispatch entry points, so the shape is read back from the committed journal
lines instead of from an intermediate object.

Recovery is the other half: when the process dies between the attempt's own
failure and the input terminal, the terminal is rebuilt from the attempt
record, not from the exception that is gone.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ModelError, create_agent_server,
                           define_workflow_channel)
from solaris_agent.core.execution.generation import fail_or_block
from solaris_agent.core.execution.round import run_frozen_round

from .fakes import PROVIDER, PRINCIPAL, make_interactive_server, make_server

UPSTREAM = {"upstream": {"type": "api_error"}}
# The same block with the offending request body copied into `message`.
LEAKING = {"upstream": {"type": "api_error", "message": "secret"}}
PRIVATE = {"status": 200, "code": "x"}


def model_error(code, details=None):
    """One ModelError carrying the diagnostic this layer has to persist."""
    error = ModelError(code)
    if details is not None:
        error.details = details
    return error


class FailingProtocol:
    """One prepared failure per dispatch, without any protocol event."""

    def __init__(self, *errors):
        self.errors = list(errors)
        self.calls = 0

    def stream(self, _request):
        self.calls += 1
        return self._stream()

    async def _stream(self):
        error = self.errors.pop(0)
        raise error
        yield error  # unreachable: an async stream still needs one yield


class TruncatedProtocol:
    """A stream that ends without ever producing a result event."""

    def __init__(self, *events):
        self.events = list(events)

    def stream(self, _request):
        return self._stream()

    async def _stream(self):
        for event in self.events:
            yield event


class HangingProtocol:
    """A stream that reports nothing and waits for its deadline."""

    def __init__(self):
        self.started = asyncio.Event()

    def stream(self, _request):
        return self._stream()

    async def _stream(self):
        self.started.set()
        await asyncio.Event().wait()
        yield {"type": "result", "text": "late", "stop": "stop"}


class LingeringProtocol:
    """A stream that swallows cancellation and then fails the attempt."""

    def __init__(self, error):
        self.error = error
        self.calls = 0
        self.started = asyncio.Event()

    def stream(self, _request):
        self.calls += 1
        return self._stream()

    async def _stream(self):
        self.started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            pass
        raise self.error
        yield self.error  # unreachable: an async stream still needs one yield


class FailureRecords(unittest.IsolatedAsyncioTestCase):
    """Shared readers: the committed records of one channel directory."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-diagnostics-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def records(self, session, channel="gen") -> dict:
        """The latest committed value of every record id, read from disk."""
        path = self.data_dir / channel / (session.session_id + ".jsonl")
        latest = {}
        for line in path.read_text(encoding="utf-8").splitlines():
            for change in json.loads(line)["changes"]:
                latest[change["id"]] = change["value"]
        return latest

    @staticmethod
    def failed_attempt(records) -> dict:
        """The one attempt record whose status is `failed`."""
        [attempt] = [value for key, value in records.items()
                     if key.startswith("attempt:")
                     and value.get("status") == "failed"]
        return attempt

    def assert_code_only(self, session, code) -> None:
        """Both records keep the code and no `details` key at all."""
        records = self.records(session)
        attempt = self.failed_attempt(records)
        self.assertEqual(attempt["error"], {"code": code})
        terminal = records["input:r1"]
        self.assertEqual((terminal["status"], terminal["code"]),
                         ("failed", code))
        self.assertNotIn("details", terminal)


class PublicDiagnosticsTests(unittest.TestCase):
    """The single gate that decides what a persisted diagnostic may be."""

    def test_only_the_token_block_survives(self):
        from solaris_agent.core.model import public_diagnostics

        self.assertEqual(public_diagnostics(UPSTREAM), UPSTREAM)
        self.assertEqual(public_diagnostics(PRIVATE), None)
        self.assertEqual(public_diagnostics(None), None)
        self.assertEqual(public_diagnostics({}), None)
        self.assertEqual(public_diagnostics("upstream"), None)
        self.assertEqual(public_diagnostics({"upstream": {}}), None)
        self.assertEqual(public_diagnostics({"upstream": "x"}), None)
        self.assertEqual(public_diagnostics({"upstream": {"type": ""}}), None)
        hint = {"capability": "chat-completions",
                "install": 'pip install "solaris-agent[aiohttp]"'}
        self.assertEqual(public_diagnostics(hint), hint)
        self.assertEqual(public_diagnostics(public_diagnostics(hint)), hint)
        self.assertIsNone(public_diagnostics(
            {**hint, "body": "secret"}))
        self.assertIsNone(public_diagnostics(
            {"capability": "chat-completions", "install": "pip install aiohttp"}))

    def test_an_unknown_field_keeps_the_whole_shape_out(self):
        from solaris_agent.core.model import public_diagnostics

        self.assertIsNone(public_diagnostics(
            {"status": 200, "upstream": {"type": "x"}}))
        self.assertIsNone(public_diagnostics(
            {"upstream": {"type": "x", "body": "private"}}))
        self.assertIsNone(public_diagnostics(
            {"upstream": {"type": "x", "truncated": "yes"}}))
        self.assertIsNone(public_diagnostics(
            {"upstream": {"type": "x", "truncated": True}}))
        self.assertIsNone(public_diagnostics(
            {"upstream": {"type": "x", "message": "x"}}))

    def test_the_token_is_required_and_shaped(self):
        from solaris_agent.core.model import public_diagnostics

        for token in ("api_error", "server_error", "a.b:c-d", "x" * 64, "A_9"):
            with self.subTest(token=token[:12]):
                details = {"upstream": {"type": token}}
                self.assertEqual(public_diagnostics(details), details)
        # Prose, an empty field or a non-string is not a token.
        for token in ("", "a b", "a\nb", "x" * 65, "bad/token", None, 5, True):
            with self.subTest(token=repr(token)[:12]):
                self.assertIsNone(public_diagnostics({"upstream": {"type": token}}))
        # The prose fields the old shape carried are rejected, not dropped.
        self.assertIsNone(public_diagnostics(LEAKING))
        self.assertIsNone(public_diagnostics({"upstream": {"message": "m",
                                                          "truncated": True}}))

    def test_persisted_details_replay_unchanged(self):
        from solaris_agent.core.model import public_diagnostics

        self.assertEqual(public_diagnostics(public_diagnostics(UPSTREAM)),
                         UPSTREAM)


class GenerationDiagnosticsTests(FailureRecords):
    """A generation input's failed attempt and terminal share one diagnostic."""

    def start(self, protocol, **assembly):
        self.server = make_server(self.data_dir, protocol, **assembly)
        return self.server.create_session(channel="gen", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    async def test_a_model_failure_persists_its_upstream_diagnostic(self):
        session = self.start(FailingProtocol(model_error("model-error", UPSTREAM)))
        submission = await session.submit(request_id="r1", content="hi")

        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "model-error",
                          "details": UPSTREAM, "retryable": False})
        records = self.records(session)
        attempt = self.failed_attempt(records)
        self.assertEqual(attempt["error"],
                         {"code": "model-error", "details": UPSTREAM})
        terminal = records["input:r1"]
        self.assertEqual(terminal["status"], "failed")
        self.assertEqual(terminal["code"], "model-error")
        self.assertEqual(terminal["details"], attempt["error"]["details"])

    async def test_a_deadline_records_no_diagnostic(self):
        session = self.start(HangingProtocol(), limits={"timeoutMs": 20})
        submission = await session.submit(request_id="r1", content="hi")

        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "deadline"})
        self.assert_code_only(session, "deadline")

    async def test_a_truncated_stream_records_no_diagnostic(self):
        session = self.start(TruncatedProtocol())
        submission = await session.submit(request_id="r1", content="hi")

        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "invalid-stream", "retryable": False})
        self.assert_code_only(session, "invalid-stream")

    async def test_an_oversized_output_records_no_diagnostic(self):
        session = self.start(FailingProtocol(model_error("model-output-too-large")))
        submission = await session.submit(request_id="r1", content="hi")

        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "model-output-too-large", "retryable": False})
        self.assert_code_only(session, "model-output-too-large")

    async def test_private_transport_details_are_not_persisted(self):
        session = self.start(FailingProtocol(
            model_error("invalid-stream", PRIVATE)))
        submission = await session.submit(request_id="r1", content="hi")

        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "invalid-stream", "retryable": False})
        self.assert_code_only(session, "invalid-stream")

    async def test_an_upstream_message_never_reaches_the_record(self):
        """A cause carrying prose keeps only its code, at both surfaces."""
        session = self.start(FailingProtocol(model_error("model-error", LEAKING)))
        submission = await session.submit(request_id="r1", content="hi")

        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "model-error",
                          "retryable": False})
        self.assert_code_only(session, "model-error")
        self.assertNotIn("secret", str(self.records(session)))


class WorkflowDiagnosticsTests(FailureRecords):
    """A workflow sample maps to the input terminal through a service error."""

    async def test_a_failed_workflow_sample_keeps_its_diagnostic(self):
        async def advance(_state, ctx):
            await ctx.request("probe", "ask", "material")

        channel = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {"ask": {"model": "prov/text",
                                                "instructions": "Ask."}}},
            initial=lambda content: json.loads(content), advance=advance)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=FailingProtocol(model_error("model-error", UPSTREAM)))
        session = self.server.create_session(channel="flow",
                                             session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        submission = await session.submit(request_id="r1",
                                          content=json.dumps({"q": "q"}))

        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "model-error",
                          "details": UPSTREAM, "retryable": False})
        records = self.records(session, channel="flow")
        attempt = self.failed_attempt(records)
        self.assertEqual(attempt["error"],
                         {"code": "model-error", "details": UPSTREAM})
        terminal = records["input:r1"]
        self.assertEqual(terminal["details"], UPSTREAM)


class RecoveryReplayTests(FailureRecords):
    """A crash after the attempt's failure replays its diagnostic, not a resend."""

    async def test_recovery_replays_the_persisted_attempt_diagnostic(self):
        protocol = FailingProtocol(model_error("model-error", UPSTREAM))
        self.server = make_interactive_server(self.data_dir, protocol)
        session = self.server.create_session(channel="chat",
                                             session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        settle = session._fail_input

        def crash(*_args, **_kwargs):
            """Die between the failed attempt and the input terminal."""
            asyncio.current_task().cancel()
            raise asyncio.CancelledError

        session._fail_input = crash
        submission = await session.submit(request_id="r1", content="hello")
        await submission._join()
        session._fail_input = settle

        # The crash left the attempt's own failure committed and the turn
        # running: exactly the position recovery continues from.
        self.assertEqual(protocol.calls, 1)
        records = session._journal.records
        attempt = self.failed_attempt(records)
        self.assertEqual(attempt["error"],
                         {"code": "model-error", "details": UPSTREAM})
        record = session._inputs["r1"]
        self.assertEqual(records["turn:" + record["turnId"]]["status"],
                         "running")
        request_ref, request = next(
            (key[len("request:"):], value) for key, value in records.items()
            if key.startswith("request:"))

        async def handle(_result):
            raise AssertionError("recovery dispatched the failed request again")

        def fail(code, details=None):
            fail_or_block(session, submission, record, code, details)

        resumed = await run_frozen_round(session, record, request_ref, request,
                                         handle, fail)

        self.assertFalse(resumed)
        self.assertEqual(protocol.calls, 1)
        turn = session._journal.records["turn:" + record["turnId"]]
        self.assertEqual((turn["status"], turn["code"]),
                         ("failed", "model-error"))
        self.assertEqual(turn["details"], attempt["error"]["details"])


class StopPriorityTests(FailureRecords):
    """A saved stop decision owns the terminal and adds no diagnostic."""

    def start(self, protocol):
        self.server = make_server(self.data_dir, protocol)
        return self.server.create_session(channel="gen", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    async def test_a_cancelled_terminal_never_gains_an_upstream_block(self):
        protocol = LingeringProtocol(model_error("model-error", UPSTREAM))
        session = self.start(protocol)
        submission = await session.submit(request_id="r1", content="hi")
        await asyncio.wait_for(protocol.started.wait(), 1)

        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        records = self.records(session)
        terminal = records["input:r1"]
        self.assertEqual(terminal["status"], "cancelled")
        self.assertNotIn("code", terminal)
        self.assertNotIn("details", terminal)
        # 派发前登记的 attempt 按原身份结算,迟到的失败不采用。
        self.assertEqual(self.failed_attempt(records)["error"],
                         {"code": "stop-unknown"})
        self.assertEqual(protocol.calls, 1)

    async def test_a_stop_decision_drops_a_recorded_diagnostic(self):
        session = self.start(FailingProtocol(model_error("model-error", UPSTREAM)))
        session._stop = {"status": "cancelled", "requestId": "r1",
                         "requestedAt": "2026-01-01T00:00:00Z"}
        record = {"requestId": "r1", "content": "hi", "status": "blocked",
                  "code": "authorization-unavailable", "details": UPSTREAM}
        turn = {"turnId": "t1", "requestId": "r1", "status": "blocked",
                "startedAt": "2026-01-01T00:00:00Z",
                "code": "authorization-unavailable", "details": UPSTREAM}

        stopped = session._stopped_terminal(record)
        self.assertEqual(stopped["status"], "cancelled")
        self.assertNotIn("code", stopped)
        self.assertNotIn("details", stopped)
        stopped_turn = session._stopped_turn(turn)
        self.assertEqual(stopped_turn["status"], "cancelled")
        self.assertNotIn("code", stopped_turn)
        self.assertNotIn("details", stopped_turn)

    async def test_a_reopened_checkpoint_keeps_no_stale_diagnostic(self):
        session = self.start(FailingProtocol(model_error("model-error", UPSTREAM)))
        turn = {"turnId": "t1", "requestId": "r1", "status": "blocked",
                "startedAt": "2026-01-01T00:00:00Z",
                "code": "authorization-unavailable", "details": UPSTREAM}
        session._turns["t1"] = turn
        session._inputs["r1"] = {"requestId": "r1", "content": "hi",
                                 "status": "blocked", "turnId": "t1",
                                 "code": "authorization-unavailable",
                                 "details": UPSTREAM}

        from solaris_agent.session import interactive

        interactive.reopen_turn(session, session._inputs["r1"])

        opened = session._turns["t1"]
        self.assertEqual(opened["status"], "running")
        self.assertNotIn("code", opened)
        self.assertNotIn("details", opened)


if __name__ == "__main__":
    unittest.main()
