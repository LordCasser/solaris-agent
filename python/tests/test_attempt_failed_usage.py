"""Failed attempts keep their observed usage (A15-P).

The usage-statistics contract says an attempt is counted once by its identity
and that a failed, cancelled or truncated attempt keeps what it already
reported (spec: 原 attempt 是唯一统计事实). The writer is the only place an
attempt record is built, so these cases drive the real dispatch — a protocol
double that reports usage and then ends — and read the record the failure
path builds from it.

A failure terminal adds no confirmation and withdraws none: `finalFields` is
whatever a protocol event already confirmed, and `usage` is whatever it
already reported. Neither key appears when the attempt observed nothing, so an
absent `usage` stays "unknown" and never reads as a reported zero.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent.core.model import failed_attempt, run_attempt, succeeded_attempt
from solaris_agent.core.surface import usage
from solaris_agent.util.time import deadline_after

from .fakes import PRINCIPAL, make_server

PROVIDER = {"id": "prov", "baseUrl": "https://example.invalid/v1"}
SECRET = "secret"
REQUEST = {"wireModel": "same-wire",
           "messages": [{"role": "user", "content": "hi"}],
           "maxOutputTokens": 16}
REF = "req-1"
ALL_FIVE = ["input", "output", "cacheRead", "cacheWrite", "reasoning"]
MEASURED = {"input": 100, "output": 20, "cacheRead": 60, "cacheWrite": 30,
            "reasoning": 5}


def usage_event(values, final_fields=None) -> dict:
    """One protocol usage event; no `finalFields` key when nothing is confirmed."""
    event = {"type": "usage", "usage": values}
    if final_fields is not None:
        event["finalFields"] = final_fields
    return event


class TruncatedProtocol:
    """Protocol double that reports usage and then ends without a result event."""

    def __init__(self, *events):
        self.events = list(events)

    def stream(self, _request):
        return self._stream()

    async def _stream(self):
        for event in self.events:
            yield event


class HangingProtocol:
    """Protocol double that reports usage and then waits for a bound to end it."""

    def __init__(self, *events):
        self.events = list(events)
        self.started = asyncio.Event()
        self.ignored = 0

    def stream(self, _request):
        return self._stream()

    async def _stream(self):
        for event in self.events:
            yield event
        self.started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.ignored += 1
            raise


class FailingProtocol:
    """Protocol double that reports usage and then raises its protocol failure."""

    def __init__(self, error, *events):
        self.error = error
        self.events = list(events)

    def stream(self, _request):
        return self._stream()

    async def _stream(self):
        for event in self.events:
            yield event
        raise self.error


def snapshot(record) -> dict:
    """One records snapshot around a written attempt: session, request, attempt."""
    attempt = {"requestRef": REF, **record}
    return {
        "session": {"sessionId": "s1", "channel": "ch"},
        "input:r1": {"requestId": "r1", "status": "failed", "content": "task"},
        "request:" + REF: {"requestRef": REF, "origin": "generation",
                           "purpose": "answer", "model": "a/m",
                           "owner": {"submissionId": "r1"}},
        "attempt:" + REF: attempt,
    }


class FailedRecordCase(unittest.IsolatedAsyncioTestCase):
    """Shared entry: one dispatch that ends on a failure, and its record."""

    async def failed(self, protocol, code=None, deadline_at=None) -> dict:
        """Dispatch one attempt, then build the record from the error it raised."""
        try:
            await run_attempt(protocol, PROVIDER, REQUEST, SECRET, deadline_at)
        except BaseException as error:
            return failed_attempt(code or getattr(error, "code", "deadline"), None,
                                  error)
        raise AssertionError("the attempt was expected to fail")


class ObservedUsageTests(FailedRecordCase):
    """What a failure terminal keeps from the stream it lost."""

    async def test_a_truncated_stream_keeps_its_observed_usage(self) -> None:
        record = await self.failed(TruncatedProtocol(
            usage_event({"input": 100, "cacheRead": 60}),
            usage_event({"input": 100, "output": 20}),
            {"type": "delta", "kind": "text", "text": "half"}))

        self.assertEqual(record["status"], "failed")
        self.assertEqual(record["error"], {"code": "invalid-stream"})
        self.assertEqual(record["usage"],
                         {"input": 100, "cacheRead": 60, "output": 20})
        self.assertNotIn("finalFields", record)

    async def test_a_deadline_keeps_its_observed_usage(self) -> None:
        protocol = HangingProtocol(usage_event(MEASURED))
        record = await self.failed(protocol, "deadline", deadline_after(20))

        self.assertEqual(record["error"], {"code": "deadline"})
        self.assertEqual(record["usage"], MEASURED)
        self.assertNotIn("finalFields", record)

    async def test_a_cancelled_attempt_keeps_its_observed_usage(self) -> None:
        protocol = HangingProtocol(usage_event({"input": 7, "output": 2}))
        dispatch = asyncio.ensure_future(
            run_attempt(protocol, PROVIDER, REQUEST, SECRET))
        await asyncio.wait_for(protocol.started.wait(), 1)
        dispatch.cancel()
        try:
            await dispatch
        except asyncio.CancelledError as error:
            record = failed_attempt("cancelled", None, error)
        self.assertEqual(record["usage"], {"input": 7, "output": 2})
        self.assertNotIn("finalFields", record)

    async def test_a_protocol_failure_keeps_its_observed_usage(self) -> None:
        from solaris_agent.errors import ModelError

        record = await self.failed(FailingProtocol(
            ModelError("transport"), usage_event({"input": 11, "output": 3})))

        self.assertEqual(record["error"], {"code": "transport"})
        self.assertEqual(record["usage"], {"input": 11, "output": 3})

    async def test_an_attempt_that_observed_nothing_writes_no_usage(self) -> None:
        record = await self.failed(TruncatedProtocol(
            {"type": "delta", "kind": "text", "text": "half"}))

        self.assertEqual(record["status"], "failed")
        self.assertNotIn("usage", record)
        self.assertNotIn("finalFields", record)

    async def test_a_failure_adds_no_confirmation_and_withdraws_none(self) -> None:
        record = await self.failed(TruncatedProtocol(
            usage_event({"input": 100, "cacheRead": 60}, ["input", "cacheRead"]),
            usage_event({"output": 20})))

        self.assertEqual(record["usage"],
                         {"input": 100, "cacheRead": 60, "output": 20})
        self.assertEqual(record["finalFields"], ["input", "cacheRead"])

    async def test_one_confirmed_name_counts_once_on_the_failure_path(self) -> None:
        record = await self.failed(TruncatedProtocol(
            usage_event({"input": 100}, ["input"]),
            usage_event({"input": 100}, ["input"])))

        self.assertEqual(record["finalFields"], ["input"])

    async def test_an_unrelated_error_carries_no_observation(self) -> None:
        """A cause this dispatch never produced cannot contribute its metrics."""
        record = failed_attempt("deadline", None, TimeoutError("unrelated"))
        self.assertNotIn("usage", record)
        self.assertNotIn("finalFields", record)


class FailedRecordReadTests(FailedRecordCase):
    """What the usage projection reads from a failed attempt's record."""

    async def test_the_projection_counts_a_failed_attempts_observation(self) -> None:
        record = await self.failed(TruncatedProtocol(
            usage_event({"input": 100, "cacheRead": 60}, ["input", "cacheRead"]),
            usage_event({"output": 20})))
        totals = usage.usage_view(snapshot(record), 1)["totals"]

        self.assertEqual((totals["attempts"], totals["incompleteAttempts"]), (1, 1))
        self.assertEqual(totals["tokens"]["input"],
                         {"observed": 100, "reportedAttempts": 1,
                          "finalAttempts": 1})
        self.assertEqual(totals["tokens"]["output"],
                         {"observed": 20, "reportedAttempts": 1,
                          "finalAttempts": 0})
        self.assertIsNone(totals["tokens"]["total"])
        self.assertEqual(totals["cache"]["hitTokens"], 60)

    async def test_a_failed_attempt_without_usage_stays_unknown(self) -> None:
        record = await self.failed(TruncatedProtocol({"type": "delta"}))
        totals = usage.usage_view(snapshot(record), 1)["totals"]

        self.assertEqual((totals["attempts"], totals["incompleteAttempts"]), (1, 1))
        self.assertIsNone(totals["tokens"]["input"]["observed"])
        self.assertEqual(totals["tokens"]["input"]["reportedAttempts"], 0)

    async def test_a_failed_and_a_succeeded_attempt_sum_independently(self) -> None:
        failed = await self.failed(TruncatedProtocol(usage_event({"input": 40})))
        totals = usage.usage_view(snapshot(failed), 1)["totals"]
        self.assertEqual(totals["tokens"]["input"]["observed"], 40)
        succeeded = succeeded_attempt({"text": "a", "stop": "stop",
                                       "usage": {"input": 60}})
        self.assertEqual(succeeded["usage"], {"input": 60})

    async def test_the_failed_record_survives_a_journal_round_trip(self) -> None:
        record = await self.failed(TruncatedProtocol(
            usage_event({"input": 100}, ["input"]), usage_event({"output": 20})))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "session.jsonl"
            from solaris_agent.storage import Journal

            writer = Journal(path)
            writer.append([{"id": "attempt:" + REF, "value": record}])
            writer.close()
            reopened = Journal(path)
            stored = reopened.records["attempt:" + REF]
            reopened.close()

        self.assertEqual(stored["usage"], {"input": 100, "output": 20})
        self.assertEqual(stored["finalFields"], ["input"])
        self.assertEqual(json.loads(json.dumps(stored))["status"], "failed")


class ReplayedGenerationFailureTests(unittest.IsolatedAsyncioTestCase):
    """The same write through a real session, where the caller persists it."""

    async def asyncSetUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-a15-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self) -> None:
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _start(self, protocol, **assembly):
        self.server = make_server(self.data_dir, protocol, **assembly)
        return self.server.create_session(channel="gen", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _attempts(self, session) -> list:
        """Every attempt write in commit order, read back from the journal lines."""
        path = self.data_dir / "gen" / (session.session_id + ".jsonl")
        lines = path.read_text(encoding="utf-8").splitlines()
        batches = [json.loads(line)["changes"] for line in lines]
        return [change["value"] for batch in batches for change in batch
                if change["id"].startswith("attempt:")]

    async def test_a_truncated_generation_persists_its_observed_usage(self) -> None:
        session = self._start(TruncatedProtocol(
            usage_event({"input": 12, "output": 3}, ["input", "output"]),
            {"type": "delta"}))
        submission = await session.submit(request_id="r1", content="hi")

        self.assertEqual((await submission.wait())["code"], "invalid-stream")
        attempts = self._attempts(session)
        self.assertEqual([record["status"] for record in attempts], ["pending", "failed"])
        self.assertEqual(attempts[-1]["usage"], {"input": 12, "output": 3})
        self.assertEqual(attempts[-1]["finalFields"], ["input", "output"])

    async def test_a_deadline_generation_persists_its_observed_usage(self) -> None:
        # The model never answers, so the deadline always fires; 20ms only made
        # the *machine* decide whether the observed usage had been recorded yet.
        session = self._start(HangingProtocol(usage_event({"input": 9, "output": 1})),
                              limits={"timeoutMs": 500})
        submission = await session.submit(request_id="r1", content="hi")

        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "deadline"})
        attempts = self._attempts(session)
        self.assertEqual(attempts[-1]["error"]["code"], "deadline")
        self.assertEqual(attempts[-1]["usage"], {"input": 9, "output": 1})


class WorkflowSampleFailureTests(unittest.IsolatedAsyncioTestCase):
    """A workflow's direct sample write goes through the same failed record."""

    async def asyncSetUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-a15-flow-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self) -> None:
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    async def test_a_failed_workflow_sample_persists_its_observed_usage(self) -> None:
        from solaris_agent import create_agent_server, define_workflow_channel

        from .fakes import PROVIDER

        async def advance(state, ctx):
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
            protocol=TruncatedProtocol(usage_event({"input": 21, "output": 4}),
                                       {"type": "delta"}))
        session = self.server.create_session(channel="flow", session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        submission = await session.submit(request_id="r1",
                                          content=json.dumps({"question": "q"}))
        self.assertEqual((await submission.wait())["status"], "failed")

        path = self.data_dir / "flow" / (session.session_id + ".jsonl")
        batches = [json.loads(line)["changes"]
                   for line in path.read_text(encoding="utf-8").splitlines()]
        attempts = [change["value"] for batch in batches for change in batch
                    if change["id"].startswith("attempt:")]
        self.assertEqual([record["status"] for record in attempts],
                         ["pending", "failed"])
        self.assertEqual(attempts[-1]["error"]["code"], "invalid-stream")
        self.assertEqual(attempts[-1]["usage"], {"input": 21, "output": 4})


class InteractiveRoundFailureTests(unittest.IsolatedAsyncioTestCase):
    """An interactive turn's round write goes through the same failed record."""

    async def asyncSetUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-a15-chat-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self) -> None:
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    async def test_a_failed_interactive_round_persists_its_observed_usage(self) -> None:
        from .fakes import make_interactive_server

        self.server = make_interactive_server(
            self.data_dir,
            TruncatedProtocol(usage_event({"input": 5, "output": 2}), {"type": "delta"}))
        session = self.server.create_session(channel="chat", session_id=str(uuid4()),
                                            principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual((await submission.wait())["status"], "failed")

        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        batches = [json.loads(line)["changes"]
                   for line in path.read_text(encoding="utf-8").splitlines()]
        attempts = [change["value"] for batch in batches for change in batch
                    if change["id"].startswith("attempt:")]
        self.assertEqual([record["status"] for record in attempts],
                         ["pending", "failed"])
        self.assertEqual(attempts[-1]["usage"], {"input": 5, "output": 2})


class SuccessPathUnchangedTests(unittest.IsolatedAsyncioTestCase):
    """A13's successful path keeps behaving as it did; this change adds a branch."""

    async def test_a_successful_attempt_still_carries_its_confirmation(self) -> None:
        result = await run_attempt(
            TruncatedProtocol(usage_event(MEASURED, ALL_FIVE),
                              {"type": "result", "text": "a", "stop": "stop"}),
            PROVIDER, REQUEST, SECRET)
        record = succeeded_attempt(result)

        self.assertEqual(record["status"], "succeeded")
        self.assertEqual(record["usage"], MEASURED)
        self.assertEqual(record["finalFields"], ALL_FIVE)