"""Stop-unknown settlement follows frozen request ownership."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_workflow_channel)
from solaris_agent.session import session as session_module

from .fakes import FakeProtocol, PRINCIPAL, PROVIDER, make_server
from .test_p0_regressions import _FailingWrite
from .test_workflow import END_SCHEMA, tool_result


class ParallelAttemptStopTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-attempt-stop-")
        self.server = make_server(Path(self.temp.name), FakeProtocol())
        self.session = self.server.create_session(
            channel="gen", session_id=str(uuid4()), principal=PRINCIPAL)

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self.temp.cleanup()

    def add_attempt(self, reference, submission_id, attempt):
        request = {"origin": "generation", "purpose": "answer",
                   "owner": {"submissionId": submission_id}}
        self.session._append([
            {"id": "request:" + reference, "value": request},
            {"id": f"attempt:{reference}:{attempt['number']}",
             "value": attempt},
        ])

    def journal_rows(self):
        return [json.loads(line) for line in
                self.session._journal.path.read_text(encoding="utf-8").splitlines()]

    async def test_cancelled_input_settles_all_its_pending_attempts_atomically(self):
        first = {"number": 1, "status": "pending", "startedAt": "t1",
                 "usage": {"input": 21}, "finalFields": ["input"]}
        second = {"number": 1, "status": "pending", "startedAt": "t2"}
        sibling = {"number": 1, "status": "pending", "startedAt": "t3"}
        self.add_attempt("old-investigation", "stopped", first)
        self.add_attempt("new-investigation", "stopped", second)
        self.add_attempt("other-input", "untouched", sibling)
        self.session._append([
            {"id": "request:latest", "value": {"origin": "generation",
             "purpose": "answer", "owner": {"submissionId": "stopped"}}},
            {"id": "attempt:latest:1", "value": {
                "number": 1, "status": "succeeded", "startedAt": "t4",
                "text": "done", "stop": "stop"}},
        ])

        before = len(self.journal_rows())
        self.session._record_stop_unknown("stopped")

        rows = self.journal_rows()
        self.assertEqual(len(rows), before + 1)
        latest = {change["id"]: change["value"] for change in rows[-1]["changes"]}
        self.assertEqual(set(latest), {"attempt:old-investigation:1",
                                      "attempt:new-investigation:1"})
        self.assertEqual(latest["attempt:old-investigation:1"], {
            **first, "status": "failed", "error": {"code": "stop-unknown"},
            "finishedAt": latest["attempt:old-investigation:1"]["finishedAt"]})
        self.assertEqual(latest["attempt:new-investigation:1"]["error"],
                         {"code": "stop-unknown"})
        self.assertEqual(self.session._journal.records["attempt:other-input:1"],
                         sibling)
        self.assertEqual(self.session._journal.records["attempt:latest:1"]["status"],
                         "succeeded")

    async def test_legacy_attempt_key_keeps_authoritative_identity(self):
        request = {"origin": "generation", "purpose": "answer",
                    "owner": {"submissionId": "input-a"}}
        legacy = {"number": 1, "status": "pending", "startedAt": "legacy"}
        self.session._append([
            {"id": "request:legacy-ref", "value": request},
            {"id": "attempt:legacy-ref", "value": legacy},
            {"id": "request:mixed-ref", "value": request},
            {"id": "attempt:mixed-ref", "value": {
                "number": 1, "status": "pending", "startedAt": "old"}},
            {"id": "attempt:mixed-ref:1", "value": {
                "number": 1, "status": "succeeded", "startedAt": "new",
                "text": "done"}},
        ])

        before = len(self.journal_rows())
        self.session._record_stop_unknown("input-a")

        rows = self.journal_rows()
        self.assertEqual(len(rows), before + 1)
        changes = {change["id"]: change["value"]
                   for change in rows[-1]["changes"]}
        self.assertEqual(set(changes), {"attempt:legacy-ref"})
        self.assertEqual(changes["attempt:legacy-ref"]["startedAt"], "legacy")
        self.assertEqual(changes["attempt:legacy-ref"]["status"], "failed")
        self.assertEqual(self.session._journal.records["attempt:mixed-ref"]["status"],
                         "pending")
        self.assertEqual(self.session._journal.records["attempt:mixed-ref:1"]["status"],
                         "succeeded")

    async def test_close_settles_all_session_pending_attempts(self):
        pending_a = {"number": 1, "status": "pending", "startedAt": "t1"}
        pending_b = {"number": 1, "status": "pending", "startedAt": "t2"}
        self.add_attempt("request-a", "input-a", pending_a)
        self.add_attempt("request-b", "input-b", pending_b)

        before = len(self.journal_rows())
        await self.session.close()

        rows = self.journal_rows()
        self.assertEqual(len(rows), before + 1)
        settled = {change["id"]: change["value"] for change in rows[-1]["changes"]}
        self.assertEqual(set(settled), {"attempt:request-a:1", "attempt:request-b:1"})
        self.assertEqual({value["error"]["code"] for value in settled.values()},
                         {"stop-unknown"})

    async def test_failed_batch_write_does_not_mirror_partial_settlement(self):
        self.add_attempt("request-a", "input-a",
                         {"number": 1, "status": "pending", "startedAt": "t1"})
        self.add_attempt("request-b", "input-a",
                         {"number": 1, "status": "pending", "startedAt": "t2"})
        before = dict(self.session._journal.records)
        before_bytes = self.session._journal.path.read_bytes()
        before_seq = self.session._journal.seq
        self.session._journal._handle = _FailingWrite(self.session._journal._handle)

        try:
            with self.assertRaises(ServiceError) as raised:
                self.session._record_stop_unknown("input-a")
            self.assertEqual(raised.exception.code, "storage-failed")
            self.assertEqual(self.session._journal.records, before)
            self.assertEqual(self.session._journal.path.read_bytes(), before_bytes)
            self.assertEqual(self.session._journal.seq, before_seq)
            self.assertTrue(self.session._journal._faulted)
        finally:
            # Keep the real Journal faulted; close must reject another append
            # while its finally block still releases the physical handle.
            with self.assertRaises(ServiceError) as raised:
                await self.server.close()
            self.assertEqual(raised.exception.code, "storage-failed")
            self.server = None


class _HeldInvestigations:
    """Keep two dispatched model calls alive after cooperative cancellation."""

    def __init__(self):
        self.entered = {key: asyncio.Event() for key in ("K2", "K4")}
        self.release = asyncio.Event()
        self.cancelled = set()
        self.requests = []

    def stream(self, request):
        key = request["payload"]["messages"][1]["content"]
        self.requests.append(request)
        return self._stream(key)

    async def _stream(self, key):
        if key in self.entered:
            self.entered[key].set()
            while not self.release.is_set():
                try:
                    await self.release.wait()
                except asyncio.CancelledError:
                    self.cancelled.add(key)
            yield tool_result(("end", json.dumps({"answer": key})))
        else:
            yield {"type": "result", "text": "done", "stop": "stop"}


class ParallelInvestigationStopTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-real-stop-")
        self.server = None
        self.submission = None
        self.protocol = _HeldInvestigations()

    async def asyncTearDown(self):
        self.protocol.release.set()
        if self.submission is not None:
            self.assertTrue(await self.submission._join(1))
        if self.server is not None:
            await self.server.close()
        self.temp.cleanup()

    async def exercise_stop(self, close):
        ready = asyncio.Event()

        async def advance(_state, ctx):
            investigations = asyncio.gather(
                *(ctx.investigate(key, "probe", key) for key in ("K2", "K4")))
            await asyncio.gather(
                *(event.wait() for event in self.protocol.entered.values()))
            # A newer successful request must not hide either pending attempt.
            await ctx.request("tail", "sample", "tail")
            ready.set()
            ctx.finish(await investigations)

        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda _content: {},
            advance=advance, execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA},
                "sample": {"model": "prov/text", "instructions": "Sample."}}})
        self.server = create_agent_server(
            data_dir=Path(self.temp.name), channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=self.protocol)
        session = self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        self.submission = await session.submit(request_id="original", content="input")
        await asyncio.wait_for(ready.wait(), 1)
        records = session._journal.snapshot()
        pending = {key: value for key, value in records.items()
                   if key.startswith("attempt:") and value["status"] == "pending"}
        terminal = {key: value for key, value in records.items()
                    if key.startswith("attempt:") and value["status"] == "succeeded"}
        self.assertEqual(len(pending), 2)
        self.assertEqual(len(terminal), 1)
        owners = [value["owner"] for key, value in records.items()
                  if key.startswith("request:")]
        self.assertEqual({owner["submissionId"] for owner in owners}, {"original"})
        self.assertEqual(len({owner["turnId"] for owner in owners
                              if "turnId" in owner}), 2)
        before = session._journal.path.read_bytes()

        with mock.patch.object(session_module, "STOP_WAIT_SECONDS", 0.02):
            if close:
                await asyncio.wait_for(self.server.close(), 1)
            else:
                self.assertEqual(await asyncio.wait_for(session.cancel(), 1),
                                 {"status": "cancelled"})
        self.assertEqual(self.protocol.cancelled, {"K2", "K4"})
        expected = ({"status": "failed", "code": "stop-unknown"}
                    if close else {"status": "cancelled"})
        self.assertEqual(await self.submission.wait(), expected)
        appended = session._journal.path.read_bytes()[len(before):]
        batches = [json.loads(line)["changes"] for line in appended.splitlines()]
        settlement = [[change for change in batch if change["id"] in pending]
                      for batch in batches]
        settlement = [batch for batch in settlement if batch]
        self.assertEqual(len(settlement), 1)
        self.assertEqual({change["id"] for change in settlement[0]}, set(pending))
        for change in settlement[0]:
            self.assertEqual(change["value"], {
                **pending[change["id"]], "status": "failed",
                "error": {"code": "stop-unknown"},
                "finishedAt": change["value"]["finishedAt"]})
        for key, value in terminal.items():
            self.assertEqual(session._journal.records[key], value)
        self.assertEqual(session._journal.records["input:original"]["status"],
                         "accepted" if close else "cancelled")
        self.assertEqual("stop" in session._journal.records, not close)
        after_stop = session._journal.path.read_bytes()
        self.protocol.release.set()
        self.assertTrue(await self.submission._join(1))
        self.assertEqual(session._journal.path.read_bytes(), after_stop)

    async def test_cancel_settles_two_dispatched_investigations_in_one_batch(self):
        await self.exercise_stop(close=False)

    async def test_close_settles_two_dispatched_investigations_in_one_batch(self):
        await self.exercise_stop(close=True)
