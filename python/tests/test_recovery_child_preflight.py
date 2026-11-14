"""Recovery preflight must count a working child's closure in the same batch.

A parent turn that has created a child and then dispatches a tool closes, on
recover, in one journal line: the tool, the parent turn, and the child
subtree. Measuring only the tool admits a `running` record whose cold close
cannot be written.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ServiceError, create_agent_server, define_interactive_channel
from solaris_agent.definitions import define_tool
from solaris_agent.storage.journal import MAX_RECORD_BYTES

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, PARENT_MARKER, Lane, RouterProtocol,
                              create_call, text_result, tool_result)

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
SCHEMA = {"type": "object", "properties": {"word": {"type": "string"}}}
MATERIAL = "m" * 8000
DELEGATION = {"maxGeneration": 1, "maxChildren": 4,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": CHILD_MARKER,
                                    "end": END_SCHEMA}}}


class _Blocker:
    """Host execute that stays inside the call until the test closes it."""

    def __init__(self):
        self.started = asyncio.Event()

    async def __call__(self, _context):
        self.started.set()
        await asyncio.Event().wait()


def _release_and_raise(test):
    """Pairing execute: the parked child may finish, then the tool fails."""

    def execute(_context):
        test.child_gate.set()
        raise ServiceError("tool-failed")

    return execute


def _release_and_return(test):
    """Pairing execute: let the parked child finish and return a result."""

    def execute(_context):
        test.child_gate.set()
        return "ok"

    return execute


class RecoveryChildPreflightTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-child-preflight-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self._release_echo = None

    async def asyncTearDown(self):
        release = self._release_echo
        if release is not None and not release.done():
            release.cancel()
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _tool(self, execute, sources):
        return define_tool(
            name="echo", description="Echo.", parameters=SCHEMA,
            execute=execute, replay="unsafe", sources=sources)

    async def _start(self, execute, sources_len, *, parallel=False):
        """Parent creates one parked child, then dispatches echo."""
        if self.server is not None:
            await self.server.close()
            self.server = None
        release = getattr(self, "_release_echo", None)
        if release is not None and not release.done():
            release.cancel()
        self.child_gate = asyncio.Event()
        self.parent_gate = asyncio.Event()
        self.child_lane = Lane([(self.child_gate, tool_result(
            ("end", '{"answer":"ok"}')))])
        calls = [("echo", '{"word":"x"}')]
        if parallel:
            calls.append(("echo", '{"word":"y"}'))
        # Echo is held until the child is inside its first sample, so the
        # preflight sees the parked subtree and not merely a created record.
        parent = Lane([
            create_call("worker", material=MATERIAL),
            (self.parent_gate, tool_result(*calls)),
            text_result("done"),
        ])
        protocol = RouterProtocol(
            {PARENT_MARKER: parent, CHILD_MARKER: self.child_lane})
        limits = {"maxConcurrentTools": 2} if parallel else None
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, tools=["echo"], limits=limits,
            delegation=DELEGATION)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol,
            registered_tools=[self._tool(execute, ["s" * sources_len])])
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        self._release_echo = asyncio.create_task(self._open_echo_after_sample())
        submission = await session.submit(request_id="r1", content="q")
        self.session = session
        self.journal_path = (self.data_dir / "chat"
                             / (session.session_id + ".jsonl"))
        return submission

    async def _open_echo_after_sample(self) -> None:
        """Release the parent's echo once the child is blocked in its stream."""
        for _ in range(200):
            if self.child_lane.streams >= 1:
                self.parent_gate.set()
                return
            await asyncio.sleep(0.01)
        self.parent_gate.set()

    def _reopen(self):
        session_id = self.session.session_id
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, tools=["echo"], delegation=DELEGATION)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=RouterProtocol({
                PARENT_MARKER: Lane([text_result("fresh")]),
                CHILD_MARKER: Lane([text_result("fresh-child")]),
            }),
            registered_tools=[self._tool(lambda _context: "ok", ["s"])])
        return self.server.create_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)

    def _call_facts(self):
        """Every committed call as (name, status, error code), in order."""
        found = []
        for line in self.journal_path.read_text(encoding="utf-8").splitlines():
            for change in json.loads(line)["changes"]:
                value = change["value"]
                if not change["id"].startswith("call:") or not isinstance(value, dict):
                    continue
                error = value.get("error")
                code = error.get("code") if isinstance(error, dict) else None
                found.append((value.get("name"), value.get("status"), code))
        return found

    def _latest_status(self, name):
        latest = None
        for call_name, status, _code in self._call_facts():
            if call_name == name:
                latest = status
        return latest

    def _close_size(self):
        """UTF-8 bytes of the result-unknown line, including its newline."""
        for line in self.journal_path.read_text(encoding="utf-8").splitlines():
            if '"result-unknown"' in line and '"sources"' in line:
                return len(line.encode("utf-8")) + 1
        self.fail("recovery close was not written")

    async def _recover_settled(self):
        """Reopen and recover. The call must not stay running if this raises."""
        session_id = self.session.session_id
        await self.server.close()
        self.server = None
        restored = self._reopen()
        try:
            restored.recover()
        except ServiceError as error:
            self.assertNotEqual(
                self._latest_status("echo"), "running",
                f"recover raised {error.code} and left echo running")
            raise
        self.assertNotEqual(self._latest_status("echo"), "running")
        return session_id

    async def test_child_closure_is_refused_before_an_unpairable_running_call(self):
        """sources 1,040,000 with a parked child never leaves echo running."""
        blocker = _Blocker()
        submission = await self._start(blocker, 1_040_000)
        view = await asyncio.wait_for(submission.wait(), 5)
        self.assertFalse(blocker.started.is_set())
        self.assertGreaterEqual(self.child_lane.streams, 1)
        self.assertNotIn("running", [status for _name, status, _code
                                     in self._call_facts()])
        echo = [fact for fact in self._call_facts() if fact[0] == "echo"]
        self.assertEqual(echo[-1], ("echo", "not-executed", "record-too-large"))
        self.assertEqual(view, {"status": "failed", "code": "record-too-large"})
        await self._recover_settled()
        self.assertNotIn("running", [status for _name, status, _code
                                     in self._call_facts()])

    async def test_child_closure_just_under_the_line_still_recovers(self):
        """sources 1,030,000 still runs and recovers as result-unknown."""
        blocker = _Blocker()
        await self._start(blocker, 1_030_000)
        await asyncio.wait_for(blocker.started.wait(), 5)
        self.assertGreaterEqual(self.child_lane.streams, 1)
        self.assertEqual(self._latest_status("echo"), "running")
        await self.server.close()
        self.server = None
        restored = self._reopen()
        self.assertEqual(restored.recover(), True)
        self.assertEqual(self._latest_status("echo"), "failed")
        codes = [code for name, _status, code in self._call_facts()
                 if name == "echo"]
        self.assertEqual(codes[-1], "result-unknown")
        self.assertLessEqual(self._close_size(), MAX_RECORD_BYTES)

    async def test_ordinary_sources_still_pair_serially_and_in_parallel(self):
        for length in (20_000, 400_000):
            with self.subTest(mode="serial", sources=length):
                submission = await self._start(
                    _release_and_raise(self), length)
                view = await asyncio.wait_for(submission.wait(), 5)
                self.assertEqual(view, {"status": "completed", "output": "done"})
                self.assertEqual(self._latest_status("echo"), "failed")
                self.assertIn(
                    ("echo", "failed", "tool-failed"), self._call_facts())
            with self.subTest(mode="parallel", sources=length):
                submission = await self._start(
                    _release_and_return(self), length, parallel=True)
                view = await asyncio.wait_for(submission.wait(), 5)
                self.assertEqual(view, {"status": "completed", "output": "done"})
                echo = [fact for fact in self._call_facts() if fact[0] == "echo"]
                self.assertGreaterEqual(len(echo), 2)
                self.assertTrue(all(status == "succeeded" for _name, status, _code
                                    in echo if status != "running"))
                self.assertEqual(self._latest_status("echo"), "succeeded")

    async def test_child_shape_boundary_is_one_source_byte(self):
        """One source byte under the child close still runs; one over is refused."""

        async def classify(length):
            submission = await self._start(_release_and_raise(self), length)
            view = await asyncio.wait_for(submission.wait(), 5)
            facts = self._call_facts()
            statuses = [status for _name, status, _code in facts]
            echo = [fact for fact in facts if fact[0] == "echo"]
            if "running" in statuses and echo[-1] == (
                    "echo", "failed", "tool-failed"):
                return "paired"
            if "running" not in statuses and echo[-1][1] != "running":
                self.assertEqual(view["code"], "record-too-large")
                return "refused"
            self.fail(f"call stuck at sources={length}: {echo}")

        low, high = 1_035_000, 1_040_000
        paired_at = None
        refused_at = None
        while low <= high:
            mid = (low + high) // 2
            kind = await classify(mid)
            if kind == "paired":
                paired_at = mid
                low = mid + 1
            else:
                refused_at = mid
                high = mid - 1
        self.assertIsNotNone(paired_at)
        self.assertIsNotNone(refused_at)
        self.assertEqual(refused_at, paired_at + 1)

        blocker = _Blocker()
        await self._start(blocker, paired_at)
        await asyncio.wait_for(blocker.started.wait(), 5)
        await self.server.close()
        self.server = None
        restored = self._reopen()
        self.assertEqual(restored.recover(), True)
        self.assertEqual(self._latest_status("echo"), "failed")
        close_size = self._close_size()
        self.assertLessEqual(close_size, MAX_RECORD_BYTES)
        self.assertGreaterEqual(close_size, MAX_RECORD_BYTES - 64)

        submission = await self._start(_release_and_raise(self), refused_at)
        await asyncio.wait_for(submission.wait(), 5)
        self.assertNotIn("running", [status for _name, status, _code
                                     in self._call_facts()])
        await self._recover_settled()
        print(f"child-boundary paired={paired_at} refused={refused_at} "
              f"close={close_size}")
