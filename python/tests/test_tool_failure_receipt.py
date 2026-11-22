"""A host diagnostic cannot leave a dispatched tool call without a receipt."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ServiceError
from solaris_agent.definitions import define_tool
from solaris_agent.storage.journal import MAX_RECORD_BYTES

from .fakes import PRINCIPAL, make_interactive_server


def text_result(text):
    """One plain completion result event."""
    return {"type": "result", "text": text, "stop": "stop"}


def tool_result(raw="{}"):
    """One tool-call result event for the echo tool."""
    return {"type": "result", "text": "", "stop": "tools",
            "toolCalls": [{"id": "call_0", "name": "echo", "arguments": raw}]}


class ScriptProtocol:
    """Protocol double yielding a scripted sequence of full result events."""

    def __init__(self, results):
        self._results = list(results)

    def stream(self, _request):
        return self._stream()

    async def _stream(self):
        yield dict(self._results.pop(0))


def _raising(error):
    """An execute callback that raises one prepared error."""
    def execute(_context):
        raise error
    return execute


_SCHEMA = {"type": "object", "properties": {"word": {"type": "string"}}}


class ToolFailureReceiptTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-receipt-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _tool(self, execute, sources=None):
        return define_tool(
            name="echo", description="Echo.", parameters=_SCHEMA,
            execute=execute, replay="unsafe", sources=sources)

    async def _run(self, execute, *, sources=None, raw="{}"):
        """One tool round, then a plain completion if the turn survives."""
        if self.server is not None:
            await self.server.close()
            self.server = None
        protocol = ScriptProtocol([tool_result(raw), text_result("done")])
        self.server = make_interactive_server(
            self.data_dir, protocol, tools=["echo"],
            registered=[self._tool(execute, sources)])
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="q")
        view = await submission.wait()
        self.session = session
        self.journal_path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        lines = self.journal_path.read_text(encoding="utf-8").splitlines()
        calls = []
        messages = []
        for line in lines:
            for change in json.loads(line)["changes"]:
                value = change["value"]
                if change["id"].startswith("call:"):
                    calls.append(value)
                if isinstance(value, dict) and value.get("role") == "tool":
                    messages.append(value)
        return view, lines, calls, messages

    def _terminal(self, calls):
        self.assertGreaterEqual(len(calls), 2)
        self.assertEqual(calls[0]["status"], "running")
        terminal = calls[-1]
        self.assertEqual(terminal["status"], "failed")
        self.assertEqual(terminal["callRef"], calls[0]["callRef"])
        return terminal

    async def test_unpaired_surrogate_code_still_pairs_a_failed_call(self):
        view, lines, calls, messages = await self._run(
            _raising(ServiceError("zzsur\ud800")))
        terminal = self._terminal(calls)
        self.assertEqual(terminal["error"], {
            "code": "tool-failed", "message": "Tool error: tool-failed."})
        self.assertEqual(messages[-1]["callRef"], terminal["callRef"])
        self.assertEqual(messages[-1]["isError"], True)
        self.assertEqual(messages[-1]["content"], "Tool error: tool-failed.")
        self.assertEqual(view, {"status": "completed", "output": "done"})
        journal = "\n".join(lines)
        self.assertNotIn("zzsur", journal)
        self.assertNotIn("\\ud800", journal)
        self.assertNotIn("invalid-json", journal)

    async def test_unpaired_surrogate_details_are_omitted(self):
        view, lines, calls, messages = await self._run(_raising(
            ServiceError("kept-code", details={"x": "uniq\ud800"})))
        terminal = self._terminal(calls)
        self.assertEqual(terminal["error"], {
            "code": "kept-code", "message": "Tool error: kept-code."})
        self.assertNotIn("details", terminal["error"])
        self.assertEqual(messages[-1]["content"], "Tool error: kept-code.")
        self.assertEqual(view["status"], "completed")
        self.assertNotIn("uniq", "\n".join(lines))

    async def test_unserializable_details_are_omitted(self):
        samples = (
            {"x": float("nan")},
            {"x": float("inf")},
            {"x": float("-inf")},
            {"x": {1}},
        )
        for details in samples:
            with self.subTest(kind=type(details["x"]).__name__):
                view, _lines, calls, messages = await self._run(_raising(
                    ServiceError("kept-code", details=details)))
                terminal = self._terminal(calls)
                self.assertEqual(terminal["error"]["code"], "kept-code")
                self.assertNotIn("details", terminal["error"])
                self.assertEqual(messages[-1]["content"],
                                 "Tool error: kept-code.")
                self.assertEqual(view["status"], "completed")

    async def test_oversized_details_retry_keeps_only_the_code(self):
        view, lines, calls, messages = await self._run(_raising(
            ServiceError("bulk", details={"x": "d" * MAX_RECORD_BYTES})))
        terminal = self._terminal(calls)
        self.assertEqual(terminal["error"], {"code": "bulk"})
        self.assertEqual(messages[-1]["callRef"], terminal["callRef"])
        self.assertEqual(messages[-1]["content"], "Tool error: bulk.")
        self.assertEqual(view, {"status": "completed", "output": "done"})
        self.assertNotIn("d" * 64, "\n".join(lines))

    async def test_ordinary_failures_keep_their_codes(self):
        legal = await self._run(_raising(
            ServiceError("tool-boom", details={"reason": "nope"})))

        def boom(_context):
            raise RuntimeError("secret text")

        blown = await self._run(boom)
        invalid = await self._run(lambda _context: object())
        for view, _lines, calls, messages in (legal, blown, invalid):
            self.assertEqual(view["status"], "completed")
            self.assertEqual(calls[-1]["status"], "failed")
            self.assertEqual(messages[-1]["callRef"], calls[-1]["callRef"])
        self.assertEqual(legal[2][-1]["error"], {
            "code": "tool-boom",
            "message": "Tool error: tool-boom.",
            "details": {"reason": "nope"}})
        self.assertIn("nope", legal[3][-1]["content"])
        self.assertEqual(blown[2][-1]["error"], {
            "code": "tool-failed", "message": "Tool error: tool-failed."})
        self.assertNotIn("secret text", "\n".join(blown[1]))
        self.assertEqual(
            invalid[2][-1]["error"]["code"], "invalid-tool-result")
        self.assertNotIn("details", invalid[2][-1]["error"])

    async def _recover(self, execute, sources):
        """Reopen the journal cold and run recover. Return the call statuses."""
        session_id = self.session.session_id
        await self.server.close()
        self.server = None
        self.server = make_interactive_server(
            self.data_dir, ScriptProtocol([text_result("fresh")]),
            tools=["echo"], registered=[self._tool(execute, sources)])
        restored = self.server.create_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        restored.recover()
        lines = self.journal_path.read_text(encoding="utf-8").splitlines()
        return _line_statuses(lines)

    async def test_huge_sources_are_refused_before_an_unpairable_running_call(self):
        # Every reserved name — including `search_skills` and `load_skill` —
        # is part of the birth toolSources object. The source string stays
        # large enough to refuse the call record, and short enough that the
        # session line itself still fits.
        sources = ["s" * 1_046_600]
        view, lines, calls, messages = await self._run(
            _raising(ServiceError("tool-failed")), sources=sources,
            raw=_raw_arguments(350))
        self.assertNotIn("running", _line_statuses(lines))
        terminal = calls[-1]
        self.assertEqual(terminal["status"], "not-executed")
        self.assertEqual(terminal["error"]["code"], "record-too-large")
        self.assertNotIn("sources", terminal)
        self.assertEqual(messages[-1]["callRef"], terminal["callRef"])
        self.assertEqual(messages[-1]["isError"], True)
        self.assertEqual(view, {"status": "failed", "code": "record-too-large"})
        statuses = await self._recover(
            _raising(ServiceError("tool-failed")), sources)
        self.assertNotIn("running", statuses)

    async def test_ordinary_sources_still_pair_a_failure(self):
        view, _lines, calls, messages = await self._run(
            _raising(ServiceError("tool-failed")), sources=["s" * 20_000])
        self.assertEqual(view, {"status": "completed", "output": "done"})
        self.assertEqual(calls[0]["status"], "running")
        self.assertEqual(calls[-1]["status"], "failed")
        self.assertEqual(calls[-1]["error"]["code"], "tool-failed")
        self.assertEqual(messages[-1]["callRef"], calls[-1]["callRef"])
        self.assertIn("sources", calls[0])
        self.assertEqual(len(calls[0]["sources"][0]), 20_000)

    async def test_minimal_terminal_boundary_is_one_source_byte(self):
        """One source byte under the cold close still pairs; one over is refused."""
        raw = _raw_arguments(350)

        async def classify(length):
            _view, lines, calls, _messages = await self._run(
                _raising(ServiceError("tool-failed")),
                sources=["s" * length], raw=raw)
            statuses = _line_statuses(lines)
            if "running" in statuses and calls[-1]["status"] == "failed":
                return "paired"
            if "running" not in statuses and calls[-1]["status"] != "running":
                return "refused"
            self.fail(f"call stuck at sources={length}: {statuses}")

        low, high = 1_045_800, 1_046_750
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
        close_size = await self._assert_crash_recovers(paired_at, raw)
        # The admitted close has to sit on the journal line, not hundreds of
        # bytes below it. A wider gap would mean the preflight over-rejects.
        self.assertGreaterEqual(close_size, MAX_RECORD_BYTES - 64)
        self.assertLessEqual(close_size, MAX_RECORD_BYTES)

    async def _assert_crash_recovers(self, length, raw):
        """A crash after running, at the largest admitted source, still closes."""
        blocker = _Blocker()
        sources = ["s" * length]
        if self.server is not None:
            await self.server.close()
            self.server = None
        protocol = ScriptProtocol([tool_result(raw), text_result("done")])
        self.server = make_interactive_server(
            self.data_dir, protocol, tools=["echo"],
            registered=[self._tool(blocker, sources)])
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        await session.submit(request_id="r1", content="q")
        await asyncio.wait_for(blocker.started.wait(), 1)
        self.journal_path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        session_id = session.session_id
        await self.server.close()
        self.server = None
        self.server = make_interactive_server(
            self.data_dir, ScriptProtocol([text_result("fresh")]),
            tools=["echo"], registered=[self._tool(blocker, sources)])
        restored = self.server.create_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        self.assertEqual(restored.recover(), True)
        lines = self.journal_path.read_text(encoding="utf-8").splitlines()
        statuses = _line_statuses(lines)
        self.assertIn("failed", statuses)
        self.assertEqual(statuses[-1], "failed")
        close = next(line for line in lines
                     if '"result-unknown"' in line and '"sources"' in line)
        size = len(close.encode("utf-8")) + 1
        self.assertLessEqual(size, MAX_RECORD_BYTES)
        return size


def _raw_arguments(size):
    """One echo payload whose UTF-8 encoding is exactly `size` bytes."""
    prefix, suffix = '{"word":"', '"}'
    padding = size - len(prefix) - len(suffix)
    raw = prefix + ("w" * padding) + suffix
    if len(raw.encode("utf-8")) != size:
        raise AssertionError("argument width drifted")
    return raw


class _Blocker:
    """Host execute that stays inside the call until the test closes it."""

    def __init__(self):
        self.started = asyncio.Event()

    async def __call__(self, _context):
        self.started.set()
        await asyncio.Event().wait()


def _line_statuses(lines):
    """Every persisted call status, in journal order."""
    found = []
    for line in lines:
        for change in json.loads(line)["changes"]:
            value = change["value"]
            if change["id"].startswith("call:") and isinstance(value, dict):
                found.append(value.get("status"))
    return found
