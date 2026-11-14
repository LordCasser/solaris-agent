"""A host diagnostic cannot leave a dispatched tool call without a receipt."""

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

    def _tool(self, execute):
        return define_tool(
            name="echo", description="Echo.", parameters=_SCHEMA,
            execute=execute, replay="unsafe")

    async def _run(self, execute):
        """One tool round, then a plain completion if the turn survives."""
        if self.server is not None:
            await self.server.close()
            self.server = None
        protocol = ScriptProtocol([tool_result(), text_result("done")])
        self.server = make_interactive_server(
            self.data_dir, protocol, tools=["echo"],
            registered=[self._tool(execute)])
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="q")
        view = await submission.wait()
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        lines = path.read_text(encoding="utf-8").splitlines()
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
