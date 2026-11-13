"""A plain stop that also carries complete tool calls is a tool round.

The protocol adapter normalizes that finish to ``tools`` before the result
exists, so the turn dispatches exactly as a ``tool_calls`` finish would.
Structurally incomplete calls stay ``invalid-stream``. ``length`` still
drops an unfinished call, and a plain stop with no calls still completes.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (create_agent_server, define_interactive_channel,
                           define_tool)
from solaris_agent.llm import ChatCompletions

from .fakes import PRINCIPAL


_SCHEMA = {"type": "object", "properties": {"word": {"type": "string"}},
           "required": ["word"]}


def sse(payload) -> bytes:
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return f"data: {body}\n\n".encode()


def done() -> bytes:
    return b"data: [DONE]\n\n"


def choice(delta, reason) -> bytes:
    frame = {"choices": [{"index": 0, "delta": delta, "finish_reason": reason}]}
    return sse(frame) + done()


def tool_call(*, name="echo", arguments='{"word":"hi"}', call_id="call-1",
              include_name=True):
    function = {"arguments": arguments}
    if include_name:
        function["name"] = name
    return {"tool_calls": [{
        "index": 0, "id": call_id, "type": "function", "function": function,
    }]}


def plain_stop(text="done") -> bytes:
    return choice({"content": text}, "stop")


def provider(base_url):
    return {
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192,
                    "maxOutputTokens": 512}],
    }


async def serve(bodies):
    """One local Chat Completions endpoint; each connection takes the next body."""
    pending = list(bodies)

    async def handler(reader, writer):
        try:
            headers = await reader.readuntil(b"\r\n\r\n")
            length = next((int(line.split(b":", 1)[1])
                           for line in headers.split(b"\r\n")
                           if line.lower().startswith(b"content-length:")), 0)
            if length:
                await reader.readexactly(length)
            body = pending.pop(0) if pending else plain_stop()
            head = (
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n"
            )
            writer.write(head.encode("ascii") + body)
            await writer.drain()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError,
                asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                pass

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    return server, f"http://127.0.0.1:{port}/v1"


class StopWithToolCallsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-stop-tools-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.protocol = None
        self.http = None
        self.executed = 0
        self.accesses = []

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        if self.protocol is not None:
            await self.protocol.close()
        if self.http is not None:
            self.http.close()
            await self.http.wait_closed()
        self._temp.cleanup()

    def _tool(self):
        def run(context):
            self.executed += 1
            return {"echo": context["arguments"]["word"]}

        return define_tool(name="echo", description="Echo one word.",
                           parameters=_SCHEMA, execute=run, replay="unsafe")

    def _authorize(self):
        def authorize(access):
            self.accesses.append(access)
            return True
        return authorize

    def _changes(self, session):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [change for line in path.read_text(encoding="utf-8").splitlines()
                for change in json.loads(line)["changes"]]

    def _call_records(self, session):
        return [change["value"] for change in self._changes(session)
                if change["id"].startswith("call:")]

    def _tool_inquiries(self):
        """Host questions about a tool, not session create/submit/read."""
        return [access for access in self.accesses if "tool" in access]

    async def _run(self, *bodies):
        self.http, url = await serve(bodies)
        self.protocol = ChatCompletions()
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat briefly.", tools=["echo"])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel],
            providers=[provider(url)], authorize=self._authorize(),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=self.protocol, registered_tools=[self._tool()])
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="question")
        view = await asyncio.wait_for(submission.wait(), 2)
        return session, view

    async def test_stop_with_complete_tool_calls_dispatches_as_tools(self):
        """Same-frame ``stop`` plus a complete call is a tool round."""
        session, view = await self._run(
            choice(tool_call(), "stop"), plain_stop())
        self.assertEqual(view, {"status": "completed", "output": "done"})
        self.assertEqual(self.executed, 1)
        self.assertEqual(len(self._call_records(session)), 2)
        attempts = [change["value"] for change in self._changes(session)
                    if change["id"].startswith("attempt:")]
        tool_attempt = next(
            attempt for attempt in attempts if attempt.get("toolCalls"))
        self.assertEqual(tool_attempt["stop"], "tools")

    async def test_stop_with_empty_call_id_is_invalid_stream(self):
        """An empty id still fails the existing structural check."""
        _session, view = await self._run(
            choice(tool_call(call_id=""), "stop"), plain_stop())
        self.assertEqual(
            (view, self.executed, self._call_records(_session)),
            ({"status": "failed", "code": "invalid-stream", "retryable": False},
             0, []))

    async def test_stop_with_duplicate_call_ids_is_invalid_stream(self):
        """A repeated id still fails the existing structural check."""
        delta = {"tool_calls": [
            {"index": 0, "id": "call-1", "type": "function",
             "function": {"name": "echo", "arguments": '{"word":"hi"}'}},
            {"index": 1, "id": "call-1", "type": "function",
             "function": {"name": "echo", "arguments": '{"word":"hi"}'}},
        ]}
        _session, view = await self._run(choice(delta, "stop"), plain_stop())
        self.assertEqual(
            (view, self.executed, self._call_records(_session)),
            ({"status": "failed", "code": "invalid-stream", "retryable": False},
             0, []))

    async def test_tool_calls_finish_dispatches_once(self):
        session, view = await self._run(
            choice(tool_call(), "tool_calls"), plain_stop())
        self.assertEqual(view, {"status": "completed", "output": "done"})
        self.assertEqual(self.executed, 1)
        self.assertEqual(len(self._call_records(session)), 2)

    async def test_length_drops_an_incomplete_call(self):
        session, view = await self._run(
            choice(tool_call(include_name=False, arguments='{"word":'), "length"),
            plain_stop())
        self.assertEqual(view, {"status": "failed", "code": "truncated-output"})
        self.assertEqual(self.executed, 0)
        self.assertEqual(self._call_records(session), [])
        self.assertEqual(self._tool_inquiries(), [])
        attempts = [change["value"] for change in self._changes(session)
                    if change["id"].startswith("attempt:")]
        self.assertEqual(attempts[-1]["status"], "succeeded")
        self.assertEqual(attempts[-1]["stop"], "length")
        self.assertNotIn("toolCalls", attempts[-1])

    async def test_plain_stop_completes(self):
        _session, view = await self._run(plain_stop("answer"))
        self.assertEqual(view, {"status": "completed", "output": "answer"})
        self.assertEqual(self.executed, 0)
        self.assertEqual(self._call_records(_session), [])
        self.assertEqual(self._tool_inquiries(), [])
