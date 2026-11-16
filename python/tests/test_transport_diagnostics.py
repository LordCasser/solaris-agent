"""In-process attribution of every transport failure.

The default is one stderr line. Tests replace that writer through the module
seam (not the package root). The line is a closed source plus numbers: no
body, frame, message, stack, URL, header, credential, token, or exception
class name. Cancels and deadlines emit nothing.
"""

import asyncio
import json
import sys
import tempfile
import time
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent.errors import ModelError
from solaris_agent.llm import ChatCompletions
from solaris_agent.llm.transport_diagnostics import (
    TRANSPORT_SOURCES, emit_transport_diagnostic, install_transport_diagnostics,
    transport_diagnostics_built)

from .fakes import PRINCIPAL, make_server

LEAK = "provider-key-fragment-not-real"
BODY = "LEAK-upstream-body"
SECRET_NAME = "".join(("Secret", "Token", "ABC", "123"))
PATH = "/tmp/ori5-secret/id_rsa"
STATUS_SOURCES = frozenset({
    "http-response-5xx", "sse-embedded-status", "non-sse-embedded-status",
})


def provider():
    return {
        "id": "prov",
        "baseUrl": "http://127.0.0.1:9/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}],
    }


def request(content="hello"):
    return {
        "provider": provider(),
        "payload": {
            "model": "text",
            "messages": [{"role": "user", "content": content}],
            "maxOutputTokens": 32,
        },
        "secret": LEAK,
    }


def named_error(name, message):
    """An exception whose class name and text are caller-controlled."""
    error = type(name, (Exception,), {})(message)
    error.stack = f"{name}: {message}\n    at read ({PATH}:1:1)"
    return error


class Content:
    def __init__(self, payload=b"", chunks=None, error=None):
        self.payload = payload
        self.chunks = chunks
        self.error = error
        self.offset = 0

    async def read(self, count):
        chunk = self.payload[self.offset:self.offset + count]
        self.offset += len(chunk)
        return chunk

    def iter_chunked(self, _size):
        return self._iter()

    async def _iter(self):
        if self.chunks is None:
            if self.payload:
                yield self.payload
        else:
            for chunk in self.chunks:
                yield chunk
        if self.error is not None:
            raise self.error


class Response:
    def __init__(self, status, content_type, payload=b"", chunks=None, error=None):
        self.status = status
        self.headers = {
            "content-type": content_type,
            "x-api-key": LEAK,
            "authorization": f"Bearer {LEAK}",
        }
        self.content = Content(payload, chunks, error)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False


class FakeSession:
    """Stands in for ``aiohttp.ClientSession`` without opening a socket."""

    def __init__(self, response=None, enter_error=None, branch=None):
        self.response = response
        self.enter_error = enter_error
        self.branch = branch
        self.posts = 0

    def post(self, _url, data=None, headers=None, allow_redirects=False):
        self.posts += 1
        if self.branch is not None:
            return self.branch(data if isinstance(data, bytes) else b"")
        if self.enter_error is not None:
            raise self.enter_error
        return self.response

    async def close(self):
        return None


class Hang:
    def __init__(self, started):
        self.started = started

    async def __aenter__(self):
        self.started.set()
        await asyncio.Future()

    async def __aexit__(self, *_args):
        return False


def sse(payload) -> bytes:
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return f"data: {body}\n\n".encode()


def error_body(error) -> bytes:
    return json.dumps(
        {"error": {**error, "message": f"{BODY} {LEAK}"}},
        ensure_ascii=False, separators=(",", ":"),
    ).encode()


class TransportDiagnosticTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.events = []
        self.stderr_chunks = []
        self._write = sys.stderr.write

        def spy(data):
            if isinstance(data, str):
                self.stderr_chunks.append(data)
            else:
                self.stderr_chunks.append(bytes(data).decode("utf-8", "replace"))
            return self._write(data)

        sys.stderr.write = spy
        install_transport_diagnostics(None)

    async def asyncTearDown(self):
        sys.stderr.write = self._write
        install_transport_diagnostics(None)

    def lines(self):
        text = "".join(self.stderr_chunks)
        return [line.strip() for line in text.splitlines() if '"source"' in line]

    def capture(self):
        install_transport_diagnostics(self.events.append)

    def assert_clean(self, event, extra=()):
        keys = ["source", "elapsedMs"]
        if "bytes" in event:
            keys.append("bytes")
        if "status" in event:
            keys.append("status")
        self.assertEqual(list(event), keys)
        self.assertIn(event["source"], TRANSPORT_SOURCES)
        self.assertIs(type(event["elapsedMs"]), int)
        self.assertGreaterEqual(event["elapsedMs"], 0)
        self.assertLess(event["elapsedMs"], 60_000)
        if "status" in event:
            self.assertIn(event["source"], STATUS_SOURCES)
            self.assertIs(type(event["status"]), int)
            self.assertGreaterEqual(event["status"], 500)
            self.assertLessEqual(event["status"], 599)
        if "bytes" in event:
            self.assertIs(type(event["bytes"]), int)
            self.assertGreaterEqual(event["bytes"], 0)
        encoded = json.dumps(event, separators=(",", ":"))
        self.assertNotIn("\n", encoded)
        self.assertLessEqual(len(encoded.encode("utf-8")), 256)
        forbidden = (
            LEAK, BODY, SECRET_NAME, "authorization", "x-api-key", "127.0.0.1",
            "chat/completions", "http://", "https://", "Bearer", "server_error",
            "overloaded_error", "Error", PATH, *extra,
        )
        for item in forbidden:
            self.assertNotIn(item, encoded, item)

    async def pull(self, protocol, req=None):
        try:
            async for _event in protocol.stream(req or request()):
                pass
        except ModelError as error:
            return error
        self.fail("the protocol must report a failure")

    async def exchange(self, session, req=None):
        protocol = ChatCompletions()
        protocol._session = session
        try:
            return await self.pull(protocol, req)
        finally:
            await protocol.close()

    async def test_default_writer_emits_one_stderr_line_and_replacement_silences_it(self):
        connect = named_error("OSError", f"connect {LEAK} http://127.0.0.1:9/v1?api_key={LEAK}")
        error = await self.exchange(FakeSession(enter_error=connect))
        self.assertEqual(error.code, "transport")
        self.assertIs(error.retryable, True)
        self.assertIsNone(error.details)
        found = self.lines()
        self.assertEqual(len(found), 1)
        parsed = json.loads(found[0])
        self.assertEqual(parsed["source"], "send-exception")
        self.assertNotIn("bytes", parsed)
        self.assertNotIn("status", parsed)
        self.assert_clean(parsed)
        self.assertEqual(found[0], json.dumps(parsed, separators=(",", ":")))

        seen = []
        install_transport_diagnostics(seen.append)
        await self.exchange(FakeSession(enter_error=connect))
        self.assertEqual(len(seen), 1)
        self.assertEqual(seen[0]["source"], "send-exception")
        self.assertEqual(len(self.lines()), 1)

        install_transport_diagnostics(None)
        await self.exchange(FakeSession(enter_error=connect))
        self.assertEqual(len(self.lines()), 2)
        self.assertEqual(json.loads(self.lines()[1])["source"], "send-exception")

    async def test_send_exception_keeps_no_secret(self):
        self.capture()
        message = f"connect {LEAK} http://127.0.0.1:9/v1?api_key={LEAK} {PATH}"
        error = await self.exchange(FakeSession(enter_error=named_error(SECRET_NAME, message)))
        self.assertEqual((error.code, error.retryable, error.details), ("transport", True, None))
        self.assertEqual(str(error), "transport")
        self.assertEqual(len(self.events), 1)
        self.assertEqual(self.events[0]["source"], "send-exception")
        self.assertNotIn("bytes", self.events[0])
        self.assertNotIn("status", self.events[0])
        self.assert_clean(self.events[0])
        self.assertEqual(self.lines(), [])

    async def test_http_503_is_http_response_5xx_and_ignores_the_body(self):
        self.capture()
        body = error_body({"code": "server_error"})
        error = await self.exchange(FakeSession(response=Response(503, "application/json", body)))
        self.assertEqual((error.code, error.retryable, error.details), ("transport", True, None))
        self.assertEqual(len(self.events), 1)
        self.assertEqual(self.events[0]["source"], "http-response-5xx")
        self.assertEqual(self.events[0]["status"], 503)
        self.assertNotIn("bytes", self.events[0])
        self.assert_clean(self.events[0])

    async def test_sse_transport_token_is_sse_error_token(self):
        self.capture()
        frame = sse({"error": {"type": "overloaded_error", "message": f"{BODY} {LEAK}"}})
        error = await self.exchange(FakeSession(
            response=Response(200, "text/event-stream", frame)))
        self.assertEqual((error.code, error.retryable, error.details), ("transport", True, None))
        self.assertEqual(len(self.events), 1)
        self.assertEqual(self.events[0]["source"], "sse-error-token")
        self.assertNotIn("status", self.events[0])
        self.assertEqual(self.events[0]["bytes"], len(frame))
        self.assert_clean(self.events[0])

    async def test_read_exception_does_not_carry_the_exception_name(self):
        self.capture()
        chunk = sse({"choices": [{"index": 0, "delta": {"content": "x"}}]})
        message = f"{BODY} {LEAK} http://127.0.0.1/v1?q={LEAK} {PATH}"
        error = await self.exchange(FakeSession(response=Response(
            200, "text/event-stream", chunks=[chunk],
            error=named_error(SECRET_NAME, message))))
        self.assertEqual(error.code, "transport")
        self.assertIs(error.retryable, True)
        self.assertEqual(str(error), "transport")
        self.assertEqual(len(self.events), 1)
        self.assertEqual(self.events[0]["source"], "stream-read-exception")
        self.assertNotIn("status", self.events[0])
        self.assertEqual(self.events[0]["bytes"], len(chunk))
        self.assert_clean(self.events[0], (SECRET_NAME, "at read"))

    async def test_non_sse_server_error_is_non_sse_error_token(self):
        self.capture()
        body = error_body({"type": "server_error"})
        error = await self.exchange(FakeSession(response=Response(200, "application/json", body)))
        self.assertEqual((error.code, error.retryable, error.details), ("transport", True, None))
        self.assertEqual(len(self.events), 1)
        self.assertEqual(self.events[0]["source"], "non-sse-error-token")
        self.assertNotIn("status", self.events[0])
        self.assertEqual(self.events[0]["bytes"], len(body))
        self.assert_clean(self.events[0])

    async def test_embedded_sse_status_is_not_an_http_status(self):
        self.capture()
        frame = sse({"error": {"code": 503, "message": f"{BODY} {LEAK}"}})
        error = await self.exchange(FakeSession(
            response=Response(200, "text/event-stream", frame)))
        self.assertEqual(error.code, "transport")
        self.assertIsNone(error.details)
        self.assertEqual(len(self.events), 1)
        self.assertEqual(self.events[0]["source"], "sse-embedded-status")
        self.assertEqual(self.events[0]["status"], 503)
        self.assertEqual(self.events[0]["bytes"], len(frame))
        self.assert_clean(self.events[0])

    async def test_embedded_non_sse_status_is_not_an_http_status(self):
        self.capture()
        body = error_body({"code": 503})
        error = await self.exchange(FakeSession(response=Response(200, "application/json", body)))
        self.assertEqual(error.code, "transport")
        self.assertIsNone(error.details)
        self.assertEqual(len(self.events), 1)
        self.assertEqual(self.events[0]["source"], "non-sse-embedded-status")
        self.assertEqual(self.events[0]["status"], 503)
        self.assertEqual(self.events[0]["bytes"], len(body))
        self.assert_clean(self.events[0])

    async def test_cancel_and_deadline_are_not_attributed(self):
        self.capture()
        before = transport_diagnostics_built()
        started = asyncio.Event()
        protocol = ChatCompletions()
        protocol._session = FakeSession(response=Hang(started))
        task = asyncio.create_task(self.pull(protocol))
        await started.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await protocol.close()

        deadline = ChatCompletions()
        deadline._session = FakeSession(response=Hang(asyncio.Event()))
        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(self.pull(deadline), 0.05)
        await deadline.close()
        self.assertEqual(self.events, [])
        self.assertEqual(transport_diagnostics_built(), before)

    async def test_non_transport_and_context_overflow_emit_nothing(self):
        self.capture()
        before = transport_diagnostics_built()
        overflow = error_body({"code": "context_length_exceeded"})
        rate = sse({"error": {"type": "rate_limit", "message": BODY}})
        missed = sse({"error": {"type": "weird_error", "message": f"{BODY} {LEAK}"}})
        api = error_body({"type": "api_error"})
        cases = (
            (Response(500, "application/json", overflow), "context-overflow", False),
            (Response(200, "text/event-stream", rate), "rate-limit", True),
            (Response(200, "text/event-stream", missed), "model-error", False),
            (Response(200, "application/json", api), "model-error", False),
        )
        for response, code, retryable in cases:
            error = await self.exchange(FakeSession(response=response))
            self.assertEqual(error.code, code)
            self.assertIs(error.retryable, retryable)
        missed_error = await self.exchange(FakeSession(
            response=Response(200, "text/event-stream", missed)))
        self.assertEqual(missed_error.details, {"upstream": {"type": "weird_error"}})
        self.assertEqual(self.events, [])
        self.assertEqual(transport_diagnostics_built(), before)

    async def test_throwing_sink_and_stderr_do_not_replace_the_failure(self):
        def explode(_event):
            raise OSError(f"sink {LEAK} http://127.0.0.1 {SECRET_NAME}")

        install_transport_diagnostics(explode)
        error = await self.exchange(FakeSession(
            enter_error=named_error(SECRET_NAME, f"connect {LEAK} http://127.0.0.1")))
        self.assertEqual((error.code, error.retryable, str(error), error.details),
                         ("transport", True, "transport", None))

        install_transport_diagnostics(None)

        def boom(data):
            text = data if isinstance(data, str) else ""
            if '"source"' in text:
                raise OSError(f"stderr {LEAK} {SECRET_NAME}")
            return self._write(data)

        sys.stderr.write = boom
        error = await self.exchange(FakeSession(
            enter_error=named_error(SECRET_NAME, f"connect {LEAK}")))
        self.assertEqual((error.code, error.retryable, str(error)),
                         ("transport", True, "transport"))

    async def test_package_root_does_not_export_the_seam_and_a_dirty_source_is_dropped(self):
        self.capture()
        import solaris_agent
        import solaris_agent.llm as llm
        self.assertNotIn("install_transport_diagnostics", solaris_agent.__all__)
        self.assertFalse(hasattr(solaris_agent, "install_transport_diagnostics"))
        self.assertNotIn("install_transport_diagnostics", llm.__all__)
        self.assertNotIn("TransportDiagnostic", solaris_agent.__all__)
        with self.assertRaises(ImportError):
            from solaris_agent.llm import install_transport_diagnostics as _exported  # noqa: F401
        before = transport_diagnostics_built()
        emit_transport_diagnostic(f"read-exception:{SECRET_NAME}", time.monotonic())
        emit_transport_diagnostic("not-a-source", time.monotonic(), {"status": 503, "bytes": 3})
        emit_transport_diagnostic("send-exception", time.monotonic(), {"status": 503, "bytes": -4})
        emit_transport_diagnostic(
            "non-sse-embedded-status", time.monotonic() - (10 * 86_400),
            {"bytes": 10 ** 18, "status": 599, "message": LEAK})
        self.assertEqual(len(self.events), 2)
        self.assertEqual(self.events[0]["source"], "send-exception")
        self.assertNotIn("status", self.events[0])
        self.assertNotIn("bytes", self.events[0])
        self.assertEqual(self.events[1]["elapsedMs"], 86_400_000)
        self.assertEqual(self.events[1]["bytes"], 64 * 1024 * 1024)
        self.assertEqual(self.events[1]["status"], 599)
        self.assertNotIn(LEAK, json.dumps(self.events[1], separators=(",", ":")))
        self.assertEqual(transport_diagnostics_built(), before + 2)
        self.assert_clean(self.events[0])
        encoded = json.dumps(self.events[1], separators=(",", ":"))
        self.assertLessEqual(len(encoded.encode("utf-8")), 256)
        self.assertNotIn("\n", encoded)

    async def test_concurrent_requests_are_phase_visible_only(self):
        """仅阶段可见，无身份关联."""
        self.capture()

        def branch(data):
            text = data.decode("utf-8")
            if "left-request" in text:
                raise named_error(SECRET_NAME, f"connect {LEAK} http://127.0.0.1/left?api_key={LEAK}")
            body = error_body({"code": "server_error"})
            return Response(503, "application/json", body)

        session = FakeSession(branch=branch)
        left = ChatCompletions()
        right = ChatCompletions()
        left._session = session
        right._session = session
        try:
            errors = await asyncio.gather(
                self.pull(left, request("left-request")),
                self.pull(right, request("right-request")))
        finally:
            await left.close()
            await right.close()
        self.assertEqual([error.code for error in errors], ["transport", "transport"])
        self.assertEqual([error.retryable for error in errors], [True, True])
        self.assertEqual(len(self.events), 2)
        self.assertEqual(
            sorted(event["source"] for event in self.events),
            ["http-response-5xx", "send-exception"])
        http = next(event for event in self.events if event["source"] == "http-response-5xx")
        self.assertEqual(http["status"], 503)
        for event in self.events:
            self.assert_clean(event, ("left-request", "right-request"))

    async def test_a_leaked_read_does_not_change_the_attempt_or_journal(self):
        self.capture()
        prompt = "PROMPT-DO-NOT-LEAK-7f3a"
        marker = "LONGMESSAGE-MARKER-9c2e"
        cred = "-".join(("sk-live", "SHOULD-NOT-APPEAR"))
        message = f"{marker} {'M' * 4000} {cred} {PATH} {prompt} {LEAK} {BODY}"
        protocol = ChatCompletions()
        protocol._session = FakeSession(response=Response(
            200, "text/event-stream", chunks=[],
            error=named_error(SECRET_NAME, message)))
        temp = tempfile.TemporaryDirectory(prefix="solaris-transport-diag-")
        server = make_server(temp.name, protocol)
        try:
            session = server.create_session(
                channel="gen", session_id=str(uuid4()), principal=PRINCIPAL)
            result = await (await session.submit(request_id="r1", content=prompt)).wait()
            self.assertEqual(result, {"status": "failed", "code": "transport", "retryable": True})
            self.assertEqual(protocol._session.posts, 1)
            self.assertEqual(len(self.events), 1)
            self.assertEqual(self.events[0]["source"], "stream-read-exception")
            self.assertEqual(self.events[0]["bytes"], 0)
            self.assertNotIn("status", self.events[0])
            self.assert_clean(self.events[0], (prompt, marker, cred, "Answer briefly.", "M" * 32, "at read"))

            path = Path(temp.name) / "gen" / f"{session.session_id}.jsonl"
            latest = {}
            dumped = path.read_text(encoding="utf-8")
            for line in dumped.splitlines():
                for change in json.loads(line)["changes"]:
                    latest[change["id"]] = change["value"]
            attempts = [value for key, value in latest.items()
                        if key.startswith("attempt:") and value.get("status") == "failed"]
            self.assertEqual(len(attempts), 1)
            self.assertEqual(attempts[0]["error"], {"code": "transport"})
            self.assertNotIn("usage", attempts[0])
            self.assertNotIn("details", attempts[0]["error"])
            for forbidden in (SECRET_NAME, marker, PATH, cred, LEAK, BODY,
                              "stream-read-exception", "at read"):
                self.assertNotIn(forbidden, dumped, forbidden)
            self.assertIn(prompt, dumped)
        finally:
            await server.close()
            await protocol.close()
            temp.cleanup()

    async def test_a_deadline_failure_is_not_a_transport_diagnostic(self):
        self.capture()
        before = transport_diagnostics_built()
        started = asyncio.Event()
        protocol = ChatCompletions()
        protocol._session = FakeSession(response=Hang(started))
        temp = tempfile.TemporaryDirectory(prefix="solaris-transport-deadline-")
        server = make_server(temp.name, protocol, limits={"timeoutMs": 400})
        try:
            session = server.create_session(
                channel="gen", session_id=str(uuid4()), principal=PRINCIPAL)
            submission = await session.submit(
                request_id="r1", content="PROMPT-DO-NOT-LEAK-7f3a")
            async with asyncio.timeout(2):
                await started.wait()
                result = await submission.wait()
            self.assertEqual(result, {"status": "failed", "code": "deadline"})
            self.assertEqual(protocol._session.posts, 1)
            self.assertEqual(self.events, [])
            self.assertEqual(transport_diagnostics_built(), before)
            dumped = (Path(temp.name) / "gen" / f"{session.session_id}.jsonl").read_text(
                encoding="utf-8")
            self.assertNotIn("send-exception", dumped)
            self.assertNotIn(LEAK, dumped)
        finally:
            await server.close()
            await protocol.close()
            temp.cleanup()
