"""2xx responses that are not SSE must be classified from a bounded body.

A gateway can answer `200` + `application/json` `{"error":{...}}` instead of
an event stream. That is an upstream error, not a frame-shape failure: the
stable code and `retryable` follow the same token buckets as non-2xx
`_response_error`, except for `api_error`, which upstream uses for both a
transient fault and a deterministic one and is therefore unretryable. A body
that is not that shape stays `invalid-stream` and keeps only the HTTP status
and a short wire code — never the body.
"""

import asyncio
import json
import time
import unittest

from solaris_agent.errors import ModelError
from solaris_agent.llm import ChatCompletions, public_diagnostics

LIMIT = 64 * 1024


def provider(base_url):
    return {
        "id": "prov",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}],
    }


def request_for(base_url):
    return {
        "provider": provider(base_url),
        "secret": "secret",
        "payload": {
            "model": "text",
            "messages": [{"role": "user", "content": "hello"}],
            "maxOutputTokens": 128,
        },
    }


def sse(payload) -> bytes:
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return f"data: {body}\n\n".encode()


def stream_body() -> bytes:
    delta = {"choices": [{"index": 0, "delta": {"content": "ok"}, "finish_reason": None}]}
    finish = {"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}
    return sse(delta) + sse(finish) + b"data: [DONE]\n\n"


async def serve(status: int, content_type: str, body: bytes, *, pause_after: int | None = None,
                cuts: tuple[int, ...] = (), gap: float = 0.01):
    """One local HTTP response, with the body written in separate pieces.

    `cuts` are byte offsets where the body is written and flushed as its own
    piece, so a client that treats each arriving piece as the whole body sees
    a prefix — what a real packet boundary looks like on a fragmented body.
    `pause_after` writes only that prefix and then holds the connection open,
    so the rest of the declared body never arrives.
    """
    bounds = (0, *cuts, len(body))
    pieces = [body[start:stop] for start, stop in zip(bounds, bounds[1:])]

    async def handler(reader, writer):
        try:
            headers = await reader.readuntil(b"\r\n\r\n")
            length = next(
                (int(line.split(b":", 1)[1]) for line in headers.split(b"\r\n")
                 if line.lower().startswith(b"content-length:")),
                0,
            )
            if length:
                await reader.readexactly(length)
            sent = pieces if pause_after is None else [body[:pause_after]]
            reason = "OK" if 200 <= status < 300 else "ERR"
            head = (
                f"HTTP/1.1 {status} {reason}\r\n"
                f"Content-Type: {content_type}\r\n"
                f"Content-Length: {len(body)}\r\n"
                "Connection: close\r\n\r\n"
            )
            writer.write(head.encode("ascii") + sent[0])
            await writer.drain()
            for piece in sent[1:]:
                await asyncio.sleep(gap)
                writer.write(piece)
                await writer.drain()
            if pause_after is not None:
                # Unblock when the client drops the connection. A client that
                # keeps reading the unread tail waits here until this times out.
                try:
                    await asyncio.wait_for(reader.read(1), timeout=3)
                except asyncio.TimeoutError:
                    pass
        except (asyncio.CancelledError, BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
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


class NonSseResponseTests(unittest.IsolatedAsyncioTestCase):
    async def _exchange(self, status, content_type, body, *, pause_after=None, cuts=(), gap=0.01):
        server, url = await serve(status, content_type, body, pause_after=pause_after,
                                  cuts=cuts, gap=gap)
        protocol = ChatCompletions()
        events = []
        caught = None
        try:
            try:
                async with asyncio.timeout(2):
                    async for event in protocol.stream(request_for(url)):
                        events.append(event)
            except ModelError as error:
                caught = error
        finally:
            await protocol.close()
            server.close()
            await server.wait_closed()
        return caught, events

    async def _error(self, status, content_type, body, *, pause_after=None, cuts=(), gap=0.01):
        error, events = await self._exchange(
            status, content_type, body, pause_after=pause_after, cuts=cuts, gap=gap)
        self.assertEqual(events, [])
        self.assertIsInstance(error, ModelError)
        return error

    def _no_leak(self, error, secret: str):
        # Raw body passthrough lives solely on the orthogonal in-memory `error.raw`;
        # public/persisted diagnostics (`details`, `public_diagnostics`, `str(error)`) MUST NOT leak raw body prose.
        self.assertNotIn(secret, repr(error.details))
        self.assertNotIn(secret, repr(public_diagnostics(error.code, error.details)))
        self.assertNotIn(secret, str(error))

    async def test_rate_limit_code_on_200_is_retryable(self):
        body = json.dumps({"error": {"code": "rate_limit_exceeded"}}).encode()
        error = await self._error(200, "application/json", body)
        self.assertEqual(error.code, "rate-limit")
        self.assertIs(error.retryable, True)
        self.assertEqual(error.details, {"upstream": {"code": "rate_limit_exceeded"}})

    async def test_invalid_request_type_on_200_is_not_retryable(self):
        body = json.dumps({
            "error": {"type": "invalid_request_error", "message": "Invalid schema for foo"},
        }).encode()
        error = await self._error(200, "application/json", body)
        self.assertEqual(error.code, "invalid-request")
        self.assertIs(error.retryable, False)
        self.assertEqual(
            error.details,
            {"upstream": {"type": "invalid_request_error", "message": "Invalid schema for foo"}},
        )

    async def test_unrecognized_shape_stays_invalid_stream_without_body(self):
        cases = (
            (b"not-json", {"status": 200}),
            (json.dumps({"choices": [], "note": "sk-LEAK-BODY"}).encode(), {"status": 200}),
            (json.dumps({"error": "see sk-LEAK-PROSE in the prose"}).encode(), {"status": 200}),
            (json.dumps({"error": "rate_limit_exceeded"}).encode(),
             {"status": 200, "code": "rate_limit_exceeded"}),
            (json.dumps({"code": "concurrency_exceeded", "message": "sk-LEAK-FLAT"}).encode(),
             {"status": 200, "code": "concurrency_exceeded"}),
        )
        for body, details in cases:
            with self.subTest(body=body[:40]):
                error = await self._error(200, "application/json", body)
                self.assertEqual(error.code, "invalid-stream")
                self.assertIs(error.retryable, False)
                self.assertEqual(error.details, details)
                self._no_leak(error, "sk-LEAK")

    async def test_error_body_split_across_packets_is_one_body(self):
        """A 200 error body that arrives in several reads is still one body."""
        body = json.dumps({"error": {"code": "rate_limit_exceeded"}}).encode()
        error = await self._error(
            200, "application/json", body,
            cuts=(len(body) // 2, len(body) - 1), gap=0.05)
        self.assertEqual(error.code, "rate-limit")
        self.assertIs(error.retryable, True)
        self.assertEqual(error.details, {"upstream": {"code": "rate_limit_exceeded"}})

    async def test_every_body_boundary_classifies_the_same(self):
        """Where the packets happen to break never changes the classification."""
        body = json.dumps({"error": {"code": "rate_limit_exceeded"}}).encode()
        # 8 is inside `{"error":`, the rest covers the object and its closing brace.
        for cut in range(1, len(body)):
            with self.subTest(cut=cut, piece=body[:cut]):
                error = await self._error(200, "application/json", body, cuts=(cut,))
                self.assertEqual(error.code, "rate-limit")
                self.assertIs(error.retryable, True)

    async def test_oversized_body_is_bounded(self):
        marker = b"MARKER-SECRET-TAIL"
        body = (b"Z" * (LIMIT + 1)) + marker + (b"Z" * (256 * 1024))
        error = await self._error(
            200, "application/json", body, pause_after=LIMIT + 1)
        self.assertEqual(error.code, "invalid-stream")
        self.assertIs(error.retryable, False)
        self.assertEqual(error.details, {"status": 200})
        self._no_leak(error, "MARKER-SECRET-TAIL")
        # Bytes past the 64 KiB bound MUST NOT even be read into `error.raw`.
        self.assertIsNotNone(error.raw)
        self.assertTrue(error.raw.truncated)
        self.assertNotIn("MARKER-SECRET-TAIL", repr(error.raw))

    async def test_error_object_inside_the_bound_is_classified_and_tail_dropped(self):
        payload = json.dumps({"error": {"code": "rate_limit_exceeded"}}).encode()
        marker = b"MARKER-SECRET-TAIL"
        body = payload + marker + (b"Z" * (LIMIT + 1024))
        error = await self._error(
            200, "application/json", body, pause_after=LIMIT + 1)
        self.assertEqual(error.code, "rate-limit")
        self.assertIs(error.retryable, True)
        self._no_leak(error, "MARKER-SECRET-TAIL")

    async def test_a_body_past_the_bound_is_not_read_past_it(self):
        marker = b"MARKER-SECRET-TAIL"
        # An error object that continues past the bound: the retained sample
        # cannot be a complete JSON value, so the body is classified truncated.
        body = b'{"error":{"code":"rate_limit_exceeded"},"pad":"' + (
            b"Z" * (2 * LIMIT) + marker + b"Z" * (256 * 1024))
        started = time.monotonic()
        error = await self._error(
            200, "application/json", body, pause_after=LIMIT + 1)
        elapsed = time.monotonic() - started
        self.assertEqual(error.code, "invalid-stream")
        self.assertIs(error.retryable, False)
        self.assertEqual(error.details, {"status": 200})
        self._no_leak(error, "MARKER-SECRET-TAIL")
        # Bytes past the 64 KiB bound MUST NOT even be read into `error.raw`.
        self.assertIsNotNone(error.raw)
        self.assertTrue(error.raw.truncated)
        self.assertNotIn("MARKER-SECRET-TAIL", repr(error.raw))
        # The declared length is never satisfied: waiting for it or for EOF
        # would hold until the server gives up, not return a bounded sample.
        self.assertLess(elapsed, 1)

    async def test_sse_success_is_unchanged(self):
        error, events = await self._exchange(200, "text/event-stream", stream_body())
        self.assertIsNone(error)
        self.assertEqual(events[-1]["type"], "result")
        self.assertEqual(events[-1]["text"], "ok")
        self.assertEqual(events[-1]["stop"], "stop")

    async def test_sse_with_charset_is_still_a_stream(self):
        _error, events = await self._exchange(
            200, "text/event-stream; charset=utf-8", stream_body())
        self.assertEqual(events[-1]["text"], "ok")

    async def test_non_2xx_classification_is_unchanged(self):
        cases = (
            (429, {"error": {"code": "rate_limit_exceeded"}}, "rate-limit", True, {"status": 429, "upstream": {"code": "rate_limit_exceeded"}}),
            (429, {"error": {"type": "invalid_request_error"}}, "rate-limit", True, {"status": 429, "upstream": {"type": "invalid_request_error"}}),
            (401, {"error": {"code": "rate_limit_exceeded"}}, "model-auth", False, {"status": 401, "upstream": {"code": "rate_limit_exceeded"}}),
            (429, {"error": {"code": "context_length_exceeded"}}, "context-overflow", False, {"upstream": {"code": "context_length_exceeded"}}),
            (400, {"error": {"code": "context_length_exceeded"}}, "context-overflow", False, {"status": 400, "upstream": {"code": "context_length_exceeded"}}),
            (500, "nope", "transport", True, None),
            (400, {"error": {"type": "invalid_request_error"}}, "invalid-request", False, {"status": 400, "upstream": {"type": "invalid_request_error"}}),
        )
        for status, payload, code, retryable, expected_details in cases:
            body = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
            if isinstance(payload, str):
                body = payload.encode()
            with self.subTest(status=status, code=code):
                ct = "text/plain" if isinstance(payload, str) else "application/json"
                error = await self._error(status, ct, body)
                self.assertEqual(error.code, code)
                self.assertIs(error.retryable, retryable)
                if code == "transport":
                    self.assertIsInstance(error.details, dict)
                    td = error.details["transport"]
                    self.assertEqual(td["source"], "http-response-5xx")
                    self.assertEqual(td["status"], status)
                    self.assertIsInstance(td["elapsedMs"], int)
                    self.assertEqual(error.details.get("upstream"), {"message": "nope"})
                else:
                    self.assertEqual(error.details, expected_details)

        # Malformed JSON with application/json Content-Type MUST NOT fall back to plain-text upstream.
        malformed_json = await self._error(500, "application/json", b"nope")
        self.assertEqual(malformed_json.code, "transport")
        self.assertIsNone(malformed_json.details.get("upstream"))

        # The non-2xx sample is bounded at 64 KiB: a context code past 64 KiB is ignored.
        within_64k = b" " * 8193 + json.dumps(
            {"error": {"code": "context_length_exceeded"}}).encode()
        err_ok = await self._error(400, "application/json", within_64k)
        self.assertEqual(err_ok.code, "context-overflow")
        self.assertIs(err_ok.retryable, False)

        hidden = b" " * 65537 + json.dumps(
            {"error": {"code": "context_length_exceeded"}}).encode()
        error = await self._error(400, "application/json", hidden)
        self.assertEqual(error.code, "invalid-request")
        self.assertIs(error.retryable, False)
        self.assertEqual(error.details, {"status": 400})

    async def test_wire_tokens_and_embedded_status_follow_response_error(self):
        cases = (
            ({"error": {"type": "authentication_error"}}, "model-auth", False, {"upstream": {"type": "authentication_error"}}),
            ({"error": {"code": "invalid_api_key"}}, "model-auth", False, {"upstream": {"code": "invalid_api_key"}}),
            ({"error": {"type": "server_error"}}, "transport", True, None),
            ({"error": {"code": "concurrency_exceeded"}}, "rate-limit", True, {"upstream": {"code": "concurrency_exceeded"}}),
            ({"error": {"code": "context_length_exceeded"}}, "context-overflow", False, {"upstream": {"code": "context_length_exceeded"}}),
            # `api_error` covers a transient fault and a spent budget alike:
            # the token and bounded message are kept, nothing is retried.
            ({"error": {"type": "api_error", "message": "upstream failure detail"}},
             "model-error", False, {"upstream": {"type": "api_error", "message": "upstream failure detail"}}),
            ({"error": {"code": 429}}, "rate-limit", True, {"status": 429}),
            ({"error": {"code": "503"}}, "transport", True, None),
            ({"error": {"code": "unknown_parameter", "message": "unknown field foo"}},
             "invalid-request", False, {"upstream": {"code": "unknown_parameter", "message": "unknown field foo"}}),
            ({"error": {}}, "invalid-request", False, None),
        )
        for payload, code, retryable, expected_details in cases:
            body = json.dumps(payload).encode()
            with self.subTest(code=code, payload=payload):
                error = await self._error(200, "application/json", body)
                self.assertEqual(error.code, code)
                self.assertIs(error.retryable, retryable)
                if code != "transport":
                    self.assertEqual(error.details, expected_details)
