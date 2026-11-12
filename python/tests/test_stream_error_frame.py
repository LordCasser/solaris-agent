"""A stream `error` frame is classified, and its diagnostic stays bounded.

A gateway can start an SSE stream and then deliver `{"error":{...}}` as one
frame. The token is read through the same closed vocabulary the bounded
non-SSE body uses — `error.code` before `error.type`, classes in
`_response_error` order — and a frame that matches no bucket is `model-error`,
never the non-SSE shape failure `invalid-request`. `api_error` names both a
transient fault and a spent budget upstream, so it keeps its token in
`details.upstream` and always stays unretryable. The diagnostic is the only
thing copied: a token shaped like a code, and its message cut to 512 UTF-8
bytes on a character boundary.
"""

import asyncio
import json
import unittest

from solaris_agent.core.model import failed_attempt, run_attempt
from solaris_agent.errors import ModelError
from solaris_agent.llm import ChatCompletions

# The frame a gateway sent after spending the whole budget on reasoning.
SAMPLE_FRAME = {
    "error": {"message": "OpenCode Go: an empty reply, budget spent on reasoning",
              "type": "api_error"},
}

USAGE_FRAME = {"choices": [], "usage": {"prompt_tokens": 9, "completion_tokens": 4}}

ATTEMPT_REQUEST = {"wireModel": "text", "maxOutputTokens": 128,
                   "messages": [{"role": "user", "content": "hello"}]}


def sse(payload) -> bytes:
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return f"data: {body}\n\n".encode()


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


async def serve(content_type: str, body: bytes):
    async def handler(reader, writer):
        try:
            headers = await reader.readuntil(b"\r\n\r\n")
            length = next((int(line.split(b":", 1)[1])
                           for line in headers.split(b"\r\n")
                           if line.lower().startswith(b"content-length:")), 0)
            if length:
                await reader.readexactly(length)
            head = (
                f"HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\n"
                f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n"
            )
            writer.write(head.encode("ascii") + body)
            await writer.drain()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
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


class ModelErrorDetailsTests(unittest.TestCase):
    def test_details_is_a_declared_field_defaulting_to_none(self):
        self.assertIsNone(ModelError("model-error").details)
        details = {"upstream": {"type": "api_error"}}
        self.assertEqual(ModelError("model-error", details=details).details, details)


class StreamErrorFrameTests(unittest.IsolatedAsyncioTestCase):
    async def _exchange(self, body: bytes, content_type="text/event-stream"):
        server, url = await serve(content_type, body)
        protocol = ChatCompletions()
        events, caught = [], None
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

    async def _error(self, *frames) -> ModelError:
        error, events = await self._exchange(b"".join(sse(frame) for frame in frames))
        self.assertEqual(events, [])
        self.assertIsInstance(error, ModelError)
        return error

    async def _attempt_failure(self, body: bytes):
        server, url = await serve("text/event-stream", body)
        protocol = ChatCompletions()
        try:
            try:
                await run_attempt(protocol, provider(url), ATTEMPT_REQUEST, "secret")
            except ModelError as error:
                return error, failed_attempt(error.code, None, error)
            self.fail("the stream was expected to fail")
        finally:
            await protocol.close()
            server.close()
            await server.wait_closed()

    async def test_the_gateway_frame_stays_unretryable_and_keeps_its_token(self):
        """`api_error` is both transient and deterministic upstream: no retry."""
        error = await self._error(SAMPLE_FRAME)
        self.assertEqual(error.code, "model-error")
        self.assertIs(error.retryable, False)
        upstream = error.details["upstream"]
        self.assertEqual(upstream["type"], "api_error")
        self.assertIn("spent on reasoning", upstream["message"])
        self.assertNotIn("truncated", upstream)

    async def test_a_known_bucket_keeps_its_code_and_retryability(self):
        cases = (
            ("rate_limit", "rate-limit", True),
            ("rate_limit_exceeded", "rate-limit", True),
            ("insufficient_quota", "rate-limit", True),
            ("context_length_exceeded", "context-overflow", False),
            ("context_overflow", "context-overflow", False),
            ("authentication_error", "model-auth", False),
            ("invalid_api_key", "model-auth", False),
            ("server_error", "transport", True),
            ("overloaded_error", "transport", True),
            ("bad_gateway", "transport", True),
        )
        for token, code, retryable in cases:
            with self.subTest(token=token):
                error = await self._error({"error": {"type": token, "message": "nope"}})
                self.assertEqual(error.code, code)
                self.assertIs(error.retryable, retryable)
                self.assertIsNone(error.details)

    async def test_the_bucket_order_is_the_response_error_order(self):
        """Context beats 429 beats >=500, whatever field carries the token."""
        cases = (
            ({"code": "rate_limit", "type": "context_length_exceeded"},
             "context-overflow", False),
            ({"code": "rate_limit", "type": "authentication_error"},
             "model-auth", False),
            ({"code": "internal_error", "type": "rate_limit"},
             "rate-limit", True),
            ({"code": "authentication_error", "type": "server_error"},
             "model-auth", False),
        )
        for tokens, code, retryable in cases:
            with self.subTest(tokens=tokens):
                error = await self._error({"error": tokens})
                self.assertEqual(error.code, code)
                self.assertIs(error.retryable, retryable)

    async def test_a_numeric_code_falls_back_to_the_status_table(self):
        cases = (
            ({"code": 401}, "model-auth", False),
            ({"code": 403}, "model-auth", False),
            ({"code": "429"}, "rate-limit", True),
            ({"code": 503}, "transport", True),
            ({"code": "529"}, "transport", True),
        )
        for error_object, code, retryable in cases:
            with self.subTest(error=error_object):
                error = await self._error({"error": error_object})
                self.assertEqual(error.code, code)
                self.assertIs(error.retryable, retryable)
                self.assertIsNone(error.details)

        # A status the table does not place is unclassified, not a request error.
        for status in (400, 418, 200, "200"):
            with self.subTest(status=status):
                error = await self._error({"error": {"code": status}})
                self.assertEqual(error.code, "model-error")
                self.assertIs(error.retryable, False)
                self.assertIsNone(error.details)

    async def test_prose_never_changes_the_classification(self):
        cases = (
            ({"type": "api_error", "message": "do not retry"}, "model-error", False),
            ({"type": "api_error", "message": "try again shortly"}, "model-error", False),
            ({"type": "server_error", "message": "do not retry"}, "transport", True),
            ({"type": "weird_error", "message": "try again"}, "model-error", False),
        )
        for error_object, code, retryable in cases:
            with self.subTest(message=error_object["message"]):
                error = await self._error({"error": error_object})
                self.assertEqual(error.code, code)
                self.assertIs(error.retryable, retryable)

    async def test_an_unknown_token_stays_model_error_with_its_token(self):
        error = await self._error({"error": {"type": "weird_error", "message": "boom"}})
        self.assertEqual(error.code, "model-error")
        self.assertIs(error.retryable, False)
        self.assertEqual(error.details, {"upstream": {"type": "weird_error",
                                                     "message": "boom"}})

    async def test_an_illegal_token_is_dropped_from_the_diagnostic(self):
        cases = ("weird error", "bad/token", "x" * 65, "", "a\nb")
        for token in cases:
            with self.subTest(token=token[:12]):
                error = await self._error({"error": {"type": token, "message": "boom"}})
                self.assertEqual(error.code, "model-error")
                self.assertIs(error.retryable, False)
                self.assertEqual(error.details, {"upstream": {"message": "boom"}})

    async def test_an_error_value_that_is_not_an_object_has_no_diagnostic(self):
        for value in ("text", [], 42, True, {"error": "nested"}):
            with self.subTest(value=value):
                error = await self._error({"error": value})
                self.assertEqual(error.code, "model-error")
                self.assertIs(error.retryable, False)
                self.assertIsNone(error.details)

    async def test_an_empty_error_object_has_no_upstream(self):
        error = await self._error({"error": {}})
        self.assertEqual(error.code, "model-error")
        self.assertIs(error.retryable, False)
        self.assertIsNone(error.details)

    async def test_a_message_over_512_bytes_is_cut_on_a_character_boundary(self):
        cases = (
            # 1 + 130 emoji: byte 512 lands inside the 128th character.
            ("a" + "😀" * 130, "a" + "😀" * 127),
            ("汉" * 200, "汉" * 170),
        )
        for message, expected in cases:
            with self.subTest(message=message[:4]):
                error = await self._error({"error": {"type": "weird_error",
                                                     "message": message}})
                upstream = error.details["upstream"]
                self.assertIs(upstream["truncated"], True)
                self.assertEqual(upstream["message"], expected)
                # Decoding already refused a split character; the bound is bytes.
                self.assertLessEqual(len(upstream["message"].encode("utf-8")), 512)
                self.assertGreater(len(message.encode("utf-8")), 512)

    async def test_exactly_512_bytes_is_not_truncated(self):
        message = "😀" * 128
        error = await self._error({"error": {"type": "weird_error", "message": message}})
        upstream = error.details["upstream"]
        self.assertEqual(len(message.encode("utf-8")), 512)
        self.assertEqual(upstream["message"], message)
        self.assertNotIn("truncated", upstream)

    async def test_a_lone_surrogate_keeps_the_frame_unretryable(self):
        """A JSON escape can carry an unpaired surrogate: it has no UTF-8 form."""
        frame = b'data: {"error":{"type":"weird_error","message":"a\\ud800b"}}\n\n'
        error, events = await self._exchange(frame)
        self.assertEqual(events, [])
        self.assertEqual(error.code, "model-error")
        self.assertIs(error.retryable, False)
        # Retained text stays encodable, replacing only the unpaired surrogate.
        message = error.details["upstream"]["message"]
        self.assertEqual(message.encode("utf-8").decode("utf-8"), message)
        self.assertTrue(message.startswith("a") and message.endswith("b"))

    async def test_an_error_frame_fails_the_whole_frame_and_keeps_earlier_usage(self):
        error_frame = {
            "error": {"type": "api_error", "message": "budget spent"},
            "choices": [{"index": 0, "delta": {"content": "leaked"},
                         "finish_reason": None}],
        }
        body = sse(USAGE_FRAME) + sse(error_frame)
        error, events = await self._exchange(body)
        self.assertEqual([event["type"] for event in events], ["usage"])
        self.assertEqual(events[0]["usage"], {"input": 9, "output": 4})
        self.assertEqual(error.code, "model-error")

        # The attempt keeps what the stream already reported, and the frame's
        # own delta never becomes a block or body.
        failed, record = await self._attempt_failure(body)
        self.assertEqual(failed.details["upstream"]["type"], "api_error")
        self.assertEqual(record["status"], "failed")
        self.assertEqual(record["error"]["code"], "model-error")
        # The failed attempt persists the same bounded upstream block; each
        # field is read on its own so an unrelated addition stays out of scope.
        upstream = record["error"]["details"]["upstream"]
        self.assertEqual(upstream["type"], "api_error")
        self.assertEqual(upstream["message"], "budget spent")
        self.assertEqual(record["usage"], {"input": 9, "output": 4})
        self.assertNotIn("text", record)
        self.assertNotIn("blocks", record)

    async def test_a_non_sse_unknown_token_stays_invalid_request(self):
        """The stream fallback must not reach the 2xx non-SSE shape failure."""
        body = json.dumps({"error": {"type": "not_a_known_token"}}).encode()
        error, events = await self._exchange(body, "application/json")
        self.assertEqual(events, [])
        self.assertEqual(error.code, "invalid-request")
        self.assertIs(error.retryable, False)
        self.assertIsNone(error.details)
