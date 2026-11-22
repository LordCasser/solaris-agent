"""Semantic output and the transport stream are bounded independently.

The root contract sizes the semantic ceiling from the model declaration
(`min(maxOutputTokens, contextTokens) * 4`, clamped to 1–8 MiB) and the
transport ceiling from `max(4 MiB, semantic * 8)` clamped to 64 MiB, unless
the model declares `streamByteLimit`. These tests drive the real Chat
Completions parser: a frame-heavy stream under both ceilings must finish,
and each ceiling reports its own code while keeping usage already observed.
"""

import asyncio
import json
import unittest

from solaris_agent import ServiceError
from solaris_agent.core.model import failed_attempt, run_attempt
from solaris_agent.definitions import validate_provider
from solaris_agent.errors import ModelError
from solaris_agent.llm import ChatCompletions
from solaris_agent.llm.chat_completions import _stream_limits

MIB = 1024 * 1024
SEMANTIC_FLOOR = MIB
SEMANTIC_CAP = 8 * MIB
TRANSPORT_FLOOR = 4 * MIB
TRANSPORT_CAP = 64 * MIB


def expected_limits(max_output, context, override=None):
    """The root formula, written out so the assertion is not the implementation."""
    raw = min(max_output, context) * 4
    semantic = min(SEMANTIC_CAP, max(SEMANTIC_FLOOR, raw))
    if override is None:
        transport = min(TRANSPORT_CAP, max(TRANSPORT_FLOOR, semantic * 8))
    else:
        transport = override
    return semantic, transport


def sse(payload) -> str:
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return "data: " + body + "\n\n"


def content(text, finish=None) -> str:
    choice = {"index": 0, "delta": {"content": text}, "finish_reason": finish}
    return sse({"choices": [choice]})


def reasoning(text) -> str:
    choice = {"index": 0, "delta": {"reasoning_content": text}, "finish_reason": None}
    return sse({"choices": [choice]})


def tool_arguments(text, finish=None) -> str:
    call = {"index": 0, "id": "call-1", "function": {"name": "lookup", "arguments": text}}
    choice = {"index": 0, "delta": {"tool_calls": [call]}, "finish_reason": finish}
    return sse({"choices": [choice]})


def pieces(text, size=200_000):
    return [text[i:i + size] for i in range(0, len(text), size)] or [""]


def contents(text, *, finish_last=False) -> str:
    parts = pieces(text)
    frames = []
    for index, part in enumerate(parts):
        last = finish_last and index == len(parts) - 1
        frames.append(content(part, "stop" if last else None))
    return "".join(frames)


def usage() -> str:
    usage_body = {"prompt_tokens": 9, "completion_tokens": 4}
    return sse({"choices": [], "usage": usage_body})


def finish(reason="stop") -> str:
    choice = {"index": 0, "delta": {}, "finish_reason": reason}
    return sse({"choices": [choice]})


def done() -> str:
    return "data: [DONE]\n\n"


def padding(nbytes: int) -> str:
    """One SSE comment frame whose body is exactly `nbytes` (delimiter extra)."""
    return ":" + ("x" * (nbytes - 1)) + "\n\n"


def provider(base_url, *, max_output=8192, context=1_000_000,
             stream_byte_limit=None, models=None):
    model = {"id": "text", "contextTokens": context, "maxOutputTokens": max_output}
    if stream_byte_limit is not None:
        model["streamByteLimit"] = stream_byte_limit
    return {
        "id": "prov",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": models if models is not None else [model],
    }


def declaration(**model):
    """A host declaration accepted by `validate_provider`."""
    declared = provider("https://api.example.test/v1", **model)
    declared["type"] = "chat-completions"
    return declared


async def serve(body: bytes, seen=None):
    async def handler(reader, writer):
        try:
            headers = await reader.readuntil(b"\r\n\r\n")
            length = next((int(line.split(b":", 1)[1]) for line in headers.split(b"\r\n")
                           if line.lower().startswith(b"content-length:")), 0)
            raw = await reader.readexactly(length) if length else b""
            if seen is not None:
                seen.append(raw)
            head = (
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n"
            )
            writer.write(head.encode() + body)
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


class LimitFormulaTests(unittest.TestCase):
    """The ceilings are the root formula, including its floor and cap."""

    def test_formula_clamps_and_stream_byte_limit_replaces_only_transport(self):
        cases = (
            (8192, 1_000_000, None),
            (300_000, 1_000_000, None),
            (3_000_000, 3_000_000, None),
            (1, 1, None),
            (300_000, 1_000_000, 5_000_000),
            (8192, 1_000_000, 12 * MIB),
        )
        for max_output, context, override in cases:
            with self.subTest(max_output=max_output, override=override):
                declared = provider("https://api.example.test/v1", max_output=max_output,
                                    context=context, stream_byte_limit=override)
                payload = {"model": "text", "maxOutputTokens": max_output}
                self.assertEqual(_stream_limits(declared, payload),
                                 expected_limits(max_output, context, override))


class StreamLimitTests(unittest.IsolatedAsyncioTestCase):
    """One real SSE body against the parser the attempt actually consumes."""

    async def _events(self, body: str, *, wire=None, **model):
        server, url = await serve(body.encode("utf-8"))
        declared = provider(url, **model)
        entry = declared["models"][0]
        wire = entry.get("wireModelId", entry["id"]) if wire is None else wire
        protocol = ChatCompletions()
        request = {"provider": declared, "secret": "secret", "payload": {
            "model": wire,
            "messages": [{"role": "user", "content": "hello"}],
            "maxOutputTokens": declared["models"][0]["maxOutputTokens"],
        }}
        events = []
        try:
            async for event in protocol.stream(request):
                events.append(event)
        finally:
            await protocol.close()
            server.close()
            await server.wait_closed()
        return events

    async def _failure(self, body: str, *, wire=None, **model):
        server, url = await serve(body.encode("utf-8"))
        declared = provider(url, **model)
        entry = declared["models"][0]
        wire = entry.get("wireModelId", entry["id"]) if wire is None else wire
        protocol = ChatCompletions()
        request = {
            "wireModel": wire,
            "messages": [{"role": "user", "content": "hello"}],
            "maxOutputTokens": declared["models"][0]["maxOutputTokens"],
        }
        try:
            try:
                await run_attempt(protocol, declared, request, "secret")
            except ModelError as error:
                return error, failed_attempt(error.code, None, error)
            self.fail("the stream was expected to hit a limit")
        finally:
            await protocol.close()
            server.close()
            await server.wait_closed()

    async def test_framed_stream_completes_when_both_budgets_hold(self):
        # ① A 1M-context / 8192-output model: ~2.5MB of frames, ~20KB of text.
        text = "a" * 20_000
        head = usage() + contents(text) + finish() + done()
        pad = padding(8192)
        copies = (2_500_000 - len(head.encode("utf-8"))) // len(pad.encode("utf-8"))
        body = head + pad * copies
        self.assertGreater(len(body.encode("utf-8")), 512 * 1024)
        self.assertLess(len(body.encode("utf-8")), 8 * MIB)

        events = await self._events(body)
        result = events[-1]
        self.assertEqual(result["text"], text)
        self.assertEqual(result["stop"], "stop")
        self.assertEqual(result["usage"], {"input": 9, "output": 4})

    async def test_semantic_floor_accepts_three_hundred_kilobytes_and_one_mibibyte(self):
        # ⑥ The historical 300,000-byte body stays inside the 1 MiB floor.
        text = "x" * 300_000
        events = await self._events(contents(text, finish_last=True) + done())
        self.assertEqual(events[-1]["text"], text)

        exact = "y" * SEMANTIC_FLOOR
        events = await self._events(usage() + contents(exact, finish_last=True) + done())
        self.assertEqual(len(events[-1]["text"].encode("utf-8")), SEMANTIC_FLOOR)

    async def test_semantic_overflow_is_output_too_large_and_keeps_usage(self):
        # ② / ⑤ Just past the 1 MiB floor, still far under the 8 MiB transport cap.
        body = usage() + contents("a" * (SEMANTIC_FLOOR + 1))
        error, record = await self._failure(body)
        self.assertEqual(error.code, "model-output-too-large")
        self.assertIs(error.retryable, False)
        self.assertEqual(record["error"], {"code": "model-output-too-large"})
        self.assertEqual(record["usage"], {"input": 9, "output": 4})

    async def test_semantic_budget_counts_utf8_bytes(self):
        under = "汉" * 349525
        over = "汉" * 349526
        self.assertEqual(len(under.encode("utf-8")), SEMANTIC_FLOOR - 1)
        self.assertGreater(len(over.encode("utf-8")), SEMANTIC_FLOOR)
        events = await self._events(contents(under, finish_last=True) + done())
        self.assertEqual(events[-1]["text"], under)
        error, _record = await self._failure(contents(over))
        self.assertEqual(error.code, "model-output-too-large")

    async def test_transport_overflow_is_stream_too_large_and_keeps_usage(self):
        # ③ Nine 1 MiB comment frames: semantic stays tiny, transport passes 8 MiB.
        body = usage() + content("ok") + padding(MIB) * 9
        self.assertGreater(len(body.encode("utf-8")), 8 * MIB)
        error, record = await self._failure(body)
        self.assertEqual(error.code, "model-stream-too-large")
        self.assertNotEqual(error.code, "model-output-too-large")
        self.assertIs(error.retryable, False)
        self.assertEqual(record["usage"], {"input": 9, "output": 4})

    async def test_token_scale_and_stream_byte_limit_override(self):
        # min(300000, 1M) * 4 = 1_200_000 semantic; transport = 9_600_000.
        model = {"max_output": 300_000, "context": 1_000_000}
        events = await self._events(
            contents("a" * 1_200_000, finish_last=True) + done(), **model)
        self.assertEqual(len(events[-1]["text"].encode("utf-8")), 1_200_000)
        error, _record = await self._failure(contents("a" * 1_200_001), **model)
        self.assertEqual(error.code, "model-output-too-large")

        wide = usage() + content("ok") + padding(MIB) * 9 + finish() + done()
        self.assertGreater(len(wide.encode("utf-8")), 8 * MIB)
        self.assertLess(len(wide.encode("utf-8")), 9_600_000)
        events = await self._events(wide, **model)
        self.assertEqual(events[-1]["text"], "ok")

        # ④ A tighter declaration rejects a stream the formula would allow.
        tight = usage() + content("ok") + padding(MIB) * 6
        error, record = await self._failure(tight, stream_byte_limit=5_000_000, **model)
        self.assertEqual(error.code, "model-stream-too-large")
        self.assertEqual(record["usage"], {"input": 9, "output": 4})
        held = tight + finish() + done()
        self.assertLess(len(held.encode("utf-8")), 9_600_000)
        events = await self._events(held, **model)
        self.assertEqual(events[-1]["text"], "ok")

        # A looser declaration accepts a stream the formula would reject.
        huge = usage() + content("ok") + padding(MIB) * 10 + finish() + done()
        self.assertGreater(len(huge.encode("utf-8")), 9_600_000)
        error, _record = await self._failure(huge, **model)
        self.assertEqual(error.code, "model-stream-too-large")
        events = await self._events(huge, stream_byte_limit=12 * MIB, **model)
        self.assertEqual(events[-1]["text"], "ok")

    async def test_a_single_frame_over_one_mibibyte_is_stream_too_large(self):
        events = await self._events(padding(MIB) + content("ok", "stop") + done())
        self.assertEqual(events[-1]["text"], "ok")
        error, _record = await self._failure(padding(MIB + 1) + content("ok", "stop") + done())
        self.assertEqual(error.code, "model-stream-too-large")

    async def test_reasoning_and_tool_arguments_share_the_semantic_budget(self):
        under = contents("a" * 400_000) + reasoning("b" * 400_000) + finish() + done()
        events = await self._events(under)
        self.assertEqual(events[-1]["text"], "a" * 400_000)
        reasoning_text = "".join(block["text"] for block in events[-1]["blocks"]
                                 if block["type"] == "reasoning")
        self.assertEqual(reasoning_text, "b" * 400_000)

        error, _record = await self._failure(contents("a" * 600_000) + reasoning("b" * 500_000))
        self.assertEqual(error.code, "model-output-too-large")

        calls = tool_arguments("c" * 100, "tool_calls") + done()
        events = await self._events(contents("a" * 400_000) + calls)
        self.assertEqual(events[-1]["toolCalls"][0]["arguments"], "c" * 100)

        error, _record = await self._failure(
            contents("a" * 600_000) + tool_arguments("c" * 500_000))
        self.assertEqual(error.code, "model-output-too-large")

    async def test_limits_follow_the_matching_wire_model(self):
        models = [
            {"id": "text", "wireModelId": "other", "contextTokens": 1_000_000,
             "maxOutputTokens": 8192, "streamByteLimit": 1024},
            {"id": "wire-a", "contextTokens": 1_000_000, "maxOutputTokens": 8192},
        ]
        # Just over the first model's 1024-byte override, far under the default.
        body = padding(2048) + content("ok", "stop") + done()
        events = await self._events(body, models=models, wire="wire-a")
        self.assertEqual(events[-1]["text"], "ok")
        error, _record = await self._failure(body, models=models, wire="other")
        self.assertEqual(error.code, "model-stream-too-large")

    async def _selected(self, body: str, models, model_id, *, wire="same",
                        max_output=8192):
        """One public attempt for a full catalog key, with the posted wire name."""
        seen = []
        server, url = await serve(body.encode("utf-8"), seen)
        declared = provider(url, models=models)
        protocol = ChatCompletions()
        request = {
            "model": f"{declared['id']}/{model_id}",
            "wireModel": wire,
            "messages": [{"role": "user", "content": "hello"}],
            "maxOutputTokens": max_output,
        }
        try:
            try:
                result = await run_attempt(protocol, declared, request, "secret")
            except ModelError as error:
                result = error
            posted = json.loads(seen[0].decode("utf-8"))
            self.assertEqual(posted["model"], wire)
            self.assertNotEqual(posted["model"], model_id)
            return result
        finally:
            await protocol.close()
            server.close()
            await server.wait_closed()

    async def test_shared_wire_follows_the_selected_entry_not_array_order(self):
        # Same SSE, two ids, one wire name. Each id keeps its own ceiling
        # after the catalog array is reversed.
        tight = {"id": "tight", "wireModelId": "same", "contextTokens": 1_000_000,
                 "maxOutputTokens": 8192, "streamByteLimit": 1024}
        wide = {"id": "wide", "wireModelId": "same", "contextTokens": 1_000_000,
                "maxOutputTokens": 8192}
        transport = padding(2048) + content("ok", "stop") + done()
        self.assertGreater(len(transport.encode("utf-8")), 1024)
        self.assertLess(len(transport.encode("utf-8")), TRANSPORT_FLOOR)
        for models in ([tight, wide], [wide, tight]):
            failed = await self._selected(transport, models, "tight")
            self.assertIsInstance(failed, ModelError)
            self.assertEqual(failed.code, "model-stream-too-large")
            succeeded = await self._selected(transport, models, "wide")
            self.assertEqual(succeeded["text"], "ok")
            self.assertEqual(succeeded["stop"], "stop")

        # The sampling cap on the payload is the same. The semantic window
        # still comes from the selected entry.
        small = {"id": "small", "wireModelId": "same", "contextTokens": 1_000_000,
                 "maxOutputTokens": 8192}
        large = {"id": "large", "wireModelId": "same", "contextTokens": 1_000_000,
                 "maxOutputTokens": 300_000}
        text = "a" * 1_100_000
        semantic = contents(text, finish_last=True) + done()
        self.assertGreater(len(text.encode("utf-8")), SEMANTIC_FLOOR)
        self.assertLess(len(text.encode("utf-8")), 300_000 * 4)
        for models in ([small, large], [large, small]):
            failed = await self._selected(semantic, models, "small")
            self.assertIsInstance(failed, ModelError)
            self.assertEqual(failed.code, "model-output-too-large")
            succeeded = await self._selected(semantic, models, "large")
            self.assertEqual(succeeded["text"], text)

    async def test_direct_stream_does_not_guess_a_shared_wire_name(self):
        tight = {"id": "tight", "wireModelId": "same", "contextTokens": 1_000_000,
                 "maxOutputTokens": 8192, "streamByteLimit": 1024}
        wide = {"id": "wide", "wireModelId": "same", "contextTokens": 1_000_000,
                "maxOutputTokens": 8192}
        for models in ([tight, wide], [wide, tight]):
            with self.assertRaises(ServiceError) as raised:
                await self._events("ok", models=models, wire="same")
            self.assertEqual(raised.exception.code, "invalid-model")
            self.assertEqual(raised.exception.status, 400)


class StreamByteLimitDeclarationTests(unittest.TestCase):
    """`streamByteLimit` is an optional positive integer up to 64 MiB."""

    def test_a_limit_inside_the_ceiling_is_kept(self):
        for value in (1, TRANSPORT_CAP):
            with self.subTest(value=value):
                declared = validate_provider(declaration(stream_byte_limit=value))
                self.assertEqual(declared["models"][0]["streamByteLimit"], value)

    def test_omitted_limit_stays_absent(self):
        declared = validate_provider(declaration())
        self.assertNotIn("streamByteLimit", declared["models"][0])

    def test_out_of_range_or_non_integer_is_invalid_model(self):
        for value in (0, -1, True, 1.5, "1024", TRANSPORT_CAP + 1):
            with self.subTest(value=value):
                with self.assertRaises(ServiceError) as raised:
                    validate_provider(declaration(stream_byte_limit=value))
                self.assertEqual(raised.exception.code, "invalid-model")
                self.assertEqual(raised.exception.status, 400)
