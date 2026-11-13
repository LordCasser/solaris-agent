"""The public surface of a model failure: `details` and `retryable`.

A failed submission has always published its stable `code`. The terminal
record may also carry the one bounded diagnostic `core/model/attempt` allows,
and a host deciding whether to retry needs the code's retry classification —
which is derived on read because the record never stores it. These cases read
the real `Submission.wait()` surface, the `find_input` projection of the same
failure, and the retry table's single owner.

The other half is authority: the retained diagnostic is one controlled token,
which cannot carry session material, so a details block of exactly that shape
must not ask a `read` question. Adding upstream prose to it does — and that
is the shape a provider's `error.message` would have produced.
"""

import asyncio
import copy
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ModelError, define_tool
from solaris_agent.core.surface.views import model_retryable, submission_view
from solaris_agent.errors import ServiceError

from .fakes import PRINCIPAL, FakeProtocol, make_interactive_server, make_server

UPSTREAM = {"upstream": {"type": "api_error"}}
LEAKING = {"upstream": {"type": "api_error", "message": "secret"}}
FETCH_SCHEMA = {"type": "object", "properties": {"q": {"type": "string"}},
                "required": ["q"]}


def model_error(code, details=None):
    """One ModelError carrying the diagnostic this surface may publish."""
    error = ModelError(code)
    if details is not None:
        error.details = details
    return error


def text_result(text):
    return {"type": "result", "text": text, "stop": "stop"}


def tool_result(name, arguments):
    return {"type": "result", "text": "", "stop": "tools",
            "toolCalls": [{"id": "call_1", "name": name,
                           "arguments": arguments}]}


class Failing:
    """One prepared dispatch failure per stream, without any event."""

    def __init__(self, *errors):
        self.errors = list(errors)
        self.calls = 0

    def stream(self, _request):
        self.calls += 1
        return self._stream()

    async def _stream(self):
        raise self.errors.pop(0)
        yield  # unreachable: an async stream still needs one yield


class Truncated:
    """A stream that ends without ever producing a result event."""

    def __init__(self):
        self.calls = 0

    def stream(self, _request):
        self.calls += 1
        return self._stream()

    async def _stream(self):
        yield {"type": "delta", "kind": "text", "text": "partial"}


class Hanging:
    """A stream that reports nothing and waits for its deadline."""

    def __init__(self):
        self.calls = 0

    def stream(self, _request):
        self.calls += 1
        return self._stream()

    async def _stream(self):
        await asyncio.Event().wait()
        yield text_result("late")


class Lane:
    """One conversation's scripted stream lane with optional result gates."""

    def __init__(self, results):
        self.results = list(results)
        self.streams = 0

    def stream(self, _request):
        self.streams += 1
        item = self.results.pop(0)
        gate, result = item if isinstance(item, tuple) else (None, item)
        return self._stream(gate, result)

    async def _stream(self, gate, result):
        if gate is not None:
            await gate.wait()
        yield dict(result)


class SurfaceCase(unittest.IsolatedAsyncioTestCase):
    """One channel directory and the server currently holding it."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-surface-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    async def restart(self):
        """Release the volume before the next assembly takes it."""
        if self.server is not None:
            await self.server.close()
            self.server = None

    def generation(self, protocol, **assembly):
        """One generation session over the standard test channel."""
        self.server = make_server(self.data_dir, protocol, **assembly)
        return self.server.create_session(channel="gen",
                                          session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def interactive(self, protocol, *, tools=None, registered=None):
        """One interactive session over the standard test channel."""
        self.server = make_interactive_server(
            self.data_dir, protocol, tools=tools, registered=registered)
        return self.server.create_session(channel="chat",
                                          session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def records(self, session, channel="gen") -> dict:
        """The latest committed value of every record id, read from disk."""
        path = self.data_dir / channel / (session.session_id + ".jsonl")
        latest = {}
        for line in path.read_text(encoding="utf-8").splitlines():
            for change in json.loads(line)["changes"]:
                latest[change["id"]] = change["value"]
        return latest

    async def until(self, predicate):
        async def wait():
            while not predicate():
                await asyncio.sleep(0)
        await asyncio.wait_for(wait(), 3)


class RetryClassificationTests(SurfaceCase):
    """`retryable` is read off the code; the record stores no verdict."""

    def test_one_function_owns_the_retry_table(self):
        for code in ("transport", "rate-limit", "incomplete-stream"):
            self.assertIs(model_retryable(code), True)
        for code in ("model-error", "model-auth", "invalid-request",
                     "invalid-stream", "context-overflow", "context-budget",
                     "model-output-too-large", "model-stream-too-large",
                     "protocol-closed", "invalid-usage",
                     "unsupported-finish-reason", "unsupported-capability"):
            self.assertIs(model_retryable(code), False, code)
        # Not a verdict on the model request: no classification at all.
        for code in ("deadline", "model-limit", "model-call-limit",
                     "tool-limit", "tool-call-limit", "result-unknown",
                     "stop-unknown", "unexpected-tool-call", "invalid-arguments",
                     "invalid-batch", "tool-failed", "forbidden",
                     "authorization-unavailable", "conversation-forbidden",
                     "target-finished", "wait-deadlock", "delegation-capacity",
                     "corrupt-session", "storage-failed", "internal-error"):
            self.assertIsNone(model_retryable(code), code)


class FailedTerminalTests(SurfaceCase):
    """`wait()` publishes the code, its diagnostic and its retry class."""

    async def test_a_diagnosed_failure_carries_the_record_diagnostic(self):
        for code, retryable in (("model-error", False), ("transport", True),
                                ("rate-limit", True)):
            with self.subTest(code=code):
                await self.restart()
                protocol = Failing(model_error(code, UPSTREAM))
                session = self.generation(protocol)
                submission = await session.submit(request_id="r1", content="hi")

                result = await submission.wait()
                self.assertEqual(result, {"status": "failed", "code": code,
                                          "details": UPSTREAM,
                                          "retryable": retryable})
                # The record, the wait surface and InputView share one copy.
                self.assertEqual(self.records(session)["input:r1"]["details"],
                                 UPSTREAM)
                self.assertEqual(session.find_input("r1")["error"],
                                 {"code": code, "message": code,
                                  "details": UPSTREAM})
                self.assertEqual(protocol.calls, 1)

    async def test_a_failure_without_a_diagnostic_still_names_its_class(self):
        for code, protocol in (
                ("model-output-too-large",
                 Failing(model_error("model-output-too-large"))),
                ("invalid-stream", Truncated())):
            with self.subTest(code=code):
                await self.restart()
                session = self.generation(protocol)
                result = await (await session.submit(request_id="r1",
                                                     content="hi")).wait()

                self.assertEqual(result, {"status": "failed", "code": code,
                                          "retryable": False})
                self.assertNotIn("details", result)
                self.assertNotIn("details", self.records(session)["input:r1"])

    async def test_a_deadline_is_not_a_model_verdict(self):
        session = self.generation(Hanging(), limits={"timeoutMs": 20})
        result = await (await session.submit(request_id="r1",
                                             content="hi")).wait()

        self.assertEqual(result, {"status": "failed", "code": "deadline"})

    async def test_a_non_model_failure_names_no_retry_class(self):
        await self.restart()
        session = self.generation(
            Failing(model_error("model-error", UPSTREAM)),
            authorize=lambda access: access["action"] != "execute")
        result = await (await session.submit(request_id="r1",
                                             content="hi")).wait()

        self.assertEqual(result, {"status": "failed", "code": "forbidden"})
        self.assertNotIn("retryable", result)
        self.assertNotIn("details", result)

    def test_a_replayed_non_model_terminal_keeps_its_old_shape(self):
        for code in ("storage-failed", "corrupt-session",
                     "authorization-unavailable"):
            with self.subTest(code=code):
                self.assertEqual(
                    submission_view({"requestId": "r1", "status": "failed",
                                     "code": code}),
                    {"status": "failed", "code": code})

    async def test_a_successful_terminal_has_neither_field(self):
        session = self.generation(FakeProtocol(text="answer"))
        result = await (await session.submit(request_id="r1",
                                             content="hi")).wait()

        self.assertEqual(result["status"], "completed")
        self.assertEqual(set(result), {"status", "output"})


class MaterialNarrowingTests(SurfaceCase):
    """A token-only upstream block is a provider diagnostic, not material."""

    async def open_turn(self):
        """One interactive turn that already ran a tool and is still open."""
        gate = asyncio.Event()
        lane = Lane([tool_result("fetch", '{"q":"work"}'),
                     (gate, text_result("answer"))])
        tool = define_tool(name="fetch", description="Material.",
                           parameters=FETCH_SCHEMA,
                           sources=["original-source"],
                           execute=lambda _: {"secret": True})
        session = self.interactive(lane, tools=["fetch"], registered=[tool])
        await session.submit(request_id="r1", content="go")
        await self.until(lambda: lane.streams == 2)
        return session

    @staticmethod
    def fail_turn(session, details):
        """Commit this diagnostic on the input's first failed terminal."""
        record = session._inputs["r1"]
        turn = session._turns[record["turnId"]]
        failed = {**turn, "status": "failed", "code": "model-error",
                  "details": copy.deepcopy(details)}
        batch = [{"id": "turn:" + turn["turnId"], "value": failed}]
        session._append(batch)
        session._apply_batch(batch)
        return failed

    async def test_an_upstream_only_excerpt_asks_no_material_question(self):
        session = await self.open_turn()
        details = copy.deepcopy(UPSTREAM)
        self.fail_turn(session, details)
        reads = []
        session.authorize = (lambda access: reads.append(copy.deepcopy(access))
                             or True)

        view = session.find_input("r1")

        self.assertEqual((view["status"], view["error"]),
                         ("failed", {"code": "model-error",
                                     "message": "model-error",
                                     "details": UPSTREAM}))
        self.assertTrue(reads)  # the metadata read still happened
        self.assertTrue(all(access.get("sources") == [] for access in reads))

    async def test_an_upstream_message_asks_the_material_question(self):
        """The shape a provider's `error.message` would have produced asks."""
        session = await self.open_turn()
        self.fail_turn(session, LEAKING)
        reads = []
        session.authorize = lambda access: (reads.append(copy.deepcopy(access))
                                            or access.get("sources")
                                            != ["original-source"])

        with self.assertRaises(ServiceError) as raised:
            session.find_input("r1")

        self.assertEqual(raised.exception.code, "forbidden")
        self.assertTrue(any(access.get("sources") == ["original-source"]
                            for access in reads))

    async def test_any_other_detail_key_still_asks_the_material_question(self):
        session = await self.open_turn()
        self.fail_turn(session, {"upstream": {"type": "api_error"},
                                 "constraint": "material-read"})
        reads = []
        session.authorize = lambda access: (reads.append(copy.deepcopy(access))
                                            or access.get("sources")
                                            != ["original-source"])

        with self.assertRaises(ServiceError) as raised:
            session.find_input("r1")

        self.assertEqual(raised.exception.code, "forbidden")
        self.assertTrue(any(access.get("sources") == ["original-source"]
                            for access in reads))


class ColdOpenTests(SurfaceCase):
    """A replay of the same failure reads both surfaces unchanged."""

    async def test_a_cold_open_replays_the_failure_without_resending(self):
        protocol = Failing(model_error("model-error", UPSTREAM))
        session = self.generation(protocol)
        hot = await (await session.submit(request_id="r1",
                                          content="hi")).wait()
        hot_input = session.find_input("r1")
        self.assertEqual(protocol.calls, 1)
        session_id = session.session_id
        await self.restart()

        resent = Failing(model_error("model-error", UPSTREAM))
        self.server = make_server(self.data_dir, resent)
        restored = self.server.open_session(channel="gen", session_id=session_id,
                                            principal=PRINCIPAL)

        self.assertEqual(await (await restored.submit(
            request_id="r1", content="hi")).wait(), hot)
        self.assertEqual(restored.find_input("r1"), hot_input)
        self.assertEqual(resent.calls, 0)


if __name__ == "__main__":
    unittest.main()
