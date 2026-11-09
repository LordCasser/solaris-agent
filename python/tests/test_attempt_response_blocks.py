"""Complete response content is validated and owned at the model boundary."""

import asyncio
import copy
import unittest

from solaris_agent.core.model import (
    failed_attempt, run_attempt, succeeded_attempt,
)
from solaris_agent.errors import ModelError
from solaris_agent.util.time import deadline_after

from .test_attempt_final_fields import (
    PROVIDER, REQUEST, SECRET, ScriptedProtocol, result_event, usage_event,
)


class ResponseBlocksTests(unittest.IsolatedAsyncioTestCase):
    async def dispatch(self, *events):
        protocol = ScriptedProtocol(*events)
        try:
            return await run_attempt(protocol, PROVIDER, REQUEST, SECRET)
        finally:
            self.assertEqual(protocol.dispatches, 1)

    async def test_explicit_order_and_values_survive_both_entries(self):
        cases = [
            ("你🙂\n\"\\ é", [
                {"type": "reasoning", "text": "想\n🙂"},
                {"type": "text", "text": "你🙂\n"},
                {"type": "reasoning", "text": "  why  "},
                {"type": "text", "text": "\"\\ é"},
            ]),
            ("ab", [{"type": "text", "text": "a"},
                    {"type": "text", "text": ""},
                    {"type": "text", "text": "b"}]),
            ("", [{"type": "reasoning", "text": ""},
                  {"type": "reasoning", "text": "思考"},
                  {"type": "text", "text": ""}]),
            ("", []),
        ]
        for text, blocks in cases:
            for stop in ("stop", "tools", "length"):
                with self.subTest(text=text, stop=stop, blocks=blocks):
                    event = result_event(text=text, blocks=blocks, stop=stop)
                    original = copy.deepcopy(event)
                    result = await self.dispatch(event)
                    record = succeeded_attempt(result, "started")
                    self.assertEqual(event, original)
                    self.assertEqual(result, original)
                    self.assertIsNot(result, event)
                    self.assertEqual(record["blocks"], blocks)
                    self.assertEqual(record["text"], text)
                    self.assertEqual(record["stop"], stop)
                    self.assertEqual(record["startedAt"], "started")
                    self.assertIn("finishedAt", record)
                    self.assertIsNot(result["blocks"], blocks)
                    self.assertIsNot(record["blocks"], result["blocks"])
                    for source, returned, stored in zip(
                            blocks, result["blocks"], record["blocks"]):
                        self.assertIsNot(source, returned)
                        self.assertIsNot(returned, stored)

    async def test_missing_blocks_only_synthesizes_actual_text(self):
        for text in ("", "  中文🙂\n"):
            with self.subTest(text=text):
                event = result_event(text=text)
                expected = [{"type": "text", "text": text}] if text else []
                result = await self.dispatch(event)
                direct = succeeded_attempt(event)
                self.assertEqual(result["blocks"], expected)
                self.assertEqual(direct["blocks"], expected)
                self.assertNotIn("blocks", event)

    async def test_copies_cannot_mutate_protocol_or_other_success_records(self):
        event = result_event(blocks=[{"type": "text", "text": "answer"}])
        result = await self.dispatch(event)
        first = succeeded_attempt(result)
        second = succeeded_attempt(result)
        first["blocks"][0]["text"] = "first"
        result["blocks"][0]["text"] = "returned"
        result["blocks"].append({"type": "reasoning", "text": "new"})
        self.assertEqual(event["blocks"], [{"type": "text", "text": "answer"}])
        self.assertEqual(second["blocks"], event["blocks"])
        event["blocks"][0]["text"] = "protocol"
        self.assertEqual(second["blocks"][0]["text"], "answer")

    async def test_invalid_blocks_keep_known_observation_on_cause(self):
        invalid = [
            None, {}, "answer", (), 0, False,
            [None], [[]], ["text"],
            [{}], [{"type": "text"}], [{"text": "answer"}],
            [{"type": "opaque", "text": "answer"}],
            [{"type": None, "text": "answer"}],
            [{"type": [], "text": "answer"}],
            [{"type": "text", "text": None}],
            [{"type": "text", "text": 1}],
            [{"type": "text", "text": []}],
            [{"type": "reasoning", "text": False}],
            [{"type": "text", "text": "answer", "signature": "extra"}],
            [], [{"type": "reasoning", "text": "answer"}],
            [{"type": "text", "text": "ans"}],
            [{"type": "text", "text": "wer"},
             {"type": "text", "text": "ans"}],
        ]
        for blocks in invalid:
            with self.subTest(blocks=blocks):
                event = result_event(blocks=blocks, usage={"output": 2},
                                     finalFields=["output"])
                original = copy.deepcopy(event)
                with self.assertRaises(ModelError) as caught:
                    await self.dispatch(
                        usage_event({"input": 7}, ["input"]), event)
                self.assertEqual(caught.exception.code, "invalid-stream")
                failed = failed_attempt("invalid-stream", cause=caught.exception)
                self.assertEqual(failed["usage"], {"input": 7, "output": 2})
                self.assertEqual(failed["finalFields"], ["input", "output"])
                self.assertEqual(failed["status"], "failed")
                self.assertNotIn("blocks", failed)
                self.assertEqual(event, original)
                with self.assertRaises(ModelError) as direct:
                    succeeded_attempt(event)
                self.assertEqual(direct.exception.code, "invalid-stream")

    async def test_existing_text_stop_and_join_checks_remain_strict(self):
        invalid = [result_event(text=value) for value in (None, 1, [], {})]
        invalid += [result_event(stop=value) for value in
                    (None, "unknown", 1, [], {})]
        invalid += [
            {"type": "result", "stop": "stop"},
            {"type": "result", "text": "answer"},
            result_event(text="", blocks=[{"type": "text", "text": "x"}]),
            result_event(text="a b", blocks=[{"type": "text", "text": "ab"}]),
            result_event(text="é", blocks=[{"type": "text", "text": "é"}]),
        ]
        for event in invalid:
            with self.subTest(event=event):
                with self.assertRaises(ModelError) as caught:
                    await self.dispatch(event)
                self.assertEqual(caught.exception.code, "invalid-stream")

    async def test_last_result_is_validated_without_adopting_earlier_content(self):
        good = result_event(blocks=[{"type": "text", "text": "answer"}])
        bad = result_event(blocks=None, usage={"input": 9})
        result = await self.dispatch(bad, good)
        self.assertEqual(result["blocks"], good["blocks"])
        self.assertEqual(result["usage"], {"input": 9})
        with self.assertRaises(ModelError) as caught:
            await self.dispatch(good, bad)
        self.assertEqual(caught.exception.code, "invalid-stream")

    async def test_valid_result_keeps_usage_confirmations_and_tool_facts(self):
        event = result_event(
            blocks=[{"type": "text", "text": "answer"}],
            usage={"output": 2}, finalFields=["output"],
            toolCalls=[{"id": "c", "name": "tool", "arguments": "{}"}])
        result = await self.dispatch(
            usage_event({"input": 7}, ["input"]), event)
        record = succeeded_attempt(result)
        self.assertEqual(record["usage"], {"input": 7, "output": 2})
        self.assertEqual(record["finalFields"], ["input", "output"])
        self.assertEqual(record["toolCalls"], event["toolCalls"])
        self.assertNotIn("responseRef", record)

    async def test_timeout_and_cancel_end_stream_before_late_result(self):
        class HeldProtocol:
            def __init__(self):
                self.started = asyncio.Event()
                self.closed = asyncio.Event()
                self.release = asyncio.Event()
                self.results = 0
                self.sends = 0

            async def stream(self, _request):
                self.sends += 1
                try:
                    yield usage_event({"input": 7}, ["input"])
                    self.started.set()
                    await self.release.wait()
                    self.results += 1
                    yield result_event(blocks=[{"type": "text", "text": "answer"}])
                finally:
                    self.closed.set()

        for mode in ("timeout", "cancel"):
            with self.subTest(mode=mode):
                protocol = HeldProtocol()
                deadline = deadline_after(30) if mode == "timeout" else None
                task = asyncio.create_task(run_attempt(
                    protocol, PROVIDER, REQUEST, SECRET, deadline))
                await asyncio.wait_for(protocol.started.wait(), 1)
                if mode == "cancel":
                    task.cancel()
                error_type = TimeoutError if mode == "timeout" else asyncio.CancelledError
                with self.assertRaises(error_type) as caught:
                    await task
                failed = failed_attempt(mode, cause=caught.exception)
                self.assertEqual(failed["usage"], {"input": 7})
                self.assertEqual(failed["finalFields"], ["input"])
                self.assertTrue(protocol.closed.is_set())
                protocol.release.set()
                await asyncio.sleep(0)
                self.assertEqual(protocol.results, 0)
                self.assertEqual(protocol.sends, 1)
                self.assertNotIn("blocks", failed)
