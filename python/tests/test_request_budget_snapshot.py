"""Frozen request budgets use the actual payload and survive later bindings."""

import copy
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from solaris_agent import (create_agent_server, define_generation_channel,
                           define_interactive_channel, define_loop_channel,
                           define_workflow_channel)
from solaris_agent.core.model.request import build_request
from solaris_agent.llm import estimate_input_tokens
from solaris_agent.storage.journal import MAX_RECORD_BYTES

from . import test_compaction_trigger as compaction_helpers
from .fakes import PRINCIPAL, PROVIDER
from .test_workflow import END_SCHEMA, ScriptProtocol, text_result, tool_result


class RequestBudgetSnapshotTests(unittest.TestCase):
    def test_known_unknown_window_and_actual_output_limit_use_frozen_wire_payload(self):
        for window in (None, 8192):
            for declared, output in ((None, 512), (128, 128), (1024, 512)):
                with self.subTest(window=window, declared=declared):
                    source = SimpleNamespace(
                        model="prov/text", sampling={} if declared is None else
                        {"maxOutputTokens": declared})
                    entry = {"id": "text", "wireModelId": "wire-text",
                             "maxOutputTokens": 512}
                    if window is not None:
                        entry["contextTokens"] = window
                    messages = [{"role": "system", "content": "约束 🌞"},
                                {"role": "assistant", "content": "回答",
                                 "blocks": [{"type": "reasoning", "text": "推理"}],
                                 "toolCalls": [{"id": "c1", "name": "lookup",
                                                "arguments": '{"q":"星"}'}]},
                                {"role": "tool", "callId": "c1", "content": "证据"}]
                    tools = [{"name": "lookup", "description": "检索 🌍",
                              "parameters": {"type": "object", "properties": {
                                  "q": {"type": "string"}}}}]
                    frozen_messages, frozen_tools = copy.deepcopy((messages, tools))
                    ref, request = build_request(source, entry, messages, tools,
                                                 origin="investigation", purpose="answer",
                                                 owner={"submissionId": "input"})
                    self.assertTrue(ref)
                    self.assertEqual(request["contextBudget"], {
                        "contextTokens": window,
                        "estimatedInputTokens": estimate_input_tokens({
                            "messages": frozen_messages, "tools": frozen_tools}),
                        "reservedOutputTokens": output, "headroomTokens": 0})
                    self.assertEqual(request["messages"], frozen_messages)
                    self.assertEqual(request["tools"], frozen_tools)
                    self.assertEqual((request["model"], request["wireModel"],
                                      request["maxOutputTokens"]),
                                     ("prov/text", "wire-text", output))
                    basis = copy.deepcopy(request)
                    entry.update(contextTokens=1, maxOutputTokens=1, wireModelId="changed")
                    source.sampling["maxOutputTokens"] = 1
                    messages[0]["content"] = "changed"
                    tools[0]["parameters"]["properties"]["q"]["type"] = "number"
                    self.assertEqual(request, basis)
                    self.assertEqual(request["contextBudget"]["estimatedInputTokens"],
                                     estimate_input_tokens(request))


class RequestBudgetPublicTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-request-budget-")
        self.servers = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await server.close()
        self.temp.cleanup()

    def create(self, channel, protocol, *, provider=None, directory=None, session_id=None):
        server = create_agent_server(
            data_dir=directory or Path(self.temp.name) / str(uuid4()),
            channels=[channel], providers=[copy.deepcopy(provider or PROVIDER)],
            authorize=lambda _: True,
            resolve_credential=lambda _principal, _ref: "secret-must-not-be-saved",
            protocol=protocol)
        self.servers.append(server)
        return server.create_session(channel=channel.name,
                                     session_id=session_id or str(uuid4()),
                                     principal=PRINCIPAL)

    def channel(self, kind, *, instructions="说明 🌞"):
        if kind in ("generation", "interactive"):
            define = (define_generation_channel if kind == "generation" else
                      define_interactive_channel)
            return define(name="flow", version="1", model="prov/text",
                          instructions=instructions, sampling={"maxOutputTokens": 128})

        async def advance(_checkpoint, ctx):
            if kind == "workflow":
                ctx.finish(await ctx.request("direct", "probe", "材料 🌍"))
            else:
                ctx.finish(await ctx.investigate("scan", "probe", "材料 🌍"))

        options = {"interval_ms": 3600000} if kind == "loop" else {}
        define = define_loop_channel if kind == "loop" else define_workflow_channel
        return define(name="flow", version="1", initial=lambda _: {}, advance=advance,
                      execute={"configurations": {"probe": {
                          "model": "prov/text", "instructions": instructions,
                          "sampling": {"maxOutputTokens": 128}, "end": END_SCHEMA}}},
                      **options)

    async def test_original_request_batch_has_budget_for_all_public_sampling_paths(self):
        for kind in ("generation", "interactive", "workflow", "loop"):
            with self.subTest(kind=kind):
                protocol = ScriptProtocol([
                    tool_result(("end", '{"answer":"证据"}')) if kind == "loop"
                    else text_result("回答")])
                session = self.create(self.channel(kind), protocol)
                submitted = await session.submit(request_id="first", content="问题 🌞")
                self.assertEqual((await submitted.wait())["status"], "completed")
                [(key, request)] = [(key, value) for key, value in session._journal.records.items()
                                    if key.startswith("request:")]
                versions = session._journal.versions(key)
                # 原采用批在同 id 上追加一条 result 修订:冻结请求 + 采纳后的请求。
                self.assertEqual(len(versions), 2)
                [(freeze_seq, frozen), (adopted_seq, adopted)] = versions
                self.assertLess(freeze_seq, adopted_seq)
                self.assertNotIn("result", frozen)
                self.assertEqual(adopted, request)
                self.assertEqual({name: value for name, value in request.items()
                                  if name != "result"}, frozen)
                self.assertEqual(frozen["contextBudget"], {
                    "contextTokens": 8192, "estimatedInputTokens": estimate_input_tokens(frozen),
                    "reservedOutputTokens": 128, "headroomTokens": 0})
                batches = [json.loads(line) for line in session._journal.path.read_text().splitlines()]
                original = next(batch for batch in batches
                                if any(change["id"] == key for change in batch["changes"]))
                self.assertEqual(next(change["value"] for change in original["changes"]
                                      if change["id"] == key), frozen)
                [wire] = protocol.requests
                expected = {"model": request["wireModel"], "messages": request["messages"],
                            "maxOutputTokens": request["maxOutputTokens"]}
                if "tools" in request:
                    expected["tools"] = request["tools"]
                self.assertEqual(wire["payload"], expected)
                self.assertNotIn("contextBudget", wire["payload"])
                self.assertNotIn("secret-must-not-be-saved", session._journal.path.read_text())
                self.assertEqual(request["owner"]["submissionId"], "first")

    async def test_real_request_append_limit_does_not_publish_request_or_dispatch(self):
        protocol = ScriptProtocol([text_result("must not dispatch")])
        session = self.create(self.channel("generation", instructions="x" * MAX_RECORD_BYTES),
                              protocol)
        submitted = await session.submit(request_id="first", content="input")
        self.assertEqual(await submitted.wait(), {"status": "failed", "code": "record-too-large"})
        self.assertFalse(any(key.startswith("request:") for key in session._journal.records))
        self.assertFalse(any(key.startswith("attempt:") for key in session._journal.records))
        batches = [json.loads(line) for line in session._journal.path.read_text().splitlines()]
        self.assertFalse(any(change["id"].startswith("request:")
                             for batch in batches for change in batch["changes"]))
        self.assertEqual(protocol.requests, [])

    async def test_cold_open_preserves_missing_legacy_basis_without_backfill_from_new_catalog(self):
        directory = Path(self.temp.name) / "cold"
        channel = self.channel("generation")
        session = self.create(channel, ScriptProtocol([text_result("done")]), directory=directory)
        submitted = await session.submit(request_id="first", content="input")
        await submitted.wait()
        [(key, request)] = [(key, value) for key, value in session._journal.records.items()
                            if key.startswith("request:")]
        legacy = {name: value for name, value in request.items() if name != "contextBudget"}
        # A legal old-record fixture; cold restore must not repair its metadata.
        session._journal.append([{"id": key, "value": legacy}])
        await self.servers[-1].close()
        path = directory / "flow" / (session.session_id + ".jsonl")
        before = path.read_bytes()
        provider = copy.deepcopy(PROVIDER)
        provider["models"][0].update(contextTokens=123456, maxOutputTokens=1024)
        protocol = ScriptProtocol([])
        restored = self.create(channel, protocol, provider=provider, directory=directory,
                               session_id=session.session_id)
        self.assertEqual(restored._journal.records[key], legacy)
        self.assertNotIn("contextBudget", restored._journal.records[key])
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(protocol.requests, [])


class CompactionRequestBudgetTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = compaction_helpers.CompactionTriggerTests.asyncSetUp
    asyncTearDown = compaction_helpers.CompactionTriggerTests.asyncTearDown
    _session = compaction_helpers.CompactionTriggerTests._session
    _lines = compaction_helpers.CompactionTriggerTests._lines

    async def test_real_compaction_start_summary_and_replacement_freeze_their_own_payloads(self):
        protocol = compaction_helpers.ScriptedProtocol([
            compaction_helpers.REPLY, compaction_helpers.SUMMARY, "done"])
        session = self._session(protocol)
        first = await session.submit(request_id="first", content="q1")
        await first.wait()
        first_request = next(value for key, value in session._journal.records.items()
                             if key.startswith("request:"))
        second = await session.submit(request_id="second", content=compaction_helpers.QUESTION)
        self.assertEqual(await second.wait(), {"status": "completed", "output": "done"})
        [adoption] = [value for key, value in session._journal.records.items()
                      if key.startswith("compaction:")]
        source_key = "request:" + adoption["source"]
        source = session._journal.records[source_key]
        summary = session._journal.records["request:" + adoption["summary"]]
        replacement = session._journal.records["request:" + adoption["replacement"]]
        for request in (first_request, source, summary, replacement):
            self.assertEqual(request["contextBudget"], {
                "contextTokens": 6000,
                "estimatedInputTokens": estimate_input_tokens(request),
                "reservedOutputTokens": 200, "headroomTokens": 0})
        self.assertEqual(summary["summaryFor"], adoption["source"])
        self.assertEqual(replacement["replaces"], adoption["source"])
        self.assertNotEqual(source["messages"], replacement["messages"])
        self.assertGreater(source["contextBudget"]["estimatedInputTokens"],
                           replacement["contextBudget"]["estimatedInputTokens"])
        self.assertNotEqual(summary["contextBudget"]["estimatedInputTokens"],
                            replacement["contextBudget"]["estimatedInputTokens"])
        source_versions = session._journal.versions(source_key)
        self.assertEqual(len(source_versions), 2)
        self.assertNotIn("compactionAttempted", source_versions[0][1])
        self.assertTrue(source_versions[1][1]["compactionAttempted"])
        self.assertEqual(source_versions[0][1]["contextBudget"], source["contextBudget"])
        self.assertEqual(source_versions[0][1]["messages"], source["messages"])
        lines = self._lines(session)
        start = next(line for line in lines
                     if any(change["id"] == "request:" + adoption["summary"]
                            for change in line["changes"]))
        self.assertTrue({source_key, "request:" + adoption["summary"],
                         "compaction:" + adoption["source"]}
                        <= {change["id"] for change in start["changes"]})
        adopted = next(line for line in lines
                       if any(change["id"] == "request:" + adoption["replacement"]
                              for change in line["changes"]))
        self.assertIn("compaction:" + adoption["source"],
                      {change["id"] for change in adopted["changes"]})
        self.assertEqual(len(protocol.requests), 3)
        self.assertEqual(protocol.requests[-1]["payload"]["messages"], replacement["messages"])
        self.assertTrue(all("contextBudget" not in wire["payload"] for wire in protocol.requests))
