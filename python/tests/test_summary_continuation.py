"""Interrupted compaction continuation: the adopted replacement drives the turn.

The compaction tests cover how a crash resumes its own summary request. These
tests cover what happens after adoption: the replacement request continues the
original conversation and turn — interactive or investigation — instead of the
input being closed as a lost answer or rebuilt from a checkpoint.
"""

import asyncio
import copy
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (create_agent_server, define_interactive_channel,
                           define_loop_channel, define_tool,
                           define_workflow_channel)
from solaris_agent.core.execution import compaction
from solaris_agent.core.execution.tree_quota import logical_model_calls

from .fakes import PRINCIPAL
from .test_compaction_trigger import (MATERIAL, PROVIDER, QUESTION, REPLY,
                                      SHORT_SUMMARY, ScriptedProtocol, TOOL_TEXT,
                                      _investigation_script)
from .test_summary_resume import HeldDispatch
from .test_workflow import END_SCHEMA, FETCH_SCHEMA, tool_result


def _channel(limits=None):
    """The plain interactive channel these fixtures script against."""
    return define_interactive_channel(name="chat", version="1",
                                      model="prov/text",
                                      instructions="Chat briefly.",
                                      limits=limits)


class ContinuationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-cont-")
        self.data_dir = Path(self._temp.name)
        self._servers = []
        self._copies = []

    async def asyncTearDown(self):
        for server in self._servers:
            await server.close()
        for directory in self._copies:
            shutil.rmtree(directory, ignore_errors=True)
        self._temp.cleanup()

    def _server(self, data_dir, protocol, *, channel=None, tools=(), authorize=None):
        server = create_agent_server(
            data_dir=data_dir, channels=[channel or _channel()],
            providers=[PROVIDER], registered_tools=list(tools),
            authorize=authorize if authorize is not None
            else (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        self._servers.append(server)
        return server

    def _interactive(self, protocol, *, session_id=None, data_dir=None,
                     authorize=None):
        server = self._server(data_dir or self.data_dir, protocol,
                              authorize=authorize)
        return server.create_session(channel="chat",
                                     session_id=session_id or str(uuid4()),
                                     principal=PRINCIPAL)

    def _journal(self, session) -> Path:
        return self.data_dir / session.channel.name / (session.session_id + ".jsonl")

    def _cold_copy(self, session) -> Path:
        """Freeze this session's on-disk journal into a volume of its own."""
        directory = Path(tempfile.mkdtemp(prefix="solaris-cont-cold-"))
        self._copies.append(directory)
        source = self._journal(session)
        target = directory / session.channel.name / source.name
        target.parent.mkdir(parents=True)
        target.write_bytes(source.read_bytes())
        artifacts = source.with_name(source.stem + ".artifacts")
        if artifacts.is_dir():
            shutil.copytree(artifacts,
                            target.with_name(target.stem + ".artifacts"))
        return directory

    async def _heavy_history(self, session, protocol):
        first = await session.submit(request_id="r1", content="q1")
        self.assertEqual(await first.wait(), {"status": "completed", "output": REPLY})
        await session.submit(request_id="r2", content=QUESTION)

    @staticmethod
    def _span(records):
        [span] = [value for key, value in records.items()
                  if key.startswith("compaction:")]
        return span

    async def test_read_unavailable_blocks_and_the_next_recover_continues(self):
        """An unconfirmed source read keeps the position; a later grant resumes it."""
        protocol = HeldDispatch([REPLY, SHORT_SUMMARY, "done"], index=1)
        session = self._interactive(protocol)
        await self._heavy_history(session, protocol)
        await asyncio.wait_for(protocol.started.wait(), 2)
        span = self._span(session._journal.records)
        summary = span["summary"]

        cold = self._server(self._cold_copy(session),
                            ScriptedProtocol([SHORT_SUMMARY, "continued"])).create_session(
            channel="chat", session_id=session.session_id, principal=PRINCIPAL)
        submission = await cold.submit(request_id="r2", content="ignored on replay")
        cold.authorize = lambda access: (None if access["action"] == "read"
                                         else True)
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "blocked",
                          "code": "authorization-unavailable"})
        records = cold._journal.records
        self.assertNotIn("replacement", records["compaction:" + span["source"]])
        # 不可确认不采样、不采用,原 pending attempt 与压缩位置原样保留。
        self.assertEqual(records[f"attempt:{summary}:1"]["status"], "pending")
        self.assertNotIn(f"attempt:{summary}:2", records)
        self.assertEqual(cold.protocol.requests, [])

        cold.authorize = lambda _access: True
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "continued"})
        records = cold._journal.records
        replacement = records["compaction:" + span["source"]]["replacement"]
        self.assertEqual(records[f"attempt:{summary}:1"]["status"], "failed")
        self.assertEqual(records[f"attempt:{summary}:1"]["error"]["code"],
                         "stop-unknown")
        self.assertEqual(records[f"attempt:{summary}:2"]["status"], "succeeded")
        self.assertEqual(records["turn:" + records["input:r2"]["turnId"]]
                         ["status"], "completed")
        self.assertEqual(records["turn:" + records["input:r2"]["turnId"]]
                         ["responseRef"], replacement)
        self.assertEqual(len(cold.protocol.requests), 2)
        self.assertEqual(cold.response(replacement)["text"], "continued")
        self.assertFalse(cold.recover())

    async def test_adopted_replacement_read_unavailable_keeps_the_position(self):
        """A block after adoption does not lose the replacement to a new drive."""
        protocol = HeldDispatch([REPLY, SHORT_SUMMARY, "done"], index=1)
        session = self._interactive(protocol)
        await self._heavy_history(session, protocol)
        await asyncio.wait_for(protocol.started.wait(), 2)
        span = self._span(session._journal.records)

        cold = self._server(self._cold_copy(session),
                            ScriptedProtocol([SHORT_SUMMARY, "continued"])).create_session(
            channel="chat", session_id=session.session_id, principal=PRINCIPAL)
        submission = await cold.submit(request_id="r2", content="ignored on replay")
        adopt = compaction._adopt

        def adopt_then_revoke(*args, **kwargs):
            outcome = adopt(*args, **kwargs)
            cold.authorize = lambda access: (None if access["action"] == "read"
                                             else True)
            return outcome

        with mock.patch.object(compaction, "_adopt", adopt_then_revoke):
            self.assertTrue(cold.recover())
            result = await asyncio.wait_for(submission.wait(), 2)
        self.assertEqual(result,
                         {"status": "blocked",
                          "code": "authorization-unavailable"})
        records = cold._journal.records
        self.assertIn("replacement", records["compaction:" + span["source"]])
        self.assertEqual(len(cold.protocol.requests), 1)  # 只有摘要重发

        cold.authorize = lambda _access: True
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "continued"})
        records = cold._journal.records
        replacement = records["compaction:" + span["source"]]["replacement"]
        self.assertEqual(records[f"attempt:{replacement}:1"]["status"],
                         "succeeded")
        self.assertEqual(records["turn:" + records["input:r2"]["turnId"]]
                         ["responseRef"], replacement)
        self.assertEqual(len(cold.protocol.requests), 2)

    async def test_unexpected_protocol_failure_ends_in_internal_error(self):
        """An unpredicted protocol failure resolves wait() and closes the turn."""
        protocol = HeldDispatch([REPLY, SHORT_SUMMARY, "done"], index=1)
        session = self._interactive(protocol)
        await self._heavy_history(session, protocol)
        await asyncio.wait_for(protocol.started.wait(), 2)

        cold = self._server(self._cold_copy(session),
                            ScriptedProtocol([SHORT_SUMMARY,
                                              RuntimeError("boom")])).create_session(
            channel="chat", session_id=session.session_id, principal=PRINCIPAL)
        submission = await cold.submit(request_id="r2", content="ignored on replay")
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "internal-error"})
        records = cold._journal.records
        turn = records["turn:" + records["input:r2"]["turnId"]]
        self.assertEqual((turn["status"], turn["code"]),
                         ("failed", "internal-error"))
        # 任务失败后不再保留待恢复槽位;等待方已经取得可解释终态。
        self.assertFalse(cold.recover())

    def _investigation_channel(self, kind, advance):
        options = {
            "name": kind, "version": "1",
            "execute": {"configurations": {"probe": {
                "model": "prov/text", "instructions": "Probe briefly.",
                "tools": ["fetch"], "end": END_SCHEMA}}},
            "initial": lambda content: {"question": content},
            "advance": advance,
        }
        if kind == "loop":
            return define_loop_channel(interval_ms=3600000, **options)
        return define_workflow_channel(**options)

    def _fetch_tool(self, executed):
        def fetch(context):
            executed.append(context["callRef"])
            return TOOL_TEXT
        return define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH_SCHEMA, execute=fetch)

    def _copy_volume(self, session) -> Path:
        directory = Path(tempfile.mkdtemp(prefix="solaris-cont-volume-"))
        self._copies.append(directory)
        shutil.copytree(self.data_dir, directory, dirs_exist_ok=True)
        return directory

    async def _assert_investigation_continues(self, kind):
        executed = []

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", MATERIAL))

        channel = self._investigation_channel(kind, advance)
        protocol = HeldDispatch(_investigation_script(), index=3)
        server = self._server(self.data_dir, protocol, channel=channel,
                              tools=[self._fetch_tool(executed)])
        session = server.create_session(channel=kind,
                                        session_id=str(uuid4()),
                                        principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        self.assertEqual(len(executed), 3)
        frozen = copy.deepcopy(session._journal.records)
        span = self._span(frozen)
        entry = frozen["workflow"]["investigations"]["lookup"]
        turn_id = frozen[entry["conversationKey"]]["turnId"]
        before_calls = logical_model_calls(frozen, "r1")
        before_messages = {key: copy.deepcopy(value)
                           for key, value in frozen.items()
                           if key.startswith("message:")}
        before_answers = {key for key, value in frozen.items()
                          if key.startswith("request:")
                          and value.get("purpose") == "answer"
                          and value.get("owner", {}).get("conversationKey")
                          == entry["conversationKey"]
                          and value.get("owner", {}).get("submissionId") == "r1"}
        volume = self._copy_volume(session)

        cold_executed = []
        cold_protocol = ScriptedProtocol([
            SHORT_SUMMARY, tool_result(("end", '{"answer":"resumed"}'))])
        cold_server = self._server(
            volume, cold_protocol, channel=channel,
            tools=[self._fetch_tool(cold_executed)])
        restored = cold_server.create_session(channel=kind,
                                              session_id=session.session_id,
                                              principal=PRINCIPAL)
        self.assertTrue(restored.recover())
        resumed = await restored.submit(request_id="r1", content="ignored on replay")
        self.assertEqual(await asyncio.wait_for(resumed.wait(), 2),
                         {"status": "completed", "output": {"answer": "resumed"}})

        # 检查点没有被重建:同一调查、同一 conversation/turn 完成。
        checkpoint = restored._journal.records["workflow"]
        self.assertEqual(checkpoint["state"], frozen["workflow"]["state"])
        self.assertEqual(len(checkpoint["investigations"]), 1)
        resumed_entry = checkpoint["investigations"]["lookup"]
        self.assertEqual(resumed_entry["conversationKey"], entry["conversationKey"])
        self.assertEqual(resumed_entry["status"], "completed")
        self.assertEqual(resumed_entry["candidate"], {"answer": "resumed"})
        self.assertEqual(restored._journal.records[
            entry["conversationKey"]]["turnId"], turn_id)
        # 已闭合的工具步骤原样保留,恢复没有重跑它们。
        self.assertEqual(cold_executed, [])
        for key, value in before_messages.items():
            self.assertEqual(restored._journal.records[key], value)
        # 摘要重发 + replacement 续行:两次 provider 调用,但没有新的逻辑调用。
        self.assertEqual(len(cold_protocol.requests), 2)
        self.assertEqual(logical_model_calls(restored._journal.records, "r1"),
                         before_calls)
        records = restored._journal.records
        source_request = records["request:" + span["source"]]
        self.assertEqual(source_request["owner"]["conversationKey"],
                         entry["conversationKey"])
        adopted = records["compaction:" + span["source"]]
        replacement_ref = adopted["replacement"]
        replacement = records["request:" + replacement_ref]
        self.assertEqual(replacement["replaces"], span["source"])
        self.assertTrue(replacement["compactionAttempted"])
        self.assertEqual(replacement["owner"]["conversationKey"],
                         entry["conversationKey"])
        # 该 conversation 只新增 replacement 这一条 answer;已闭合轮次的请求原样保留。
        answers = {key for key, value in records.items()
                   if key.startswith("request:")
                   and value.get("purpose") == "answer"
                   and value.get("owner", {}).get("conversationKey")
                   == entry["conversationKey"]
                   and value.get("owner", {}).get("submissionId") == "r1"}
        self.assertEqual(answers - before_answers,
                         {"request:" + replacement_ref})
        self.assertTrue(before_answers <= answers)

    async def test_workflow_investigation_continues_on_its_own_conversation(self):
        await self._assert_investigation_continues("workflow")

    async def test_loop_investigation_continues_on_its_own_conversation(self):
        await self._assert_investigation_continues("loop")

    async def test_workflow_unconfirmed_read_blocks_the_input_and_keeps_the_position(self):
        """A blocked workflow input keeps the adopted replacement for a later recover."""
        executed = []

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", MATERIAL))

        channel = self._investigation_channel("workflow", advance)
        protocol = HeldDispatch(_investigation_script(), index=3)
        server = self._server(self.data_dir, protocol, channel=channel,
                              tools=[self._fetch_tool(executed)])
        session = server.create_session(channel="workflow",
                                        session_id=str(uuid4()),
                                        principal=PRINCIPAL)
        await session.submit(request_id="r1", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        span = self._span(session._journal.records)
        volume = self._copy_volume(session)

        cold_executed = []
        cold_protocol = ScriptedProtocol([
            SHORT_SUMMARY, tool_result(("end", '{"answer":"resumed"}'))])
        cold_server = self._server(volume, cold_protocol, channel=channel,
                                   tools=[self._fetch_tool(cold_executed)])
        restored = cold_server.create_session(channel="workflow",
                                              session_id=session.session_id,
                                              principal=PRINCIPAL)
        adopt = compaction._adopt

        def adopt_then_revoke(*args, **kwargs):
            outcome = adopt(*args, **kwargs)
            restored.authorize = lambda access: (
                None if access["action"] == "read" else True)
            return outcome

        with mock.patch.object(compaction, "_adopt", adopt_then_revoke):
            self.assertTrue(restored.recover())
            submission = await restored.submit(request_id="r1",
                                               content="ignored on replay")
            self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                             {"status": "blocked",
                              "code": "authorization-unavailable"})
        records = restored._journal.records
        self.assertEqual(records["input:r1"]["status"], "blocked")
        self.assertIn("replacement", records["compaction:" + span["source"]])
        self.assertEqual(records["workflow"]["investigations"]["lookup"]["status"],
                         "active")
        self.assertEqual(len(cold_protocol.requests), 1)

        restored.authorize = lambda _access: True
        self.assertTrue(restored.recover())
        submission = await restored.submit(request_id="r1",
                                           content="ignored on replay")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": {"answer": "resumed"}})
        records = restored._journal.records
        self.assertEqual(records["workflow"]["investigations"]["lookup"]["status"],
                         "completed")
        self.assertEqual(len(cold_protocol.requests), 2)
        replacement = records["compaction:" + span["source"]]["replacement"]
        self.assertEqual(records[f"attempt:{replacement}:1"]["status"],
                         "succeeded")
        self.assertEqual(cold_executed, [])
