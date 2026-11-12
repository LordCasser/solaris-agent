"""Interrupted-summary recovery: resume the same summary, adopt its candidate.

Every test freezes the on-disk journal while a dispatch is still open and then
opens a second server over a byte copy of it, which is exactly what a killed
process leaves behind: the copy carries the committed compaction, the frozen
summary request and the attempt whose outcome never arrived.
"""

import asyncio
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ModelError, ServiceError, create_agent_server,
                           define_interactive_channel)
from solaris_agent.core.execution import compaction
from solaris_agent.core.execution.tree_quota import logical_model_calls
from solaris_agent.util import time as time_util

from .fakes import PRINCIPAL, make_server
from .test_compaction_trigger import (PROVIDER, QUESTION, REPLY, SHORT_SUMMARY,
                                      ScriptedProtocol)
from .test_loop import FakeClock


class HeldDispatch(ScriptedProtocol):
    """Hold one scripted dispatch open, as an in-flight send at a crash."""

    def __init__(self, script, index):
        super().__init__(script)
        self.index = index
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def _stream(self, outcome):
        if len(self.requests) - 1 == self.index:
            self.started.set()
            await self.release.wait()
        async for event in super()._stream(outcome):
            yield event


def _channel(limits=None):
    """The plain interactive channel these fixtures script against."""
    return define_interactive_channel(name="chat", version="1",
                                     model="prov/text",
                                     instructions="Chat briefly.",
                                     limits=limits)


class SummaryResumeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-summary-")
        self.data_dir = Path(self._temp.name)
        self._servers = []
        self._copies = []

    async def asyncTearDown(self):
        for server in self._servers:
            await server.close()
        for directory in self._copies:
            shutil.rmtree(directory, ignore_errors=True)
        self._temp.cleanup()

    def _server(self, data_dir, protocol, *, limits=None, authorize=None):
        server = create_agent_server(
            data_dir=data_dir, channels=[_channel(limits)], providers=[PROVIDER],
            authorize=authorize if authorize is not None
            else (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        self._servers.append(server)
        return server

    def _session(self, protocol, *, limits=None, session_id=None, data_dir=None,
                 authorize=None):
        server = self._server(data_dir or self.data_dir, protocol, limits=limits,
                              authorize=authorize)
        return server.create_session(channel="chat",
                                     session_id=session_id or str(uuid4()),
                                     principal=PRINCIPAL)

    def _journal(self, session) -> Path:
        return self.data_dir / session.channel.name / (session.session_id + ".jsonl")

    def _cold_copy(self, session) -> Path:
        """Freeze this session's on-disk journal into a volume of its own.

        The copy carries the response artifacts too: a large body lives beside
        the log under a content address, so a log copied alone does not read.
        """
        directory = Path(tempfile.mkdtemp(prefix="solaris-summary-cold-"))
        self._copies.append(directory)
        source = self._journal(session)
        target = directory / session.channel.name / source.name
        target.parent.mkdir(parents=True)
        target.write_bytes(source.read_bytes())
        artifacts = source.with_name(source.stem + ".artifacts")
        if artifacts.is_dir():
            shutil.copytree(artifacts, target.with_name(target.stem + ".artifacts"))
        return directory

    async def _until(self, session, predicate, timeout=2):
        """Yield to the event loop until the journal shows the expected fact."""
        loop = asyncio.get_running_loop()
        limit = loop.time() + timeout
        while not predicate(session._journal.records):
            if loop.time() >= limit:
                self.fail("the journal never reached the expected fact")
            await asyncio.sleep(0)

    @staticmethod
    def _span(records):
        [span] = [value for key, value in records.items()
                  if key.startswith("compaction:")]
        return span

    @staticmethod
    def _summaries(records):
        return [key for key, value in records.items()
                if key.startswith("request:") and value.get("purpose") == "summary"]

    async def _heavy_history(self, session, protocol):
        """Close one turn and leave the next input over budget."""
        first = await session.submit(request_id="r1", content="q1")
        self.assertEqual(await first.wait(), {"status": "completed", "output": REPLY})
        self.assertEqual(len(protocol.requests), 1)
        await session.submit(request_id="r2", content=QUESTION)

    async def test_inflight_summary_resumes_its_own_request_and_adopts(self):
        protocol = HeldDispatch([REPLY, SHORT_SUMMARY, "done"], index=1)
        session = self._session(protocol)
        await self._heavy_history(session, protocol)
        await asyncio.wait_for(protocol.started.wait(), 2)

        records = session._journal.records
        span = self._span(records)
        source, summary = span["source"], span["summary"]
        first_attempt = f"attempt:{summary}:1"
        self.assertEqual(records[first_attempt]["status"], "pending")

        cold = self._session(ScriptedProtocol([SHORT_SUMMARY, "continued"]),
                             session_id=session.session_id,
                             data_dir=self._cold_copy(session))
        restored_protocol = cold.protocol
        self.assertEqual(cold._journal.records[first_attempt]["status"], "pending")
        submission = await cold.submit(request_id="r2", content="ignored on replay")
        self.assertTrue(cold.recover())
        # 同一次续做不会被重复启动:第二次调用既不采样也不改写输入。
        self.assertFalse(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "continued"})

        # 第一次是同一 summary 请求的第 2 次 attempt,第二次是 replacement
        # 本身;主请求没有重新冻结,provider 的这两个请求就是恢复的全部。
        self.assertEqual(len(restored_protocol.requests), 2)
        self.assertEqual(restored_protocol.requests[0]["payload"]["messages"][1]
                         ["content"],
                         cold._journal.records["request:" + summary]["messages"][1]
                         ["content"])
        records = cold._journal.records
        self.assertEqual(records[first_attempt]["status"], "failed")
        self.assertEqual(records[first_attempt]["error"]["code"], "stop-unknown")
        second = records[f"attempt:{summary}:2"]
        self.assertEqual((second["number"], second["status"]), (2, "succeeded"))
        self.assertEqual(second["text"], SHORT_SUMMARY)
        self.assertEqual(self._summaries(records), ["request:" + summary])
        self.assertEqual(len([key for key in records
                              if key.startswith("compaction:")]), 1)
        replacement_ref = records["compaction:" + source]["replacement"]
        replacement = records["request:" + replacement_ref]
        self.assertEqual(replacement["replaces"], source)
        self.assertTrue(replacement["compactionAttempted"])
        self.assertTrue(replacement["messages"][1]["content"]
                        .startswith(compaction.NOTE))
        # 续行确实沿原 turn 完成:正文、responseRef 与 turn 终态都来自 replacement。
        attempt = records[f"attempt:{replacement_ref}:1"]
        self.assertEqual((attempt["status"], attempt["text"]),
                         ("succeeded", "continued"))
        turn_id = records["input:r2"]["turnId"]
        turn = records["turn:" + turn_id]
        self.assertEqual((turn["status"], turn.get("responseRef")),
                         ("completed", replacement_ref))
        response = cold.response(replacement_ref)
        self.assertEqual(response["text"], "continued")
        assistant = [message for message in cold.messages()["messages"]
                     if message.get("responseRef") == replacement_ref]
        self.assertEqual([message["content"] for message in assistant],
                         ["continued"])

    async def test_saved_candidate_is_adopted_without_sampling(self):
        protocol = ScriptedProtocol([REPLY, SHORT_SUMMARY, "done"])
        session = self._session(protocol)

        def crash(*_args, **_kwargs):
            """Die between the saved candidate and its adoption commit."""
            asyncio.current_task().cancel()
            raise asyncio.CancelledError

        first = await session.submit(request_id="r1", content="q1")
        self.assertEqual(await first.wait(), {"status": "completed", "output": REPLY})

        def candidate_saved(records):
            spans = [value for key, value in records.items()
                     if key.startswith("compaction:")]
            return bool(spans) and any(
                key.startswith("attempt:" + spans[0]["summary"])
                and value["status"] == "succeeded"
                for key, value in records.items())

        with mock.patch.object(compaction, "_adopt", crash):
            await session.submit(request_id="r2", content=QUESTION)
            await self._until(session, candidate_saved)
        records = session._journal.records
        source, summary = (self._span(records)[key] for key in ("source", "summary"))
        self.assertEqual(records[f"attempt:{summary}:1"]["status"], "succeeded")
        self.assertNotIn("replacement", records["compaction:" + source])
        self.assertFalse(any("replaces" in value for key, value in records.items()
                             if key.startswith("request:")))

        cold = self._session(ScriptedProtocol(["continued"]),
                             session_id=session.session_id,
                             data_dir=self._cold_copy(session))
        submission = await cold.submit(request_id="r2", content="ignored on replay")
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "continued"})

        # 已保存正文:校验后直接采用,零摘要重采样;唯一一次 provider 调用
        # 是采用的 replacement 续行。
        self.assertEqual(len(cold.protocol.requests), 1)
        self.assertTrue(cold.protocol.requests[0]["payload"]["messages"][1]
                        ["content"].startswith(compaction.NOTE))
        records = cold._journal.records
        self.assertEqual(records[f"attempt:{summary}:1"]["text"], SHORT_SUMMARY)
        self.assertNotIn(f"attempt:{summary}:2", records)
        self.assertIn("replacement", records["compaction:" + source])
        self.assertEqual(self._summaries(records), ["request:" + summary])
        replacement = records["request:"
                              + records["compaction:" + source]["replacement"]]
        self.assertEqual(replacement["replaces"], source)
        self.assertEqual(records["turn:" + records["input:r2"]["turnId"]]
                         ["status"], "completed")

    async def test_adopted_position_is_not_summarized_again(self):
        protocol = HeldDispatch([REPLY, SHORT_SUMMARY, "done"], index=2)
        session = self._session(protocol)
        await self._heavy_history(session, protocol)
        await asyncio.wait_for(protocol.started.wait(), 2)

        records = session._journal.records
        span = self._span(records)
        source, summary = span["source"], span["summary"]
        self.assertIn("replacement", span)

        cold = self._session(ScriptedProtocol(["continued"]),
                             session_id=session.session_id,
                             data_dir=self._cold_copy(session))
        submission = await cold.submit(request_id="r2", content="ignored on replay")
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "continued"})

        # 已采用:不再压缩,也不再调用摘要模型;崩溃时在途的 replacement
        # attempt 以原身份记 stop-unknown,唯一一次调用是它的下一次重发。
        self.assertEqual(len(cold.protocol.requests), 1)
        records = cold._journal.records
        self.assertEqual(len([key for key in records
                              if key.startswith("compaction:")]), 1)
        self.assertEqual(self._summaries(records), ["request:" + summary])
        self.assertEqual(records[f"attempt:{summary}:1"]["status"], "succeeded")
        self.assertEqual(records["compaction:" + source]["replacement"],
                         span["replacement"])
        replacement_ref = span["replacement"]
        self.assertEqual(records[f"attempt:{replacement_ref}:1"]["status"],
                         "failed")
        self.assertEqual(records[f"attempt:{replacement_ref}:1"]["error"]["code"],
                         "stop-unknown")
        resumed = records[f"attempt:{replacement_ref}:2"]
        self.assertEqual((resumed["number"], resumed["status"]),
                         (2, "succeeded"))
        self.assertEqual(cold.response(replacement_ref)["text"], "continued")
        self.assertEqual(records["request:" + replacement_ref]["result"]["text"],
                         "continued")

    async def test_spent_summary_attempts_settle_the_input_as_budget(self):
        protocol = HeldDispatch([REPLY, SHORT_SUMMARY, "done"], index=1)
        session = self._session(protocol)
        await self._heavy_history(session, protocol)
        await asyncio.wait_for(protocol.started.wait(), 2)
        records = session._journal.records
        span = self._span(records)
        source, summary = span["source"], span["summary"]

        cold = self._session(ScriptedProtocol([ModelError("transport")]),
                             session_id=session.session_id,
                             data_dir=self._cold_copy(session))
        submission = await cold.submit(request_id="r2", content="ignored on replay")
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "context-budget", "retryable": False})

        # 两次 attempt 用尽:不再发起第 3 次,也不采用任何候选。
        self.assertEqual(len(cold.protocol.requests), 1)
        records = cold._journal.records
        self.assertEqual(records[f"attempt:{summary}:1"]["error"]["code"],
                         "stop-unknown")
        self.assertEqual(records[f"attempt:{summary}:2"]["error"]["code"],
                         "transport")
        self.assertFalse(any(key.startswith(f"attempt:{summary}:3")
                             for key in records))
        self.assertNotIn("replacement", records["compaction:" + source])
        self.assertEqual(self._summaries(records), ["request:" + summary])

    async def test_reached_deadline_keeps_its_settlement_without_sampling(self):
        previous = time_util.clock()
        clock = FakeClock()
        time_util.use_clock(clock)
        try:
            protocol = HeldDispatch([REPLY, SHORT_SUMMARY, "done"], index=1)
            session = self._session(protocol, limits={"timeoutMs": 60000})
            await self._heavy_history(session, protocol)
            await asyncio.wait_for(protocol.started.wait(), 2)
            records = session._journal.records
            span = self._span(records)
            summary = span["summary"]
            deadline = records["input:r2"]["deadlineAt"]
            cold_dir = self._cold_copy(session)
            clock.at(deadline)

            cold = self._session(ScriptedProtocol([]), limits={"timeoutMs": 60000},
                                 session_id=session.session_id, data_dir=cold_dir)
            self.assertTrue(cold.recover())
            records = cold._journal.records
            turn = records["turn:" + records["input:r2"]["turnId"]]
            self.assertEqual((turn["status"], turn["code"]), ("failed", "deadline"))
            self.assertEqual(cold.protocol.requests, [])
            # 已提交事实不被改写:第 1 次 attempt 保持 pending,没有第 2 次。
            self.assertEqual(records[f"attempt:{summary}:1"]["status"], "pending")
            self.assertNotIn(f"attempt:{summary}:2", records)
            self.assertNotIn("replacement", records["compaction:" + span["source"]])
        finally:
            time_util.use_clock(previous)

    async def test_refused_resume_writes_nothing_and_keeps_the_interruption(self):
        protocol = HeldDispatch([REPLY, SHORT_SUMMARY, "done"], index=1)
        session = self._session(protocol)
        await self._heavy_history(session, protocol)
        await asyncio.wait_for(protocol.started.wait(), 2)
        span = self._span(session._journal.records)
        summary = span["summary"]

        cold = self._session(
            ScriptedProtocol([SHORT_SUMMARY, "continued"]),
            session_id=session.session_id,
            data_dir=self._cold_copy(session),
            authorize=lambda access: access["action"] != "execute")
        submission = await cold.submit(request_id="r2", content="ignored on replay")
        before = cold._journal.seq
        with self.assertRaises(ServiceError) as raised:
            cold.recover()
        self.assertEqual(raised.exception.code, "forbidden")
        # 拒绝:除既有收尾外零写入,输入保持中断等待下一次获准恢复。
        self.assertEqual(cold._journal.seq, before)
        self.assertEqual(cold.protocol.requests, [])
        self.assertEqual(cold._journal.records[f"attempt:{summary}:1"]["status"],
                         "pending")

        cold.authorize = lambda _access: True
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "continued"})
        self.assertEqual(len(cold.protocol.requests), 2)
        self.assertEqual(cold._journal.records[f"attempt:{summary}:2"]["status"],
                         "succeeded")

    async def test_generation_recovery_keeps_its_synchronous_finalize(self):
        session_id = str(uuid4())
        path = self.data_dir / "gen" / (session_id + ".jsonl")
        path.parent.mkdir(parents=True)
        lines = (
            {"version": 1, "seq": 1, "changes": [{"id": "session", "value": {
                "sessionId": session_id, "channel": "gen", "kind": "generation",
                "createdAt": "2026-01-01T00:00:00Z"}}]},
            {"version": 1, "seq": 2, "changes": [{"id": "input:r1", "value": {
                "requestId": "r1", "content": "hello", "status": "accepted",
                "acceptedAt": "2026-01-01T00:00:01Z"}}]},
        )
        path.write_bytes("".join(json.dumps(line, ensure_ascii=False) + "\n"
                                 for line in lines).encode("utf-8"))
        protocol = ScriptedProtocol([])
        server = make_server(self.data_dir, protocol)
        self._servers.append(server)
        session = server.create_session(channel="gen", session_id=session_id,
                                        principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="hello")
        self.assertTrue(session.recover())
        # 无 conversation 的直接请求不进摘要续做:recover 同步收尾。
        self.assertEqual(session.view()["status"], "failed")
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "result-unknown"})
        self.assertEqual(protocol.requests, [])

    async def test_recovery_spends_no_second_logical_model_call(self):
        protocol = HeldDispatch([REPLY, SHORT_SUMMARY, "done"], index=1)
        session = self._session(protocol)
        await self._heavy_history(session, protocol)
        await asyncio.wait_for(protocol.started.wait(), 2)
        span = self._span(session._journal.records)
        source, summary = span["source"], span["summary"]

        cold = self._session(ScriptedProtocol([SHORT_SUMMARY, "continued"]),
                             session_id=session.session_id,
                             data_dir=self._cold_copy(session))
        before = logical_model_calls(cold._journal.records, "r2")
        self.assertEqual(before, 2)
        submission = await cold.submit(request_id="r2", content="ignored on replay")
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "continued"})

        # 摘要重发沿用原请求、替换请求带 replaces:都不是新的逻辑模型调用。
        self.assertEqual(len(cold.protocol.requests), 2)
        records = cold._journal.records
        self.assertIn("replacement", records["compaction:" + source])
        self.assertEqual(logical_model_calls(records, "r2"), before)
        # 恢复没有冻结新的 answer 请求:同一个源请求加一个 replaces 替换。
        self.assertEqual([key for key, value in records.items()
                          if key.startswith("request:")
                          and value.get("purpose") == "answer"
                          and not value.get("replaces")
                          and value.get("owner", {}).get("submissionId") == "r2"],
                         ["request:" + source])
        replacement = records["request:"
                              + records["compaction:" + source]["replacement"]]
        self.assertEqual(replacement["replaces"], source)
        self.assertEqual(self._summaries(records), ["request:" + summary])


if __name__ == "__main__":
    unittest.main()
