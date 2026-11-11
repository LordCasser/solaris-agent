"""A deferred investigation completion keeps the internal message it claimed.

An investigation that finishes while a deliverable internal message is still
pending defers its completion: ``wait_graph.ready_to_finish`` claims the
message into the investigation history and the next round judges it. The end
receipt was staged before that claim, so it must be committed against the
conversation's current count — committing the count it saw when it was staged
overwrites the claimed message while the inbox still records it as consumed.

These tests drive the real entries: the workflow channel's ``investigate``,
the investigation's own completion gate, ``message.consume`` at the batch
boundary and the durable journal read back. Scripted lanes come from
``test_delegation`` and the investigation fixture mirrors
``test_completion_material_auth``; the source-carrying tool and
``send_to_parent`` come from ``test_send_material_sources``.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import create_agent_server, define_workflow_channel

from .fakes import PRINCIPAL, PROVIDER
from .test_completion_material_auth import (DEEP_MARKER, DELEGATION, END_SCHEMA,
                                            INVESTIGATION_MARKER, create_deep)
from .test_delegation import Lane, RouterProtocol, tool_result
from .test_send_material_sources import query_call, query_tool, send_to_parent

END = tool_result(("end", '{"answer": "ok"}'))
INTERNAL = "Internal message from conversation"


class InvestigationDeferredMessageTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(
            prefix="solaris-deferred-investigation-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _session(self, advance, protocol):
        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda _content: {},
            advance=advance,
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": INVESTIGATION_MARKER,
                "tools": ["query"], "end": END_SCHEMA}}},
            delegation=DELEGATION)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "test-secret",
            protocol=protocol, registered_tools=[query_tool()])
        return self.server.create_session(channel="flow",
                                          session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _journal(self, session):
        path = (self.data_dir / session.channel.name
                / (session.session_id + ".jsonl"))
        return [json.loads(line) for line in path.read_text(encoding="utf-8")
                .splitlines()]

    def _records(self, session, prefix):
        latest = {}
        for row in self._journal(session):
            for change in row["changes"]:
                if change["id"].startswith(prefix):
                    latest[change["id"]] = change["value"]
        return latest

    def _values(self, session, prefix):
        """Every committed value under one prefix, in commit order."""
        return [change["value"] for row in self._journal(session)
                for change in row["changes"]
                if change["id"].startswith(prefix)]

    def _counts(self, session, record):
        """Every committed message count of one conversation, in batch order."""
        return [value["messageCount"] for value in self._values(session, record["key"])]

    def _history(self, session, record):
        """The investigation's committed physical messages, in index order."""
        prefix = "message:" + record["conversationId"] + ":"
        return sorted(self._records(session, prefix).values(),
                      key=lambda item: item["index"])

    def _record(self, session):
        """The one committed record of the investigation under stable key K1."""
        records = self._records(session, "conversation:investigation:")
        if list(records) != ["conversation:investigation:K1"]:
            raise AssertionError("expected exactly one investigation record")
        return records["conversation:investigation:K1"]

    @staticmethod
    def _batch(rows, predicate):
        """The index of the one committed batch holding a matching change."""
        found = [index for index, row in enumerate(rows)
                 if any(predicate(change) for change in row["changes"])]
        if len(found) != 1:
            raise AssertionError("expected exactly one matching batch")
        return found[0]

    @staticmethod
    def _deliveries(session):
        return [item["delivery"] for item in session._inbox.values()]

    @staticmethod
    def _internal(history):
        return [entry for entry in history
                if entry.get("role") == "user"
                and INTERNAL in str(entry.get("content", ""))]

    @staticmethod
    def _end_receipts(history):
        return [entry for entry in history
                if entry.get("role") == "tool" and entry.get("name") == "end"]

    @staticmethod
    def _end_declarations(history):
        return [call for entry in history
                if entry.get("role") == "assistant"
                for call in entry.get("toolCalls", ())
                if call["name"] == "end"]

    @staticmethod
    async def _eventually(predicate, timeout=3.0):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.01)
        raise AssertionError("condition not reached")

    async def _deferred(self, advance):
        """One investigation whose child sends it material during its end round."""
        gate = asyncio.Event()
        investigation = Lane([create_deep("g"), (gate, END), END])
        child = Lane([query_call(), send_to_parent("relay me"), END])
        protocol = RouterProtocol({INVESTIGATION_MARKER: investigation,
                                   DEEP_MARKER: child})
        session = self._session(advance, protocol)
        submission = await session.submit(request_id="r1", content="{}")
        await self._eventually(lambda: self._records(session, "inbox:"))
        return session, submission, gate, protocol

    async def test_a_deferred_investigation_end_keeps_the_message_it_claimed(self):
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("K1", "probe", "material"))

        session, submission, gate, protocol = await self._deferred(advance)
        # 消息在调查的模型轮内接纳:此刻只 pending,尚未进入历史
        self.assertEqual(self._deliveries(session), ["pending"])
        self.assertEqual(
            self._internal(self._history(session, self._record(session))), [])
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": {"answer": "ok"}})
        record = self._record(session)
        history = self._history(session, record)
        # 消费消息与推迟的 end 回执都在调查历史里,index 连续且不冲突
        self.assertEqual([entry["index"] for entry in history],
                         list(range(len(history))))
        internal = self._internal(history)
        self.assertEqual(len(internal), 1, "the claimed message is not lost")
        self.assertEqual(internal[0]["sources"], ["doc:a"])
        self.assertEqual(record["messageCount"], len(history))
        # 推迟的 end 回执落在被 claim 的消息之后,而不是覆盖它
        receipts = self._end_receipts(history)
        self.assertEqual(len(receipts), 2)
        self.assertEqual(receipts[0]["index"], internal[0]["index"] + 1)
        self.assertEqual(receipts[-1]["index"], record["messageCount"] - 1)
        self.assertEqual(self._deliveries(session), ["consumed"])
        # 两个 end 声明各配恰一条回执,且都落在自己的成功 call 记录上
        declared = self._end_declarations(history)
        self.assertEqual(sorted(call["callRef"] for call in declared),
                         sorted(entry["callRef"] for entry in receipts))
        calls = self._records(session, "call:")
        for call in declared:
            self.assertEqual(calls["call:" + call["callRef"]]["status"],
                             "succeeded")
        # 每次提交恰推进一格:consume 与推迟回执各算一次,没有回退或跳号
        counts = self._counts(session, record)
        self.assertEqual(counts, list(range(2, record["messageCount"] + 1)))
        # message 键各写一次:推迟回执没有重写 consume 已提交的那一格
        prefix = "message:" + record["conversationId"] + ":"
        ids = [change["id"] for row in self._journal(session)
               for change in row["changes"] if change["id"].startswith(prefix)]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(len(ids), record["messageCount"])
        # 批次顺序:consume 的消息批在前,推迟的 end 回执紧接在后
        rows = self._journal(session)
        inbox = self._records(session, "inbox:")
        self.assertEqual([item["delivery"] for item in inbox.values()],
                         ["consumed"])
        message_id = next(iter(inbox))
        claimed = self._batch(rows, lambda change: (
            change["id"] == message_id
            and change["value"]["delivery"] == "consumed"))
        retained = self._batch(rows, lambda change: (
            change["id"] == "call:" + declared[0]["callRef"]
            and change["value"]["status"] == "succeeded"))
        self.assertEqual(retained, claimed + 1)
        claimed_ids = [change["id"] for change in rows[claimed]["changes"]]
        retained_ids = [change["id"] for change in rows[retained]["changes"]]
        self.assertIn(prefix + str(internal[0]["index"]), claimed_ids)
        self.assertNotIn(prefix + str(internal[0]["index"]), retained_ids)
        self.assertIn(prefix + str(internal[0]["index"] + 1), retained_ids)
        # 下一轮带着已消费消息与推迟回执继续,并以第二个 end 正常完成
        requests = [request for request in protocol.requests
                    if INVESTIGATION_MARKER in
                    request["payload"]["messages"][0]["content"]]
        self.assertEqual(len(requests), 3)
        after = requests[-1]["payload"]["messages"]
        self.assertEqual(len(self._internal(after)), 1)
        self.assertEqual([entry.get("name") for entry in after
                          if entry.get("role") == "tool"],
                         ["conversation_create", "end"])

    async def test_a_deferred_investigation_still_saves_and_finishes(self):
        async def advance(_state, ctx):
            candidate = await ctx.investigate("K1", "probe", "material")
            ctx.save({"candidate": candidate})
            ctx.finish(candidate)

        session, submission, gate, protocol = await self._deferred(advance)
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": {"answer": "ok"}})
        # 完成调查的修订先落盘,随后的 save 另起一版并保留该完成事实
        revisions = self._values(session, "workflow")
        self.assertEqual(revisions[-3]["investigations"]["K1"]["status"], "active")
        completed = revisions[-2]["investigations"]["K1"]
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(completed["candidate"], {"answer": "ok"})
        final = revisions[-1]
        self.assertEqual(final["investigations"]["K1"], completed)
        self.assertEqual(final["saved"], {"1": {"candidate": {"answer": "ok"}}})
        self.assertEqual(final["state"], {})
        self.assertEqual(session.view()["status"], "completed")
        # 推迟只多一轮:调查共三轮,随后正常收束
        requests = [request for request in protocol.requests
                    if INVESTIGATION_MARKER in
                    request["payload"]["messages"][0]["content"]]
        self.assertEqual(len(requests), 3)

    async def test_a_plain_investigation_end_keeps_the_ordinary_history(self):
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("K1", "probe", "material"))

        protocol = RouterProtocol({INVESTIGATION_MARKER: Lane([END])})
        session = self._session(advance, protocol)
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": {"answer": "ok"}})
        record = self._record(session)
        history = self._history(session, record)
        self.assertEqual([entry["role"] for entry in history],
                         ["system", "user", "assistant", "tool"])
        self.assertEqual([entry["index"] for entry in history], [0, 1, 2, 3])
        self.assertEqual(record["messageCount"], 4)
        self.assertEqual(self._internal(history), [])
        self.assertEqual(self._deliveries(session), [])
        entry = self._values(session, "workflow")[-1]["investigations"]["K1"]
        self.assertEqual((entry["status"], entry["candidate"]),
                         ("completed", {"answer": "ok"}))
        self.assertEqual(protocol.calls, 1)


if __name__ == "__main__":
    unittest.main()
