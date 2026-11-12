"""Interrupted compaction continuation on a delegated child conversation.

The summary-continuation tests cover the main turn and workflow investigations.
A delegated child's position used to be handed to the existing subtree
settlement, so a child whose round was compacting ended as ``result-unknown``
even though its replacement had already been adopted. These tests cover the
child carrier's own continuation: the replacement is dispatched on the
original child conversation and turn, the child keeps its own terminal and
candidate, and the parent's suspended observe wait wakes on that committed
status. Scripted lanes and prompt routing are local because the child needs a
window small enough to compact on its fourth round; the tool, channel and
provider shapes come from the compaction and delegation fixtures.
"""

import asyncio
import copy
import json
import re
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (create_agent_server, define_interactive_channel,
                           define_tool)
from solaris_agent.core.context.compaction import SUMMARY_INSTRUCTIONS
from solaris_agent.core.execution import compaction
from solaris_agent.core.execution.tree_quota import logical_model_calls

from .fakes import PRINCIPAL
from .test_compaction_trigger import SHORT_SUMMARY, TOOL_TEXT
from .test_delegation import text_result, tool_result
from .test_workflow import FETCH_SCHEMA

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
PARENT_MARKER = "Chat briefly."
PROBE_MARKER = "Probe deeply."
AUDIT_MARKER = "Audit the second path."
DELEGATION = {"maxGeneration": 1, "maxChildren": 4,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": PROBE_MARKER,
                                    "tools": ["fetch"], "end": END_SCHEMA},
                          "audit": {"model": "prov/text",
                                    "instructions": AUDIT_MARKER,
                                    "end": END_SCHEMA}}}
# 输入预算 5800 token:child 的第四个轮次超出窗口,进入它自己的一次压缩。
PROVIDER = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "contextTokens": 6000, "maxOutputTokens": 200}],
}
END = tool_result(("end", '{"answer": "ok"}'))
RESUMED = tool_result(("end", '{"answer": "resumed"}'))
FETCH = [tool_result(("fetch", json.dumps({"q": str(index)})))
         for index in range(3)]
CONVERSATION_ID = re.compile(r'"conversationId": "([0-9a-f-]{36})"')


class Lane:
    """One prompt lane's scripted dispatches, with an optional per-dispatch hold.

    An item is either a full result event, a plain text, or a
    ``(gate, result)`` pair whose stream is held until that gate is set —
    the in-flight send a crash leaves behind.
    """

    def __init__(self, results):
        self.results = list(results)
        self.streams = 0

    def stream(self, request):
        self.streams += 1
        item = self.results.pop(0)
        gate, result = item if isinstance(item, tuple) else (None, item)
        if callable(result):
            result = result(request)
        return self._stream(gate, result)

    async def _stream(self, gate, result):
        if gate is not None:
            await gate.wait()
        if isinstance(result, dict):
            yield dict(result)
        else:
            yield {"type": "result", "text": result, "stop": "stop"}


def create_pair():
    """One batch creating a (probe) and b (audit) in the same parent turn."""
    return tool_result(
        ("conversation_create",
         json.dumps({"key": "a", "target": "probe", "material": "probe"})),
        ("conversation_create",
         json.dumps({"key": "b", "target": "audit", "material": "audit"})))


def observe_created(index, wait=True):
    """Observe the index-th created child id read from the caller's receipts."""
    def build(request):
        ids = [CONVERSATION_ID.search(message.get("content", "")).group(1)
               for message in request["payload"]["messages"]
               if message.get("role") == "tool"
               and CONVERSATION_ID.search(message.get("content", ""))]
        return tool_result(("conversation_observe",
                            json.dumps({"conversationIds": [ids[index]],
                                        "wait": wait})))
    return build


class PromptProtocol:
    """Route each dispatch to the lane its system prompt names.

    The main turn, the delegated children and the compaction summary each
    carry a fixed first message, so one protocol double can serve a whole
    tree while keeping every conversation's script separate.
    """

    def __init__(self, lanes, summary):
        self.lanes = lanes
        self.summary = summary
        self.requests = []

    def stream(self, request):
        self.requests.append(request)
        prompt = request["payload"]["messages"][0]["content"]
        if prompt == SUMMARY_INSTRUCTIONS:
            return self.summary.stream(request)
        for marker, lane in self.lanes.items():
            if marker in prompt:
                return lane.stream(request)
        raise AssertionError("unknown conversation prompt: " + prompt[:40])


class ChildSummaryContinuationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-child-cont-")
        self.data_dir = Path(self._temp.name)
        self._servers = []
        self._copies = []

    async def asyncTearDown(self):
        for server in self._servers:
            await server.close()
        for directory in self._copies:
            shutil.rmtree(directory, ignore_errors=True)
        self._temp.cleanup()

    def _server(self, data_dir, protocol):
        """Assemble one server over the delegating channel and the fetch tool."""
        executed = []

        def fetch(context):
            executed.append(context["callRef"])
            return TOOL_TEXT

        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, tools=["fetch"], delegation=DELEGATION)
        server = create_agent_server(
            data_dir=data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol,
            registered_tools=[define_tool(name="fetch",
                                          description="Fetch material.",
                                          parameters=FETCH_SCHEMA,
                                          execute=fetch)])
        self._servers.append(server)
        return server, executed

    async def _close(self, server) -> None:
        self._servers.remove(server)
        await server.close()

    def _cold_copy(self, session) -> Path:
        """Freeze this session's on-disk journal into a volume of its own."""
        directory = Path(tempfile.mkdtemp(prefix="solaris-child-cold-"))
        self._copies.append(directory)
        source = self.data_dir / "chat" / (session.session_id + ".jsonl")
        target = directory / "chat" / source.name
        target.parent.mkdir(parents=True)
        target.write_bytes(source.read_bytes())
        artifacts = source.with_name(source.stem + ".artifacts")
        if artifacts.is_dir():
            shutil.copytree(artifacts,
                            target.with_name(target.stem + ".artifacts"))
        return directory

    def _rows(self, directory, session_id):
        """The committed journal rows of one session in one volume."""
        path = Path(directory) / "chat" / (session_id + ".jsonl")
        return [json.loads(line)
                for line in path.read_text(encoding="utf-8").splitlines()]

    def _commits(self, directory, session_id, identifier) -> int:
        """How many committed rows carry one record id."""
        return sum(1 for row in self._rows(directory, session_id)
                   for change in row["changes"] if change["id"] == identifier)

    @staticmethod
    def _child_answers(records, child_key) -> set:
        """This child's own logical answer requests: replacements do not count."""
        return {key for key, value in records.items()
                if key.startswith("request:")
                and value.get("purpose") == "answer"
                and value.get("owner", {}).get("conversationKey") == child_key
                and not value.get("replaces")}

    @staticmethod
    def _eventually(predicate, timeout=3.0):
        async def wait():
            loop = asyncio.get_running_loop()
            deadline = loop.time() + timeout
            while loop.time() < deadline:
                if predicate():
                    return
                await asyncio.sleep(0.01)
            raise AssertionError("condition not reached")
        return wait()

    @staticmethod
    def _child(records, name):
        """One child conversation's journal id and latest record, by key."""
        for key, value in records.items():
            if key.startswith("conversation:child:") \
                    and value.get("delegationKey") == name:
                return key, value
        raise AssertionError("child not created: " + name)

    @staticmethod
    def _span(records):
        """The single committed compaction record of one tree."""
        [span] = [value for key, value in records.items()
                  if key.startswith("compaction:")]
        return span

    @classmethod
    def _compacting(cls, records) -> bool:
        """The crash position: one compaction open, the audit child finished."""
        if not any(key.startswith("compaction:") for key in records):
            return False
        _, audit = cls._child(records, "b")
        return audit.get("status") == "completed"

    @classmethod
    def _candidate_saved(cls, records) -> bool:
        """The crash position: the summary candidate is saved, nothing adopted."""
        spans = [value for key, value in records.items()
                 if key.startswith("compaction:")]
        if len(spans) != 1 or "replacement" in spans[0]:
            return False
        return any(key.startswith("attempt:" + spans[0]["summary"])
                   and value.get("status") == "succeeded"
                   for key, value in records.items())

    async def _crash(self, protocol, predicate):
        """Drive one tree to the crash position and freeze its journal."""
        server, executed = self._server(self.data_dir, protocol)
        session = server.create_session(channel="chat",
                                        session_id=str(uuid4()),
                                        principal=PRINCIPAL)
        await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: predicate(session._journal.records))
        frozen = copy.deepcopy(session._journal.records)
        volume = self._cold_copy(session)
        await self._close(server)
        return session.session_id, frozen, volume, executed

    async def _restored(self, volume, session_id, protocol):
        """Reopen one frozen volume and drive its recovery."""
        server, executed = self._server(volume, protocol)
        session = server.create_session(channel="chat", session_id=session_id,
                                        principal=PRINCIPAL)
        self.assertTrue(session.recover())
        submission = await session.submit(request_id="r1",
                                          content="ignored on replay")
        return session, submission, executed

    async def test_inflight_child_summary_continues_on_the_child_conversation(self):
        """The replacement drives the child's own conversation and turn."""
        gate = asyncio.Event()
        session_id, frozen, volume, _ = await self._crash(
            PromptProtocol({PARENT_MARKER: Lane([create_pair(),
                                                 observe_created(0)]),
                            PROBE_MARKER: Lane(FETCH),
                            AUDIT_MARKER: Lane([END])},
                           summary=Lane([(gate, SHORT_SUMMARY)])),
            self._compacting)
        span = self._span(frozen)
        child_key, child = self._child(frozen, "a")
        before_calls = logical_model_calls(frozen, "r1")
        before_answers = self._child_answers(frozen, child_key)

        parent = Lane([text_result("parent done")])
        probe = Lane([RESUMED])
        summary = Lane([SHORT_SUMMARY])
        restored, submission, executed = await self._restored(
            volume, session_id,
            PromptProtocol({PARENT_MARKER: parent, PROBE_MARKER: probe,
                            AUDIT_MARKER: Lane([])},
                           summary=summary))
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "parent done"})

        records = restored._journal.records
        source, summary_ref = span["source"], span["summary"]
        replacement_ref = records["compaction:" + source]["replacement"]
        replacement = records["request:" + replacement_ref]
        self.assertEqual(replacement["replaces"], source)
        self.assertTrue(replacement["compactionAttempted"])
        self.assertEqual(replacement["owner"]["conversationKey"], child_key)
        # 同一个 conversation/turn:child 以 replacement 的 end 候选完成。
        _, resumed_child = self._child(records, "a")
        self.assertEqual((resumed_child["conversationId"],
                          resumed_child["turnId"], resumed_child["status"]),
                         (child["conversationId"], child["turnId"], "completed"))
        self.assertEqual(resumed_child["candidate"], {"answer": "resumed"})
        self.assertEqual(records["turn:" + child["turnId"]]["status"],
                         "completed")
        # replacement 就是 child 那份 assistant 记录的来源。
        paired = [value for key, value in records.items()
                  if key.startswith("message:" + child["conversationId"] + ":")
                  and value.get("responseRef") == replacement_ref]
        self.assertEqual(len(paired), 1)
        self.assertEqual([call["name"] for call in paired[0]["toolCalls"]],
                         ["end"])
        # 摘要只沿原请求续做一次:第 1 次 stop-unknown,第 2 次成功,没有第 3 次。
        self.assertEqual(records[f"attempt:{summary_ref}:1"]["status"], "failed")
        self.assertEqual(records[f"attempt:{summary_ref}:1"]["error"]["code"],
                         "stop-unknown")
        self.assertEqual(records[f"attempt:{summary_ref}:2"]["status"],
                         "succeeded")
        self.assertNotIn(f"attempt:{summary_ref}:3", records)
        self.assertEqual([key for key in records if key.startswith("compaction:")],
                         ["compaction:" + source])
        # 冷开的两次派发就是摘要重发与 replacement 本身,父 turn 走自己的一轮。
        self.assertEqual((summary.streams, probe.streams, parent.streams),
                         (1, 1, 1))
        self.assertEqual(executed, [])
        # 父 observe 被唤醒并通过回执看到 child completed。
        receipts = [json.loads(message["content"])
                    for message in restored.messages()["messages"]
                    if message.get("name") == "conversation_observe"
                    and child["conversationId"] in message.get("content", "")]
        self.assertEqual(len(receipts), 1)
        self.assertEqual(receipts[0]["reason"], "completed")
        self.assertEqual([item["status"] for item in receipts[0]["items"]],
                         ["completed"])
        # 不新增 child 的逻辑 answer 调用;replacement 带 replaces 不计,父的一轮是它自己的。
        self.assertEqual(self._child_answers(records, child_key), before_answers)
        self.assertEqual(logical_model_calls(records, "r1"), before_calls + 1)
        self.assertFalse(restored.recover())

    async def test_saved_child_candidate_is_adopted_without_sampling(self):
        """A candidate the crash saved is adopted, then the child continues."""
        def crash(*_args, **_kwargs):
            asyncio.current_task().cancel()
            raise asyncio.CancelledError

        with mock.patch.object(compaction, "_adopt", crash):
            session_id, frozen, volume, _ = await self._crash(
                PromptProtocol({PARENT_MARKER: Lane([create_pair(),
                                                     observe_created(0)]),
                                PROBE_MARKER: Lane(FETCH),
                                AUDIT_MARKER: Lane([END])},
                               summary=Lane([SHORT_SUMMARY])),
                self._candidate_saved)
        span = self._span(frozen)
        self.assertNotIn("replacement", span)

        parent = Lane([text_result("parent done")])
        probe = Lane([RESUMED])
        summary = Lane([])
        restored, submission, _ = await self._restored(
            volume, session_id,
            PromptProtocol({PARENT_MARKER: parent, PROBE_MARKER: probe,
                            AUDIT_MARKER: Lane([])},
                           summary=summary))
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "parent done"})

        records = restored._journal.records
        source, summary_ref = span["source"], span["summary"]
        # 已保存候选直接采用:零摘要重采样,唯一一次 child 派发是 replacement。
        self.assertEqual(summary.streams, 0)
        self.assertEqual(probe.streams, 1)
        self.assertEqual(records[f"attempt:{summary_ref}:1"]["status"],
                         "succeeded")
        self.assertEqual(records[f"attempt:{summary_ref}:1"]["text"],
                         SHORT_SUMMARY)
        self.assertNotIn(f"attempt:{summary_ref}:2", records)
        self.assertIn("replacement", records["compaction:" + source])
        self.assertEqual(records["request:"
                                 + records["compaction:" + source]["replacement"]]
                         ["replaces"], source)
        _, after = self._child(records, "a")
        self.assertEqual(after["status"], "completed")
        self.assertEqual(after["candidate"], {"answer": "resumed"})

    async def test_the_child_terminal_and_a_completed_sibling_are_not_rewritten(self):
        """Only the child holding the position is driven; a sibling keeps its facts."""
        gate = asyncio.Event()
        session_id, frozen, volume, _ = await self._crash(
            PromptProtocol({PARENT_MARKER: Lane([create_pair(),
                                                 observe_created(0)]),
                            PROBE_MARKER: Lane(FETCH),
                            AUDIT_MARKER: Lane([END])},
                           summary=Lane([(gate, SHORT_SUMMARY)])),
            self._compacting)
        audit_key, audit = self._child(frozen, "b")
        self.assertEqual(audit["status"], "completed")
        audit_turn = "turn:" + audit["turnId"]
        before_records = {key: frozen[key] for key in (audit_key, audit_turn)}
        before_commits = self._commits(volume, session_id, audit_key)
        probe_key, _ = self._child(frozen, "a")

        restored, submission, _ = await self._restored(
            volume, session_id,
            PromptProtocol({PARENT_MARKER: Lane([text_result("parent done")]),
                            PROBE_MARKER: Lane([RESUMED]),
                            AUDIT_MARKER: Lane([])},
                           summary=Lane([SHORT_SUMMARY])))
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "parent done"})

        records = restored._journal.records
        # 兄弟的终态、候选与写入次数都不变:收束只作用于仍缺终点的位置。
        self.assertEqual({key: records[key] for key in before_records},
                         before_records)
        self.assertEqual(self._commits(volume, session_id, audit_key),
                         before_commits)
        # child 自己的终态只由 replacement 这一条完成写过一次,重复恢复不再写。
        completed = [row for row in self._rows(volume, session_id)
                     if any(change["id"] == probe_key
                            and change["value"].get("status") == "completed"
                            for change in row["changes"])]
        self.assertEqual(len(completed), 1)
        self.assertEqual(records[probe_key]["candidate"], {"answer": "resumed"})
        written = self._commits(volume, session_id, probe_key)
        self.assertFalse(restored.recover())
        self.assertEqual(self._commits(volume, session_id, probe_key), written)


if __name__ == "__main__":
    unittest.main()
