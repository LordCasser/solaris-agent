"""Child recovery edges: an unavailable gate and an unfinished subtree.

Two positions a delegated child can leave behind:

- The child's own completion gate finds the receiver's current read of an
  accepted message unavailable. That is not the child's terminal: the end
  receipt stays paired, the message stays pending, the child keeps working,
  and the input that admitted the child takes the existing blocked
  checkpoint. An allowed ``recover()`` drives the same child conversation and
  turn again, which consumes the message exactly once at its boundary and
  finishes normally. A decided refusal still fails the child locally and
  marks the message unprocessed.

- A child whose summary was in flight when the process stopped can still own
  a working descendant. Continuing that child re-runs the existing restart
  settlement on its subtree first, so every working descendant is either
  re-driven from its admitted wait or closed as ``result-unknown``: the join
  the child performs at its end can then finish instead of waiting for a
  descendant nobody drives. The child keeps its conversation, turn and
  adopted replacement, samples no saved summary candidate again, spends no
  new logical answer call, and the parent's observe wakes on its committed
  terminal.

Scripted lanes, protocol doubles and tool shapes come from the delegation,
compaction and material-source fixtures; nothing in them is changed here.
"""

import asyncio
import copy
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (create_agent_server, define_interactive_channel,
                           define_tool, define_workflow_channel)
from solaris_agent.core.conversation.delegation import child as delegation_child
from solaris_agent.core.execution.tree_quota import logical_model_calls

from .fakes import PRINCIPAL
from .test_compaction_trigger import TOOL_TEXT
from .test_completion_material_auth import create_deep
from .test_delegation import (Lane, RouterProtocol, create_call, observe_child,
                              text_result, tool_result)
from .test_send_material_sources import (Authority, query_call, query_tool,
                                         send_to_parent)
from .test_summary_continuation_child import (END, FETCH, PROVIDER, RESUMED,
                                              SHORT_SUMMARY, PromptProtocol,
                                              observe_created)
from .test_workflow import FETCH_SCHEMA

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
PARENT_MARKER = "Chat briefly."
INVESTIGATION_MARKER = "Investigate one path."
PROBE_MARKER = "Probe deeply."
DEEP_MARKER = "Deep child path."
DEEPER_MARKER = "Deepest child path."
AUDIT_MARKER = "Audit the second path."
INTERNAL = "Internal message from conversation"
ANSWER = {"answer": "ok"}
RESUMED_ANSWER = {"answer": "resumed"}
DELEGATION = {"maxGeneration": 3, "maxChildren": 4,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": PROBE_MARKER,
                                    "tools": ["fetch"], "end": END_SCHEMA},
                          "deep": {"model": "prov/text",
                                   "instructions": DEEP_MARKER,
                                   "tools": ["query"], "end": END_SCHEMA},
                          "deeper": {"model": "prov/text",
                                     "instructions": DEEPER_MARKER,
                                     "tools": ["query"], "end": END_SCHEMA},
                          "audit": {"model": "prov/text",
                                    "instructions": AUDIT_MARKER,
                                    "end": END_SCHEMA}}}
RESUMED_END = tool_result(("end", json.dumps(RESUMED_ANSWER)))


def create_pair():
    """One batch creating a (probe) and b (audit) in the same parent turn."""
    return tool_result(
        ("conversation_create",
         json.dumps({"key": "a", "target": "probe", "material": "probe"})),
        ("conversation_create",
         json.dumps({"key": "b", "target": "audit", "material": "audit"})))


def fetch_tool():
    """One plain context-growing tool with no material sources."""
    return define_tool(name="fetch", description="Fetch material.",
                       parameters=FETCH_SCHEMA,
                       execute=lambda _context: TOOL_TEXT)


def create_deeper(key):
    """A scripted create of one great-grandchild under ``deeper``."""
    return tool_result(("conversation_create",
                        json.dumps({"key": key, "target": "deeper",
                                    "material": "dig"})))


class ChildRecoveryEdgeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-child-edges-")
        self.data_dir = Path(self._temp.name)
        self._servers = []
        self._copies = []
        self.authority = Authority()

    async def asyncTearDown(self):
        for server in self._servers:
            await server.close()
        for directory in self._copies:
            shutil.rmtree(directory, ignore_errors=True)
        self._temp.cleanup()

    def _server(self, data_dir, protocol):
        """One server over the delegating channel and its two user tools."""
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, tools=["query", "fetch"],
            delegation=DELEGATION)
        server = create_agent_server(
            data_dir=data_dir, channels=[channel], providers=[PROVIDER],
            authorize=self.authority,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol,
            registered_tools=[query_tool(), fetch_tool()])
        self._servers.append(server)
        return server

    async def _workflow_session(self, advance, protocol):
        """One workflow session whose investigation delegates a child."""
        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda _content: {},
            advance=advance,
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": INVESTIGATION_MARKER,
                "tools": ["query"], "end": END_SCHEMA}}},
            delegation=DELEGATION)
        server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=self.authority,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol,
            registered_tools=[query_tool(), fetch_tool()])
        self._servers.append(server)
        return server.create_session(channel="flow",
                                     session_id=str(uuid4()),
                                     principal=PRINCIPAL)

    async def _close(self, server) -> None:
        self._servers.remove(server)
        await server.close()

    @staticmethod
    def _records(session, prefix) -> dict:
        """The latest committed value of every record under one id prefix."""
        return {key: value for key, value in session._journal.records.items()
                if key.startswith(prefix)}

    @staticmethod
    def _deliveries(session) -> list:
        return [item["delivery"]
                for item in sorted(session._inbox.values(),
                                   key=lambda item: item["messageId"])]

    @staticmethod
    def _internal(carrier) -> list:
        return [entry for entry in carrier._history()
                if INTERNAL in str(entry.get("content", ""))]

    @staticmethod
    def _child(session, name):
        """One child conversation's carrier, by its delegation key."""
        for carrier in session._children.values():
            if carrier.conversation.get("delegationKey") == name:
                return carrier
        raise AssertionError("child not created: " + name)

    @staticmethod
    def _committed(records, name):
        """One child conversation's journal key and latest record, by key."""
        for key, value in records.items():
            if key.startswith("conversation:child:") \
                    and value.get("delegationKey") == name:
                return key, value
        raise AssertionError("child not created: " + name)

    @staticmethod
    async def _eventually(predicate, timeout=3.0):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.01)
        raise AssertionError("condition not reached")

    async def _receiver_with_a_message(self, tail):
        """A child that receives one send from its own child, then ends."""
        gate = asyncio.Event()
        parent = Lane([create_call("a"), observe_child(), text_result("done")])
        child = Lane([create_deep("g"), (gate, END), *tail])
        grandchild = Lane([query_call(), send_to_parent("relay me"), END])
        server = self._server(
            self.data_dir, RouterProtocol({PARENT_MARKER: parent,
                                           PROBE_MARKER: child,
                                           DEEP_MARKER: grandchild}))
        session = server.create_session(channel="chat",
                                        session_id=str(uuid4()),
                                        principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: self._records(session, "inbox:"))
        return session, submission, gate

    async def test_an_unconfirmed_child_gate_blocks_the_owning_input(self):
        """Unknown keeps the child working and the message pending."""
        session, submission, gate = await self._receiver_with_a_message(
            [RESUMED_END])
        receiver = self._child(session, "a")
        self.authority.lose("doc:a")
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "blocked",
                          "code": "authorization-unavailable"})
        # 不终结也不丢弃:child 仍 working,消息仍 pending,历史零内部消息
        records = self._records(session, "conversation:child:")
        self.assertEqual(records[receiver.key]["status"], "working")
        self.assertEqual(self._deliveries(session), ["pending"])
        self.assertEqual(self._internal(receiver), [])
        # 获准恢复:同一 child conversation/turn 重新驱动,边界消费恰一次后完成
        self.authority.unavailable.clear()
        self.assertTrue(session.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "completed", "output": "done"})
        records = self._records(session, "conversation:child:")
        self.assertEqual(records[receiver.key]["status"], "completed")
        self.assertEqual(records[receiver.key]["candidate"], RESUMED_ANSWER)
        turn = session._journal.records["turn:" + receiver.turn_id]
        self.assertEqual(turn["status"], "completed")
        self.assertEqual(self._deliveries(session), ["consumed"])
        internal = self._internal(receiver)
        self.assertEqual(len(internal), 1)
        self.assertEqual(internal[0]["sources"], ["doc:a"])

    async def test_a_refused_child_gate_still_fails_the_child(self):
        """A decided refusal is this child's own failure, not a checkpoint."""
        session, submission, gate = await self._receiver_with_a_message([END])
        receiver = self._child(session, "a")
        self.authority.deny("doc:a")
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "completed", "output": "done"})
        records = self._records(session, "conversation:child:")
        self.assertEqual((records[receiver.key]["status"],
                          records[receiver.key]["code"]),
                         ("failed", "conversation-forbidden"))
        self.assertEqual(self._deliveries(session), ["discarded"])
        self.assertEqual(self._internal(receiver), [])

    async def test_a_restart_settlement_leaves_a_live_sibling_alone(self):
        """A child that still owns a live driver is not a restart position."""
        gate = asyncio.Event()
        hold = asyncio.Event()
        parent = Lane([create_pair(), observe_created(0),
                       text_result("done")])
        child = Lane([create_deep("g"), (gate, END), END])
        sibling = Lane([(hold, END)])
        grandchild = Lane([query_call(), send_to_parent("relay me"), END])
        server = self._server(
            self.data_dir, RouterProtocol({PARENT_MARKER: parent,
                                           PROBE_MARKER: child,
                                           AUDIT_MARKER: sibling,
                                           DEEP_MARKER: grandchild}))
        session = server.create_session(channel="chat",
                                        session_id=str(uuid4()),
                                        principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: self._records(session, "inbox:"))
        self.authority.lose("doc:a")
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "blocked",
                          "code": "authorization-unavailable"})
        peer = self._child(session, "b")
        before = peer.task
        self.assertEqual(peer.conversation["status"], "working")
        delegation_child.resume_after_restart(
            session, session._inputs["r1"]["turnId"])
        # 仍在采样的兄弟保住自己的驱动与记录:重启收束既不关闭它,
        # 也不在它旁边另起一条驱动。
        self.assertIs(self._child(session, "b").task, before)
        self.assertEqual(self._child(session, "b").conversation["status"],
                         "working")

    async def test_a_workflow_parent_holds_the_checkpoint_for_its_child(self):
        """The admitting workflow input blocks; its child keeps its message."""
        gate = asyncio.Event()

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("K1", "probe", "material"))

        investigation = Lane([create_deep("g"), END])
        child = Lane([create_deeper("h"), (gate, END), END])
        grandchild = Lane([query_call(), send_to_parent("relay me"), END])
        session = await self._workflow_session(
            advance, RouterProtocol({INVESTIGATION_MARKER: investigation,
                                     DEEP_MARKER: child,
                                     DEEPER_MARKER: grandchild}))
        submission = await session.submit(request_id="r1", content="{}")
        await self._eventually(lambda: self._records(session, "inbox:"))
        receiver = self._child(session, "g")
        self.authority.lose("doc:a")
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "blocked",
                          "code": "authorization-unavailable"})
        # 调查保持 active、child 仍 working、消息仍 pending:同一个检查点。
        self.assertEqual(session._workflow["investigations"]["K1"]["status"],
                         "active")
        self.assertEqual(receiver.conversation["status"], "working")
        self.assertEqual(self._deliveries(session), ["pending"])
        self.assertEqual(self._internal(receiver), [])
        self.authority.unavailable.clear()
        self.assertTrue(session.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "completed", "output": ANSWER})
        self.assertEqual(self._child(session, "g").conversation["status"],
                         "completed")
        self.assertEqual(self._deliveries(session), ["consumed"])
        self.assertEqual(len(self._internal(receiver)), 1)

    # --- C: a working descendant of the child whose summary was in flight ---

    def _freeze(self, session) -> Path:
        """Freeze this session's on-disk journal into a volume of its own."""
        directory = Path(tempfile.mkdtemp(prefix="solaris-child-edges-cold-"))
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

    @classmethod
    def _committed_children(cls, records) -> dict:
        return {value.get("delegationKey"): value
                for key, value in records.items()
                if key.startswith("conversation:child:")}

    @classmethod
    def _compacting(cls, records) -> bool:
        """The crash position: one compaction open, the audit child done."""
        if not any(key.startswith("compaction:") for key in records):
            return False
        return cls._committed_children(records).get(
            "b", {}).get("status") == "completed"

    @classmethod
    def _parked(cls, records) -> bool:
        """The crash position with one grandchild suspended in a real wait."""
        if not cls._compacting(records):
            return False
        return any(value.get("name") == "conversation_observe"
                   and value.get("status") == "running"
                   and isinstance(value.get("prepared"), dict)
                   and value["prepared"].get("wait") is True
                   for key, value in records.items()
                   if key.startswith("call:"))

    async def _crash(self, protocol, predicate):
        """Drive one tree to the crash position and freeze its journal."""
        server = self._server(self.data_dir, protocol)
        session = server.create_session(channel="chat",
                                        session_id=str(uuid4()),
                                        principal=PRINCIPAL)
        await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: predicate(session._journal.records))
        frozen = copy.deepcopy(session._journal.records)
        volume = self._freeze(session)
        await self._close(server)
        return session.session_id, frozen, volume

    async def _restored(self, volume, session_id, protocol):
        """Reopen one frozen volume and drive its recovery."""
        server = self._server(volume, protocol)
        session = server.create_session(channel="chat", session_id=session_id,
                                        principal=PRINCIPAL)
        self.assertTrue(session.recover())
        submission = await session.submit(request_id="r1",
                                          content="ignored on replay")
        return session, submission

    @staticmethod
    def _child_answers(records, child_key) -> set:
        """One child's own logical answer requests; a replacement is not one."""
        return {key for key, value in records.items()
                if key.startswith("request:")
                and value.get("purpose") == "answer"
                and value.get("owner", {}).get("conversationKey") == child_key
                and not value.get("replaces")}

    @staticmethod
    def _observe_reason(session, identifier):
        """The reason of the parent's observe receipt committed on one child."""
        reasons = [json.loads(message["content"]).get("reason")
                   for message in session.messages()["messages"]
                   if message.get("name") == "conversation_observe"
                   and identifier in message.get("content", "")]
        return reasons

    def _assert_no_working_child(self, session) -> None:
        """No descendant is left working without a driver after recovery."""
        self.assertEqual(
            [carrier.conversation["delegationKey"]
             for carrier in session._children.values()
             if carrier.conversation.get("status") == "working"], [])

    async def test_an_unfinished_subtree_is_settled_before_the_child_runs(self):
        """A working grandchild is closed as result-unknown, not left behind."""
        hold = asyncio.Event()
        crash_summary = asyncio.Event()
        session_id, frozen, volume = await self._crash(
            PromptProtocol({PARENT_MARKER: Lane([create_pair(),
                                                 observe_created(0)]),
                            PROBE_MARKER: Lane([create_deep("g"),
                                                *([FETCH[0]] * 8)]),
                            DEEP_MARKER: Lane([(hold, END)]),
                            AUDIT_MARKER: Lane([END])},
                           summary=Lane([(crash_summary,
                                          text_result(SHORT_SUMMARY))])),
            self._compacting)
        span = next(value for key, value in frozen.items()
                    if key.startswith("compaction:"))
        child_key, child = self._committed(frozen, "a")
        _, grandchild = self._committed(frozen, "g")
        before_calls = logical_model_calls(frozen, "r1")
        before_answers = self._child_answers(frozen, child_key)

        probe = Lane([RESUMED])
        summary = Lane([text_result(SHORT_SUMMARY)])
        restored, submission = await self._restored(
            volume, session_id,
            PromptProtocol({PARENT_MARKER: Lane([text_result("parent done")]),
                            PROBE_MARKER: probe, DEEP_MARKER: Lane([]),
                            AUDIT_MARKER: Lane([])},
                           summary=summary))
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "parent done"})

        records = restored._journal.records
        _, resumed_child = self._committed(records, "a")
        _, settled_grandchild = self._committed(records, "g")
        self.assertEqual((resumed_child["conversationId"],
                          resumed_child["turnId"], resumed_child["status"]),
                         (child["conversationId"], child["turnId"],
                          "completed"))
        self.assertEqual(resumed_child["candidate"], RESUMED_ANSWER)
        # 孙级没有已接纳等待:按既有规则以 result-unknown 明确收束。
        self.assertEqual((settled_grandchild["conversationId"],
                          settled_grandchild["status"],
                          settled_grandchild["code"]),
                         (grandchild["conversationId"], "failed",
                          "result-unknown"))
        self._assert_no_working_child(restored)
        self.assertEqual(self._observe_reason(restored,
                                              child["conversationId"]),
                         ["completed"])
        # 摘要只沿原请求续做一次;child 没有新的逻辑 answer,候选不重采样。
        source, summary_ref = span["source"], span["summary"]
        self.assertEqual(records[f"attempt:{summary_ref}:1"]["status"],
                         "failed")
        self.assertEqual(records[f"attempt:{summary_ref}:1"]["error"]["code"],
                         "stop-unknown")
        self.assertEqual(records[f"attempt:{summary_ref}:2"]["status"],
                         "succeeded")
        replacement_ref = records["compaction:" + source]["replacement"]
        self.assertEqual(records["request:" + replacement_ref]["replaces"],
                         source)
        self.assertEqual((summary.streams, probe.streams), (1, 1))
        self.assertEqual(self._child_answers(records, child_key),
                         before_answers)
        self.assertEqual(logical_model_calls(records, "r1"), before_calls + 1)

    async def test_a_suspended_grandchild_is_rebuilt_before_the_child_runs(self):
        """A grandchild in an admitted wait is re-driven, not closed."""
        hold = asyncio.Event()
        crash_summary = asyncio.Event()
        session_id, frozen, volume = await self._crash(
            PromptProtocol({PARENT_MARKER: Lane([create_pair(),
                                                 observe_created(0)]),
                            PROBE_MARKER: Lane([create_deep("g"),
                                                *([FETCH[0]] * 8)]),
                            DEEP_MARKER: Lane([create_deeper("h"),
                                               observe_child(wait=True)]),
                            DEEPER_MARKER: Lane([(hold, END)]),
                            AUDIT_MARKER: Lane([END])},
                           summary=Lane([(crash_summary,
                                          text_result(SHORT_SUMMARY))])),
            self._parked)
        child_key, child = self._committed(frozen, "a")
        _, grandchild = self._committed(frozen, "g")
        _, great = self._committed(frozen, "h")
        before_answers = self._child_answers(frozen, child_key)

        probe = Lane([RESUMED])
        deep = Lane([END])
        summary = Lane([text_result(SHORT_SUMMARY)])
        restored, submission = await self._restored(
            volume, session_id,
            PromptProtocol({PARENT_MARKER: Lane([text_result("parent done")]),
                            PROBE_MARKER: probe, DEEP_MARKER: deep,
                            DEEPER_MARKER: Lane([]),
                            AUDIT_MARKER: Lane([])},
                           summary=summary))
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "parent done"})

        records = restored._journal.records
        _, resumed_child = self._committed(records, "a")
        _, rebuilt_grandchild = self._committed(records, "g")
        _, settled_great = self._committed(records, "h")
        self.assertEqual(resumed_child["status"], "completed")
        self.assertEqual(resumed_child["candidate"], RESUMED_ANSWER)
        # 孙级有已接纳等待:重建驱动,原等待在下一边界配对后正常完成。
        self.assertEqual((rebuilt_grandchild["conversationId"],
                          rebuilt_grandchild["status"],
                          rebuilt_grandchild["candidate"]),
                         (grandchild["conversationId"], "completed", ANSWER))
        # 曾孙没有等待:result-unknown 收束释放孙级的等待。
        self.assertEqual((settled_great["conversationId"],
                          settled_great["status"], settled_great["code"]),
                         (great["conversationId"], "failed",
                          "result-unknown"))
        self._assert_no_working_child(restored)
        self.assertEqual(self._observe_reason(restored,
                                              child["conversationId"]),
                         ["completed"])
        self.assertEqual(deep.streams, 1)
        self.assertEqual(self._child_answers(records, child_key),
                         before_answers)


if __name__ == "__main__":
    unittest.main()
