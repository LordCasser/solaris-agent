"""A cancel of one child never cancels a sibling's driver.

``conversation_cancel`` closes one direct child's subtree and then asks the
driving tasks to stop. The defect this file pins closed cancelled *every*
direct child of the calling turn: cancelling A also ``task.cancel()``ed its
sibling B's driver, so B stayed ``working`` with nobody left to drive it and
the parent's join on B never returned. The contract keeps siblings runnable —
the cancellation has to be scoped to the target subtree.

Scripted lanes, the protocol double and the create receipt reader come from
the delegation fixtures. The local ``Gate`` only adds the "this stream is in
flight" fact the ordering needs; a cancelled gate does not swallow the
cancellation, so a cancelled driver really ends.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, CONVERSATION_ID, Lane,
                              PARENT_MARKER, RouterProtocol, create_call,
                              text_result, tool_result)

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
AUDIT_MARKER = "Audit the second path."
DRILL_MARKER = "Drill one level deeper."
# 每个 target 有各自的指令前缀,协议替身才能按真实对话分流;孙级需要第 2 代。
DELEGATION = {"maxGeneration": 2, "maxChildren": 4,
              "targets": {name: {"model": "prov/text", "instructions": marker,
                                 "end": END_SCHEMA}
                          for name, marker in (("probe", CHILD_MARKER),
                                               ("audit", AUDIT_MARKER),
                                               ("drill", DRILL_MARKER))}}


def create_pair():
    """One batch creating A (probe) and B (audit) in the same parent turn."""
    return tool_result(
        ("conversation_create",
         json.dumps({"key": "a", "target": "probe", "material": "probe"})),
        ("conversation_create",
         json.dumps({"key": "b", "target": "audit", "material": "audit"})))


def created_ids(request):
    """Every child id the caller created, in committed receipt order."""
    return [match.group(1) for message in request["payload"]["messages"]
            if message.get("role") == "tool"
            for match in CONVERSATION_ID.finditer(message.get("content", ""))]


def cancel_created(index=0):
    """A conversation_cancel addressed to the caller's n-th created child."""
    def build(request):
        return tool_result(("conversation_cancel",
                            json.dumps({
                                "conversationId": created_ids(request)[index]})))
    return build


class Gate:
    """One parked sampling position: an in-flight fact plus its release."""

    def __init__(self):
        self.parked = asyncio.Event()
        self.release = asyncio.Event()

    async def wait(self):
        self.parked.set()
        await self.release.wait()


class CancelSiblingIsolationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(
            prefix="solaris-cancel-sibling-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _create(self, protocol):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(channel="chat", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _journal(self, session):
        """The committed journal rows of one session."""
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [json.loads(line) for line in path.read_text(encoding="utf-8")
                .splitlines()]

    def _commits(self, session, identifier):
        """Every committed value of one record id, in journal order."""
        return [change["value"] for row in self._journal(session)
                for change in row["changes"] if change["id"] == identifier]

    def _children(self, session):
        """The latest committed child records keyed by delegation key."""
        latest = {}
        for row in self._journal(session):
            for change in row["changes"]:
                if change["id"].startswith("conversation:child:"):
                    latest[change["id"]] = change["value"]
        return {key.rsplit(":", 1)[-1]: value for key, value in latest.items()}

    @staticmethod
    def _carriers(session):
        """The live child carriers keyed by delegation key."""
        return {carrier.key.rsplit(":", 1)[-1]: carrier
                for carrier in session._children.values()}

    @staticmethod
    async def _eventually(predicate, message, timeout=3.0):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.01)
        raise AssertionError(message)

    async def test_cancel_stops_the_subtree_and_keeps_the_sibling_driving(self):
        cancel_gate, probe_gate, drill_gate, audit_gate = (Gate(), Gate(),
                                                          Gate(), Gate())
        parent = Lane([create_pair(), (cancel_gate, cancel_created(0)),
                       text_result("done")])
        # A 在途:已创建孙级,第二轮采样停住;孙级自己也停在采样中。
        probe = Lane([create_call("a1", target="drill", material="deeper"),
                      (probe_gate,
                       tool_result(("end", '{"answer": "late"}')))])
        drill = Lane([(drill_gate, tool_result(("end", '{"answer": "deep"}')))])
        audit = Lane([(audit_gate, tool_result(("end", '{"answer": "b"}')))])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: probe,
                                               AUDIT_MARKER: audit,
                                               DRILL_MARKER: drill}))
        submission = await session.submit(request_id="r1", content="go")

        def staged():
            records = self._children(session)
            return (sorted(records) == ["a", "a1", "b"]
                    and all(record["status"] == "working"
                            for record in records.values())
                    and (probe.streams, drill.streams, audit.streams) == (2, 1, 1)
                    and probe_gate.parked.is_set()
                    and drill_gate.parked.is_set()
                    and audit_gate.parked.is_set())

        await self._eventually(staged, "A, its descendant and B are all in flight")
        cancel_gate.release.set()
        await self._eventually(
            lambda: all(self._children(session)[key]["status"] == "cancelled"
                        for key in ("a", "a1")),
            "the target subtree closed as cancelled")
        carriers = self._carriers(session)
        await self._eventually(
            lambda: carriers["a"].task.cancelled()
            and carriers["a1"].task.cancelled(),
            "the target subtree drivers stopped")
        for _ in range(5):
            await asyncio.sleep(0)
        # 兄弟不属于目标子树:它的驱动任务既不结束也不被取消。
        self.assertFalse(carriers["b"].task.cancelled(),
                         "the sibling driver was cancelled")
        self.assertFalse(carriers["b"].task.done(), "the sibling driver ended")
        audit_gate.release.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": "done"})
        records = self._children(session)
        self.assertEqual((records["a"]["status"], records["a"].get("code")),
                         ("cancelled", "cancelled"))
        self.assertEqual((records["a1"]["status"], records["a1"].get("code")),
                         ("cancelled", "cancelled"))
        # 兄弟仍按自己的 end 完成,父 turn 正常 completed。
        self.assertEqual((records["b"]["status"], records["b"]["candidate"]),
                         ("completed", {"answer": "b"}))

    async def test_a_cancelled_child_keeps_its_terminal_and_sibling_result(self):
        cancel_gate, probe_gate, audit_gate = Gate(), Gate(), Gate()
        parent = Lane([create_pair(), (cancel_gate, cancel_created(0)),
                       text_result("done")])
        probe = Lane([(probe_gate,
                       tool_result(("end", '{"answer": "late"}')))])
        audit = Lane([(audit_gate, tool_result(("end", '{"answer": "b"}')))])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: probe,
                                               AUDIT_MARKER: audit}))
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(
            lambda: sorted(self._children(session)) == ["a", "b"]
            and probe_gate.parked.is_set() and audit_gate.parked.is_set(),
            "both children are mid-sampling")
        cancel_gate.release.set()
        await self._eventually(
            lambda: self._children(session)["a"]["status"] == "cancelled",
            "A closed as cancelled")
        carriers = self._carriers(session)
        # 取消提交后立刻冻结 A 的已提交事实:记录、turn 与写入序列。
        cancelled = self._children(session)["a"]
        cancelled_turn = dict(session._turns[carriers["a"].turn_id])
        writes = self._commits(session, carriers["a"].key)
        self.assertEqual([value["status"] for value in writes],
                         ["working", "cancelled"])
        audit_gate.release.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": "done"})
        # 取消后的收尾不回退 A:没有第二次写入,不发布候选,turn 也不改写。
        self.assertEqual(self._children(session)["a"], cancelled)
        self.assertEqual(self._commits(session, carriers["a"].key), writes)
        self.assertEqual(session._turns[carriers["a"].turn_id], cancelled_turn)
        self.assertNotIn("candidate", cancelled)
        # B 没有被取消批碰过:同一提交行不携带它的记录,它只按自己的 end 完成。
        cancel_row = next(row for row in self._journal(session)
                          if any(change["id"] == carriers["a"].key
                                 and change["value"]["status"] == "cancelled"
                                 for change in row["changes"]))
        self.assertFalse([change for change in cancel_row["changes"]
                          if change["id"] == carriers["b"].key])
        record = self._children(session)["b"]
        self.assertEqual((record["status"], record["candidate"]),
                         ("completed", {"answer": "b"}))
        self.assertNotIn("code", record)


if __name__ == "__main__":
    unittest.main()
