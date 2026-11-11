"""A locally cancelled child cannot start new work from a late model result.

``conversation_cancel`` commits one child's cancelled terminal and asks its
driving task to stop, while the input that admitted the child keeps running
(the parent's own turn). A provider that swallows the cooperative stop still
delivers the round it had already accepted, and that late result carries new
tool declarations. Guarding on the parent input alone therefore let the
cancelled child dispatch those tools and persist them as succeeded, and a late
``end`` could try to publish a candidate.

The gate is the child's *own* terminal state: a conversation record that is no
longer ``working`` only gets the bounded finalize — its declarations enter the
history so they can pair, every call closes as not-executed with the child's
own cause, nothing dispatches, no candidate is published and the terminal is
not rewritten. A child that is still working keeps the existing path, so an
ordinary late result still executes its tool.

Scripted lanes and the protocol double come from the delegation fixtures; the
local ``Gate`` only adds the in-flight fact the ordering needs, and its
``swallow`` mode keeps the stream waiting through the cancellation the way a
transport that ignores the stop signal does.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (create_agent_server, define_interactive_channel,
                           define_tool)

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, CONVERSATION_ID, Lane,
                              PARENT_MARKER, RouterProtocol, text_result,
                              tool_result)

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
ANY_SCHEMA = {"type": "object"}
AUDIT_MARKER = "Audit the second path."
DELEGATION = {"maxGeneration": 2, "maxChildren": 4,
              "targets": {name: {"model": "prov/text", "instructions": marker,
                                 "end": END_SCHEMA, "tools": ["write"]}
                          for name, marker in (("probe", CHILD_MARKER),
                                               ("audit", AUDIT_MARKER))}}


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


def terminal(record):
    """The terminal facts of one child record: its verdict, never its count."""
    return {key: record[key] for key in ("status", "code", "candidate")
            if key in record}


def cancel_created(index=0):
    """A conversation_cancel addressed to the caller's n-th created child."""
    def build(request):
        target = created_ids(request)[index]
        return tool_result(("conversation_cancel",
                            json.dumps({"conversationId": target})))
    return build


class Gate:
    """One parked sampling position: an in-flight fact plus its release.

    `swallow` models the transport that ignores the cooperative stop: its
    stream keeps waiting instead of ending, so the round it had already
    accepted still lands after the child's closure batch committed.
    """

    def __init__(self, swallow=False):
        self.parked = asyncio.Event()
        self.release = asyncio.Event()
        self._swallow = swallow

    async def wait(self):
        self.parked.set()
        if not self._swallow:
            await self.release.wait()
            return
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            await self.release.wait()


class WriteTool:
    """One host tool recording every dispatch the model's batch reaches."""

    def __init__(self):
        self.name = "write"
        self.arguments = []

    def __call__(self, context):
        self.arguments.append(context["arguments"])
        return {"written": True}

    @property
    def definition(self):
        return define_tool(name=self.name, description="Write one value.",
                           parameters=ANY_SCHEMA, execute=self)


class LocalCancelLateToolTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-late-tool-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _create(self, protocol, tool):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, tools=["write"], delegation=DELEGATION)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[tool.definition])
        return self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)

    # ---- journal readers -----------------------------------------------------

    def _changes(self, session):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [change for line in path.read_text(encoding="utf-8").splitlines()
                for change in json.loads(line)["changes"]]

    def _latest(self, session, prefix):
        """The last committed value of every record under one id prefix."""
        latest = {}
        for change in self._changes(session):
            if change["id"].startswith(prefix):
                latest[change["id"]] = change["value"]
        return latest

    def _children(self, session):
        """The latest committed child records keyed by delegation key."""
        latest = self._latest(session, "conversation:child:")
        return {key.rsplit(":", 1)[-1]: value for key, value in latest.items()}

    def _writes(self, session, identifier):
        """Every committed value of one record id, in commit order."""
        return [change["value"] for change in self._changes(session)
                if change["id"] == identifier]

    def _statuses(self, session, identifier):
        """Every status one conversation record was committed with."""
        return {value["status"] for value in self._writes(session, identifier)}

    def _calls(self, session, turn_id, name):
        """Every committed call record of one turn and tool name."""
        return [value for value in self._latest(session, "call:").values()
                if value.get("turnId") == turn_id and value.get("name") == name]

    def _receipts(self, session, call_ref):
        """Every committed tool receipt of one callRef: its pairing count."""
        return [value for value in self._latest(session, "message:").values()
                if value.get("role") == "tool"
                and value.get("callRef") == call_ref]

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

    # ---- the gate itself -----------------------------------------------------

    async def test_a_late_tool_call_on_a_cancelled_child_never_executes(self):
        tool = WriteTool()
        cancel_gate, probe_gate, audit_gate = Gate(), Gate(swallow=True), Gate()
        parent = Lane([create_pair(), (cancel_gate, cancel_created(0)),
                       text_result("done")])
        probe = Lane([(probe_gate,
                       tool_result(("write", json.dumps({"mark": "a"}))))])
        audit = Lane([(audit_gate, tool_result(("end", '{"answer": "b"}')))])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: probe,
                                               AUDIT_MARKER: audit}), tool)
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
        cancelled = self._children(session)["a"]
        # 迟到的普通工具调用:协议吞掉取消后仍交付这一轮。
        probe_gate.release.set()
        await asyncio.wait_for(carriers["a"].task, 5)
        audit_gate.release.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": "done"})

        # 零外部动作:迟到的 write 没有到达宿主。
        self.assertEqual(tool.arguments, [])
        calls = self._calls(session, carriers["a"].turn_id, "write")
        self.assertEqual(len(calls), 1, "the late call gets exactly one record")
        late = calls[0]
        self.assertEqual((late["status"], late["error"]["code"]),
                         ("not-executed", "cancelled"))
        receipts = self._receipts(session, late["callRef"])
        self.assertEqual(len(receipts), 1, "exactly one receipt")
        self.assertEqual(receipts[0]["content"], "Tool error: cancelled.")
        # 终态不变:A 仍是取消批写下的那一份,没有第二版、没有候选。
        self.assertEqual(terminal(self._children(session)["a"]),
                         terminal(cancelled))
        self.assertEqual(self._statuses(session, carriers["a"].key),
                         {"working", "cancelled"})
        # 兄弟与父级照常推进。
        self.assertEqual((self._children(session)["b"]["status"],
                          self._children(session)["b"]["candidate"]),
                         ("completed", {"answer": "b"}))

    async def test_a_late_end_on_a_cancelled_child_publishes_no_candidate(self):
        tool = WriteTool()
        cancel_gate, probe_gate, audit_gate = Gate(), Gate(swallow=True), Gate()
        parent = Lane([create_pair(), (cancel_gate, cancel_created(0)),
                       text_result("done")])
        probe = Lane([(probe_gate, tool_result(("end", '{"answer": "late"}')))])
        audit = Lane([(audit_gate, tool_result(("end", '{"answer": "b"}')))])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: probe,
                                               AUDIT_MARKER: audit}), tool)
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
        cancelled = self._children(session)["a"]
        probe_gate.release.set()
        await asyncio.wait_for(carriers["a"].task, 5)
        audit_gate.release.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": "done"})

        # 迟到的 end 不发布候选、不改写终态,只留下自己的闭合回执。
        self.assertEqual(terminal(self._children(session)["a"]),
                         terminal(cancelled))
        self.assertNotIn("candidate", cancelled)
        calls = self._calls(session, carriers["a"].turn_id, "end")
        self.assertEqual(len(calls), 1, "the late end gets exactly one record")
        self.assertEqual((calls[0]["status"], calls[0]["error"]["code"]),
                         ("not-executed", "cancelled"))
        receipts = self._receipts(session, calls[0]["callRef"])
        self.assertEqual(len(receipts), 1, "exactly one receipt")
        self.assertEqual(receipts[0]["content"], "Tool error: cancelled.")
        self.assertEqual((self._children(session)["b"]["status"],
                          self._children(session)["b"]["candidate"]),
                         ("completed", {"answer": "b"}))

    async def test_an_uncancelled_child_still_dispatches_its_late_tool(self):
        tool = WriteTool()
        cancel_gate, probe_gate, audit_gate = Gate(), Gate(), Gate()
        parent = Lane([create_pair(), (cancel_gate, cancel_created(1)),
                       text_result("done")])
        probe = Lane([(probe_gate, tool_result(("write", '{"mark": "a"}'))),
                      tool_result(("end", '{"answer": "a"}'))])
        audit = Lane([(audit_gate, tool_result(("end", '{"answer": "b"}')))])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: probe,
                                               AUDIT_MARKER: audit}), tool)
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(
            lambda: sorted(self._children(session)) == ["a", "b"]
            and probe_gate.parked.is_set() and audit_gate.parked.is_set(),
            "both children are mid-sampling")
        # 只有兄弟被取消:A 仍在工作,它迟到的普通结果照既有路径执行。
        cancel_gate.release.set()
        await self._eventually(
            lambda: self._children(session)["b"]["status"] == "cancelled",
            "B closed as cancelled")
        carriers = self._carriers(session)
        probe_gate.release.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": "done"})

        self.assertEqual(tool.arguments, [{"mark": "a"}])
        calls = self._calls(session, carriers["a"].turn_id, "write")
        self.assertEqual([(call["status"], call["name"]) for call in calls],
                         [("succeeded", "write")])
        self.assertEqual((self._children(session)["a"]["status"],
                          self._children(session)["a"]["candidate"]),
                         ("completed", {"answer": "a"}))
        self.assertEqual((self._children(session)["b"]["status"],
                          self._children(session)["b"].get("code")),
                         ("cancelled", "cancelled"))
        self.assertNotIn("candidate", self._children(session)["b"])


if __name__ == "__main__":
    unittest.main()
