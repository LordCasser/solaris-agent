"""A child conversation sends its parent input's skill text from the session.

An input's selected ``skill:<id>`` is part of every request frozen from that
input, including the rounds of a child conversation it creates. The body is
projected from the private snapshot at each send, and that snapshot belongs to
the session, not to the carrier: a child carrier has none of its own. When the
projection read the carrier instead, the child round failed as
``corrupt-session`` after it had already registered its pending attempt.

These cases drive the real entry points: the parent creates a child that runs
an ``end``, the host gate is the only thing changing between them, and the
journal shows what a refused send left behind.
"""

import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (create_agent_server, define_interactive_channel,
                           define_tool)
from solaris_agent.core.conversation.delegation.child import Child
from solaris_agent.core.execution import round as round_module

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, Lane, RouterProtocol, create_call,
                              observe_child, text_result, tool_result)
from .test_dispatch_source_accounting import SourceGate, write_skill

SKILL_BODY = "SKILLBODY_CHILD_INHERITS_3e5d"
OTHER_BODY = "SKILLBODY_CHILD_NEVER_SENDS_8b1c"
PARENT_MARKER = "Chat briefly."
END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
ECHO_SCHEMA = {"type": "object", "properties": {"word": {"type": "string"}},
               "required": ["word"]}
DELEGATION = {"maxGeneration": 2, "maxChildren": 4,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": CHILD_MARKER,
                                    "end": END_SCHEMA}}}


class ChildSkillSnapshotTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-child-skill-")
        self.servers = []
        self.executed = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await server.close()
        self.temp.cleanup()

    def skills(self) -> Path:
        """One directory holding the selected skill and another body."""
        root = Path(self.temp.name) / "skills"
        write_skill(root, "doc", SKILL_BODY)
        write_skill(root, "other", OTHER_BODY)
        return root

    def echo(self):
        """One user tool recording every execution."""
        def run(context):
            self.executed.append(context)
            return {"echo": context["arguments"]["word"]}
        return define_tool(name="echo", description="Echo one word.",
                           parameters=ECHO_SCHEMA, execute=run,
                           sources=["notes"], replay="safe")

    def interactive(self):
        return define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, tools=["echo"], delegation=DELEGATION,
            configuration={"knowledge": {"directory": str(self.skills())}})

    def server(self, channel, protocol, gate):
        server = create_agent_server(
            data_dir=Path(self.temp.name) / str(uuid4()), channels=[channel],
            providers=[PROVIDER], authorize=gate,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[self.echo()])
        self.servers.append(server)
        return server

    @staticmethod
    def open(server, channel):
        return server.create_session(channel=channel.name,
                                     session_id=str(uuid4()),
                                     principal=PRINCIPAL)

    @staticmethod
    def select_skill(session):
        """Select ``doc`` for this session's next inputs."""
        branch = session.configuration().get("branchId")
        session.configure({"knowledge": ["doc"]},
                          branch_id=branch if isinstance(branch, str) else None)

    async def submit(self, session, request_id, content="go"):
        return await (await session.submit(request_id=request_id,
                                           content=content)).wait()

    @staticmethod
    def child_record(session):
        [record] = [value for key, value in session._journal.records.items()
                    if key.startswith("conversation:child:")]
        return record

    @staticmethod
    def child_requests(protocol):
        """Provider copies routed to the child's system prefix."""
        return [request for request in protocol.requests
                if CHILD_MARKER in request["payload"]["messages"][0]["content"]]

    @staticmethod
    def child_answer(session):
        """The frozen answer request of the child conversation."""
        [(key, value)] = [(key, value)
                          for key, value in session._journal.records.items()
                          if key.startswith("request:")
                          and value.get("purpose") == "answer"
                          and (value.get("historySource") or {}).get(
                              "conversationKey", "").startswith(
                                  "conversation:child:")]
        return key, value

    @staticmethod
    def attempts(session, request_key):
        """The committed attempts of one frozen request, by attempt number."""
        prefix = "attempt:" + request_key[len("request:"):] + ":"
        return {key: value for key, value in session._journal.records.items()
                if key.startswith(prefix)}

    @staticmethod
    def pending(session):
        """Every attempt record still pending in the journal."""
        return {key: value for key, value in session._journal.records.items()
                if key.startswith("attempt:")
                and value.get("status") == "pending"}

    async def test_child_dispatches_the_parent_inputs_skill_text(self):
        """The child round sends the session snapshot body, not corrupt-session."""
        parent = Lane([create_call("a"), observe_child(), text_result("done")])
        child = Lane([tool_result(("end", '{"answer": "found"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        channel = self.interactive()
        session = self.open(self.server(channel, protocol, SourceGate()),
                            channel)
        self.select_skill(session)
        self.assertEqual(await self.submit(session, "r1"),
                         {"status": "completed", "output": "done"})
        record = self.child_record(session)
        self.assertEqual((record["status"], record.get("code")),
                         ("completed", None))
        self.assertEqual(record["candidate"], {"answer": "found"})
        [request] = self.child_requests(protocol)
        messages = json.dumps(request["payload"]["messages"], ensure_ascii=False)
        self.assertIn("skill:doc", messages)
        self.assertIn(SKILL_BODY, messages)
        self.assertNotIn(OTHER_BODY, messages)
        # 快照正文只在协议副本:冻结 request 与 journal 都不保存正文
        request_key, frozen = self.child_answer(session)
        self.assertEqual(frozen["sources"], ["skill:doc"])
        self.assertNotIn(SKILL_BODY, json.dumps(frozen, ensure_ascii=False))
        self.assertNotIn(SKILL_BODY.encode(),
                         session._journal.path.read_bytes())
        [attempt] = self.attempts(session, request_key).values()
        self.assertEqual((attempt["number"], attempt["status"]),
                         (1, "succeeded"))
        self.assertEqual(self.pending(session), {})

    async def test_a_revoked_skill_fails_the_child_without_an_attempt(self):
        """A refusal at the child's send point leaves no pending attempt."""
        gate = SourceGate()
        parent = Lane([create_call("a"), text_result("done")])
        child = Lane([tool_result(("end", '{"answer": "never"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        channel = self.interactive()
        session = self.open(self.server(channel, protocol, gate), channel)
        self.select_skill(session)
        dispatch = round_module._dispatch

        async def deny_before_the_child_send(carrier, *args, **kwargs):
            if isinstance(carrier, Child):
                gate.deny_once()
            return await dispatch(carrier, *args, **kwargs)

        with mock.patch.object(round_module, "_dispatch",
                               deny_before_the_child_send):
            self.assertEqual(await self.submit(session, "r1"),
                             {"status": "completed", "output": "done"})
        record = self.child_record(session)
        self.assertEqual((record["status"], record["code"]),
                         ("failed", "forbidden"))
        request_key, frozen = self.child_answer(session)
        self.assertEqual(frozen["sources"], ["skill:doc"])
        self.assertEqual(self.attempts(session, request_key), {})
        self.assertEqual(self.pending(session), {})
        # 子对话从未派发:provider 没见到它的请求或 skill 正文
        self.assertEqual(self.child_requests(protocol), [])
        self.assertEqual(child.streams, 0)

    async def test_an_unconfirmed_skill_fails_the_child_without_an_attempt(self):
        """An unavailable decision keeps the blocked mapping and no spend."""
        gate = SourceGate()
        parent = Lane([create_call("a"), text_result("done")])
        child = Lane([tool_result(("end", '{"answer": "never"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        channel = self.interactive()
        session = self.open(self.server(channel, protocol, gate), channel)
        self.select_skill(session)
        dispatch = round_module._dispatch

        async def withhold_before_the_child_send(carrier, *args, **kwargs):
            if isinstance(carrier, Child):
                gate.verdict = None
                gate.deny_once()
            return await dispatch(carrier, *args, **kwargs)

        with mock.patch.object(round_module, "_dispatch",
                               withhold_before_the_child_send):
            self.assertEqual(await self.submit(session, "r1"),
                             {"status": "completed", "output": "done"})
        record = self.child_record(session)
        self.assertEqual((record["status"], record["code"]),
                         ("failed", "authorization-unavailable"))
        request_key, _frozen = self.child_answer(session)
        self.assertEqual(self.attempts(session, request_key), {})
        self.assertEqual(self.pending(session), {})
        self.assertEqual(child.streams, 0)

    async def run_child(self, *, select):
        """One parent turn that creates a child; optionally select the skill."""
        parent = Lane([create_call("a"), observe_child(), text_result("done")])
        child = Lane([tool_result(("end", '{"answer": "found"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        channel = self.interactive()
        session = self.open(self.server(channel, protocol, SourceGate()),
                            channel)
        if select:
            self.select_skill(session)
        self.assertEqual(await self.submit(session, "r1"),
                         {"status": "completed", "output": "done"})
        return session, protocol

    async def test_the_skill_text_widens_no_child_tool_or_source(self):
        """The child keeps the same face and only its inherited skill source."""
        selected, with_skill = await self.run_child(select=True)
        plain_session, without_skill = await self.run_child(select=False)
        [chosen] = self.child_requests(with_skill)
        [plain] = self.child_requests(without_skill)
        names = [spec["name"] for spec in chosen["payload"]["tools"]]
        self.assertEqual(
            names, [spec["name"] for spec in plain["payload"]["tools"]])
        # 目标沿用 channel 声明的普通工具:skill 正文不改变子对话工具面
        self.assertIn("echo", names)
        _request_key, frozen = self.child_answer(selected)
        self.assertEqual(frozen["sources"], ["skill:doc"])
        self.assertNotIn("notes", json.dumps(frozen, ensure_ascii=False))
        # 未选 skill 的同一链路没有来源字段,也没有正文
        self.assertNotIn("sources", self.child_answer(plain_session)[1])
        self.assertNotIn(SKILL_BODY,
                         json.dumps(plain["payload"]["messages"],
                                    ensure_ascii=False))
        self.assertEqual(self.executed, [])


if __name__ == "__main__":
    unittest.main()
