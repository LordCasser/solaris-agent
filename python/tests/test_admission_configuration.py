"""Admission fixes the resolved configuration selection (D3).

The input record stores a copy of the filled values (host defaults over the
explicit layer) in the same batch that admits it. Later configure, clear, and
rebind change only inputs admitted afterwards. Dispatch and cold recovery
read that copy: model, output budget, tools, and ``skill:`` sources. They do
not re-read the current explicit layer.
"""

import asyncio
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel, define_tool)
from solaris_agent.util.time import parse

from .fakes import PRINCIPAL, FakeProtocol, PendingProtocol
from .test_session_configuration import (_declared_configuration, _rich_provider,
                                         _selection, _tool)


def _chat(*, instructions="Chat briefly."):
    return define_interactive_channel(
        name="chat", version="1", model="prov/text",
        instructions=instructions,
        sampling={"maxOutputTokens": 128},
        limits={"timeoutMs": 30000, "maxToolCalls": 4},
        tools=["read", "search"],
        delegation={
            "maxGeneration": 2, "maxChildren": 4,
            "targets": {
                "research": {"model": "prov/text", "instructions": "Look.",
                             "end": {"type": "object"}},
            },
        },
        configuration=_declared_configuration())


class _ScriptedProtocol:
    """One tool round, then a plain completion. The tool may reconfigure."""

    def __init__(self):
        self.requests = []

    def stream(self, request):
        self.requests.append(request)
        return self._stream(len(self.requests))

    async def _stream(self, nth):
        if nth == 1:
            yield {"type": "result", "text": "", "stop": "tools",
                   "toolCalls": [{"id": "c1", "name": "read",
                                  "arguments": "{}"}]}
        else:
            yield {"type": "result", "text": "done", "stop": "stop"}


class AdmissionConfigurationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-admission-cfg-")
        self.data_dir = Path(self.temp.name)
        self.server = None
        self.protocol = FakeProtocol(text="ok")

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await self.server.close()
        finally:
            self.temp.cleanup()

    def authorize(self, _access):
        return True

    def make_server(self, protocol=None, *, instructions="Chat briefly."):
        self.protocol = protocol if protocol is not None else self.protocol
        channel = _chat(instructions=instructions)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel],
            providers=[_rich_provider()],
            registered_tools=[_tool("read"), _tool("search")],
            protocol=self.protocol, authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server

    def create(self):
        return self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)

    def path(self, session):
        return self.data_dir / "chat" / (session.session_id + ".jsonl")

    def _payload(self, index=-1):
        return self.protocol.requests[index]["payload"]

    def _request(self, session, model):
        return next(record for record in session._journal.records.values()
                    if isinstance(record, dict) and record.get("model") == model
                    and record.get("purpose") == "answer")

    async def test_new_input_dispatches_its_selection(self):
        self.make_server()
        session = self.create()
        branch_id = session.configuration()["branchId"]
        view = session.configure(_selection(), branch_id=branch_id)
        chosen = view["values"]
        submission = await session.submit(request_id="new", content="question")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "ok"})
        payload = self._payload()
        self.assertEqual(payload["model"], "other")
        self.assertEqual(payload["maxOutputTokens"], 32)
        names = [tool["name"] for tool in payload["tools"]]
        self.assertIn("read", names)
        self.assertNotIn("search", names)
        self.assertNotIn("end", names)
        self.assertIn("PRIVATE_REVIEW", payload["messages"][0]["content"])
        self.assertNotIn("Chat briefly.", payload["messages"][0]["content"])
        record = session._journal.records["input:new"]
        self.assertEqual(record["selection"], chosen)
        self.assertIsNot(record["selection"], chosen)
        frozen = self._request(session, "prov/other")
        self.assertEqual(frozen["maxOutputTokens"], 32)
        self.assertEqual(frozen["sources"],
                         ["skill:software-engineer/archtecture"])
        span = (parse(record["deadlineAt"]) - parse(record["acceptedAt"]))
        self.assertAlmostEqual(span.total_seconds(), 2, delta=1)
        chosen["conversations"]["main"]["model"] = "prov/text"
        self.assertEqual(record["selection"]["conversations"]["main"]["model"],
                         "prov/other")

    async def test_later_round_keeps_the_admitted_selection(self):
        protocol = _ScriptedProtocol()
        self.make_server(protocol)
        session = self.create()
        branch_id = session.configuration()["branchId"]
        defaults = session.configuration()["values"]

        def execute(_arguments):
            session.configure(_selection(), branch_id=branch_id)
            return {"ok": True}

        session.tools = [
            define_tool(name="read", description="read",
                        parameters={"type": "object"}, execute=execute),
            define_tool(name="search", description="search",
                        parameters={"type": "object"},
                        execute=lambda _arguments: {"ok": True}),
        ]
        first = await session.submit(request_id="old", content="question")
        self.assertEqual(await first.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual([item["payload"]["model"] for item in protocol.requests],
                         ["text", "text"])
        self.assertEqual(
            [item["payload"]["maxOutputTokens"] for item in protocol.requests],
            [128, 128])
        for item in protocol.requests:
            names = [tool["name"] for tool in item["payload"]["tools"]]
            self.assertIn("search", names)
            self.assertNotIn("PRIVATE_REVIEW",
                             item["payload"]["messages"][0]["content"])
        self.assertNotIn("sources", self._request(session, "prov/text"))
        kept = session._journal.records["input:old"]["selection"]
        self.assertEqual(kept, defaults)
        second = await session.submit(request_id="after", content="next")
        self.assertEqual(await second.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual(protocol.requests[-1]["payload"]["model"], "other")
        self.assertEqual(protocol.requests[-1]["payload"]["maxOutputTokens"], 32)
        self.assertEqual(
            session._journal.records["input:old"]["selection"], kept)
        self.assertEqual(
            session._journal.records["input:after"]["selection"]["conversations"]
            ["main"]["model"], "prov/other")

    async def test_cold_reopen_uses_the_input_selection(self):
        protocol = PendingProtocol()
        self.make_server(protocol)
        session = self.create()
        branch_id = session.configuration()["branchId"]
        defaults = session.configuration()["values"]
        await session.submit(request_id="running", content="first")
        await asyncio.wait_for(protocol.started.wait(), 2)
        await session.submit(request_id="queued", content="second")
        self.assertEqual(session._journal.records["input:queued"]["status"],
                         "queued")
        session.configure(_selection(), branch_id=branch_id)
        admitted = {
            "running": session._journal.records["input:running"]["selection"],
            "queued": session._journal.records["input:queued"]["selection"],
        }
        self.assertEqual(admitted["running"], defaults)
        self.assertEqual(admitted["queued"], defaults)
        deadline = session._journal.records["input:queued"]["deadlineAt"]
        session_id = session.session_id
        await self.server.close()
        self.server = None
        reopened = FakeProtocol(text="fresh")
        self.make_server(reopened)
        restored = self.server.open_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        self.assertEqual(restored._journal.records["input:running"]["selection"],
                         defaults)
        self.assertEqual(restored._journal.records["input:queued"]["selection"],
                         defaults)
        self.assertEqual(restored._journal.records["input:queued"]["deadlineAt"],
                         deadline)
        self.assertEqual(
            restored.configuration()["values"]["conversations"]["main"]["model"],
            "prov/other")
        frozen = self._request(restored, "prov/text")
        self.assertEqual(frozen["maxOutputTokens"], 128)
        self.assertNotIn("sources", frozen)
        self.assertEqual(reopened.calls, 0)
        self.assertTrue(restored.recover())
        self.assertEqual(await restored._submissions["running"].wait(),
                         {"status": "failed", "code": "result-unknown"})
        self.assertEqual(await restored._submissions["queued"].wait(),
                         {"status": "discarded", "code": "result-unknown"})
        self.assertEqual(reopened.calls, 0)
        self.assertEqual(
            restored._journal.records["input:running"]["selection"], defaults)
        self.assertEqual(
            restored._journal.records["input:queued"]["selection"], defaults)
        nxt = await restored.submit(request_id="after", content="third")
        self.assertEqual(await nxt.wait(),
                         {"status": "completed", "output": "fresh"})
        self.assertEqual(reopened.requests[0]["payload"]["model"], "other")
        self.assertEqual(reopened.requests[0]["payload"]["maxOutputTokens"], 32)
        self.assertEqual(
            restored._journal.records["input:running"]["selection"], defaults)

    async def test_rewind_inherits_the_cut_point_layer(self):
        self.make_server()
        session = self.create()
        branch_id = session.configuration()["branchId"]
        session.configure(_selection(), branch_id=branch_id)
        old = await session.submit(request_id="old", content="question")
        self.assertEqual(await old.wait(),
                         {"status": "completed", "output": "ok"})
        point = session.safe_points()["items"][-1]
        kept = session._journal.records["input:old"]["selection"]
        self.assertEqual(kept["conversations"]["main"]["model"], "prov/other")
        session.configure({"limits": {"timeoutMs": 1500}}, branch_id=branch_id)
        self.assertEqual(
            session.configuration()["values"]["conversations"]["main"]["model"],
            "prov/text")
        expected = dict(session._journal.records["current"])
        receipt = session.rewind(operation_id="fork-cut", point_id=point["pointId"],
                                 expected_head=expected)
        view = session.configuration()
        self.assertEqual(view["branchId"], receipt["branch"]["branchId"])
        self.assertNotEqual(view["branchId"], branch_id)
        self.assertEqual(view["values"]["conversations"]["main"]["model"],
                         "prov/other")
        self.assertEqual(view["values"]["conversations"]["main"]["maxOutputTokens"],
                         32)
        self.assertEqual(view["values"]["knowledge"],
                         ["software-engineer/archtecture"])
        self.assertEqual(session._journal.records["input:old"]["selection"], kept)
        nxt = await session.submit(request_id="next", content="again",
                                   branch_id=view["branchId"])
        self.assertEqual(await nxt.wait(),
                         {"status": "completed", "output": "ok"})
        self.assertEqual(self._payload()["model"], "other")
        self.assertEqual(self._payload()["maxOutputTokens"], 32)
        names = [tool["name"] for tool in self._payload()["tools"]]
        self.assertNotIn("search", names)
        self.assertEqual(
            session._journal.records["input:old"]["selection"], kept)
        self.assertEqual(
            session._journal.records["input:next"]["selection"]["conversations"]
            ["main"]["model"], "prov/other")

    async def test_clear_and_rebind_affect_only_later_inputs(self):
        self.make_server()
        session = self.create()
        branch_id = session.configuration()["branchId"]
        defaults = session.configuration()["values"]
        session.configure(_selection(), branch_id=branch_id)
        chosen = await session.submit(request_id="chosen", content="question")
        self.assertEqual(await chosen.wait(),
                         {"status": "completed", "output": "ok"})
        kept = session._journal.records["input:chosen"]["selection"]
        session.configure({}, branch_id=branch_id)
        cleared = await session.submit(request_id="cleared", content="next")
        self.assertEqual(await cleared.wait(),
                         {"status": "completed", "output": "ok"})
        self.assertEqual(session._journal.records["input:chosen"]["selection"],
                         kept)
        self.assertEqual(session._journal.records["input:cleared"]["selection"],
                         defaults)
        self.assertEqual(self._payload()["model"], "text")
        self.assertEqual(self._payload()["maxOutputTokens"], 128)
        self.assertIn(
            "search",
            [tool["name"] for tool in self._payload()["tools"]])
        session.configure(_selection(), branch_id=branch_id)
        session_id = session.session_id
        await self.server.close()
        self.server = None
        self.make_server(instructions="Chat v2.")
        restored = self.server.open_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        head = restored.view()["branch"]
        available = restored.view()["implementation"]["availableHash"]
        self.server.rebind_session(
            channel="chat", session_id=session_id, expected_head=head,
            implementation_hash=available)
        self.assertEqual(restored.configuration()["values"], defaults)
        self.assertEqual(restored._journal.records["input:chosen"]["selection"],
                         kept)
        later = await restored.submit(request_id="rebound", content="after")
        self.assertEqual(await later.wait(),
                         {"status": "completed", "output": "ok"})
        self.assertEqual(
            restored._journal.records["input:rebound"]["selection"], defaults)
        self.assertEqual(self.protocol.requests[-1]["payload"]["model"], "text")
        self.assertEqual(
            restored._journal.records["input:chosen"]["selection"]["conversations"]
            ["main"]["model"], "prov/other")

    async def test_selection_is_committed_with_the_admission_batch(self):
        self.make_server()
        session = self.create()
        branch_id = session.configuration()["branchId"]
        session.configure(_selection(), branch_id=branch_id)
        before = self.path(session).read_bytes()
        seq = session._journal.seq
        seen = {}

        def fail(changes):
            seen["changes"] = changes
            raise ServiceError("storage-failed", 503)

        session._journal.append = fail
        with self.assertRaises(ServiceError) as raised:
            await session.submit(request_id="lost", content="question")
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("storage-failed", 503))
        self.assertEqual(self.path(session).read_bytes(), before)
        self.assertEqual(session._journal.seq, seq)
        self.assertNotIn("input:lost", session._journal.records)
        self.assertNotIn("lost", session._submissions)
        self.assertNotIn("lost", session._inputs)
        admitted = next(change for change in seen["changes"]
                        if change["id"] == "input:lost")
        self.assertEqual(
            admitted["value"]["selection"]["conversations"]["main"]["model"],
            "prov/other")
        self.assertEqual(
            admitted["value"]["selection"]["knowledge"],
            ["software-engineer/archtecture"])
        self.assertTrue(any(change["id"].startswith("turn:")
                            for change in seen["changes"]))
        self.assertEqual(
            session.configuration()["values"]["conversations"]["main"]["model"],
            "prov/other")
        self.assertEqual(self.protocol.calls, 0)

    async def test_undeclared_configuration_writes_no_selection(self):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat briefly.",
            sampling={"maxOutputTokens": 128})
        self.protocol = FakeProtocol(text="ok")
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel],
            providers=[_rich_provider()], protocol=self.protocol,
            authorize=self.authorize, resolve_credential=lambda _principal, _ref: "secret")
        session = self.create()
        self.assertEqual(session.configuration()["values"], {})
        submission = await session.submit(request_id="plain", content="question")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "ok"})
        record = session._journal.records["input:plain"]
        self.assertNotIn("selection", record)
        self.assertEqual(record["content"], "question")
        self.assertEqual(record["requestId"], "plain")
        self.assertEqual(record["status"], "accepted")
        self.assertNotIn(
            '"selection"', self.path(session).read_text(encoding="utf-8"))
        self.assertEqual(self._payload()["model"], "text")
