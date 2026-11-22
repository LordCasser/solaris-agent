"""Lost stdio MCP receipt: the committed registration is not sent again.

The optional ``mcp`` extra is probed and the module skips when it is
absent. A's successful JSON-RPC result is withheld by this test's own
stdio command after the fixture transaction commits. Cold recovery must
close that call as ``result-unknown`` without another signature or
registration. A later follow-up is signed and stored as B.
"""

import asyncio
import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import define_interactive_channel, define_mcp_tools

from .fakes import PRINCIPAL, make_interactive_server
from .test_submitter_mcp_stdio import _policy, _rows, _sign
from .test_tools import ScriptProtocol, text_result, tool_result

_FIXTURE = Path(__file__).resolve().parents[2] / "scripts" / "submitter-mcp-fixture.py"
_MCP = importlib.util.find_spec("mcp") is not None
_DROP_RECEIPT = """
import runpy
import sys

fixture, database = sys.argv[1], sys.argv[2]
namespace = runpy.run_path(fixture, run_name="submitter_fixture")
main = namespace["main"]
original = main.__globals__["write_result"]
dropped = {"done": False}


def write_result(identifier, result):
    text = ""
    content = result.get("content") if isinstance(result, dict) else None
    if isinstance(content, list) and content and isinstance(content[0], dict):
        text = content[0].get("text") or ""
    if (not dropped["done"] and isinstance(result, dict)
            and result.get("isError") is False
            and '"status":"recorded"' in text):
        dropped["done"] = True
        return
    original(identifier, result)


main.__globals__["write_result"] = write_result
raise SystemExit(main([sys.argv[0], database]))
"""


def _register(operation):
    return tool_result(("mcp_register", '{"operation": "%s"}' % operation))


@unittest.skipUnless(_MCP, 'optional extra: pip install "solaris-agent[mcp]"')
class SubmitterMcpRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-mcp-recover-")
        self.data_dir = Path(self._temp.name)
        self.db = self.data_dir / "registrations.sqlite"
        self.wrapper = self.data_dir / "drop_receipt.py"
        self.wrapper.write_text(_DROP_RECEIPT, encoding="utf-8")
        self.server = None
        self.source = None
        self.signed = []

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        connection = None if self.source is None else self.source.connection
        if connection is not None:
            await connection.aclose()
        self._temp.cleanup()

    def _sign(self, claims):
        self.signed.append((claims["requestId"], claims["submitter"]["id"]))
        return _sign(claims)

    async def _open(self, protocol, *, drop_receipt):
        command = [sys.executable, str(_FIXTURE), str(self.db)]
        if drop_receipt:
            command = [sys.executable, str(self.wrapper), str(_FIXTURE),
                       str(self.db)]
        self.source = define_mcp_tools(
            command=command,
            submitter_attestations={"register": _policy(self._sign)})
        await self.source.connect()
        self.server = make_interactive_server(
            self.data_dir, protocol,
            channels=[define_interactive_channel(
                name="chat", version="1", model="prov/text",
                instructions="Chat briefly.", tools=["mcp_register"])],
            mcp_sources=[self.source])
        return self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)

    async def _until(self, predicate):
        async def wait():
            while not predicate():
                await asyncio.sleep(0.02)
        await asyncio.wait_for(wait(), 5)

    def _running_unpaired(self, session):
        page = session.tool_facts(
            request_id="req-a",
            conversation_id=session.conversation["conversationId"])
        messages = [message for message in session.messages()["messages"]
                    if message["role"] == "tool"]
        return (page["items"] and page["items"][0]["status"] == "running"
                and messages == [])

    async def test_lost_receipt_is_not_redispatched_and_b_keeps_its_identity(self):
        protocol = ScriptProtocol([_register("a"), text_result("done-a")])
        session = await self._open(protocol, drop_receipt=True)
        session_id = session.session_id
        await session.submit(
            request_id="req-a", content="first",
            submitter={"namespace": "chat-test", "id": "alice"})

        await self._until(lambda: (
            _rows(self.db) == [
                (session_id, "req-a", "alice", '{"operation":"a"}')]
            and self._running_unpaired(session)))
        self.assertEqual(self.signed, [("req-a", "alice")])

        await self.server.close()
        self.server = None
        await self.source.connection.aclose()
        self.source = None

        restored_protocol = ScriptProtocol([
            _register("b"), text_result("done-b")])
        self.source = define_mcp_tools(
            command=[sys.executable, str(_FIXTURE), str(self.db)],
            submitter_attestations={"register": _policy(self._sign)})
        await self.source.connect()
        self.server = make_interactive_server(
            self.data_dir, restored_protocol,
            channels=[define_interactive_channel(
                name="chat", version="1", model="prov/text",
                instructions="Chat briefly.", tools=["mcp_register"])],
            mcp_sources=[self.source])
        restored = self.server.create_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        self.assertEqual(restored.recover(), True)
        self.assertEqual(self.signed, [("req-a", "alice")])
        self.assertEqual(len(restored_protocol.requests), 0)
        self.assertEqual(_rows(self.db), [
            (session_id, "req-a", "alice", '{"operation":"a"}')])
        replay = await restored.submit(
            request_id="req-a", content="first",
            submitter={"namespace": "chat-test", "id": "alice"})
        self.assertEqual(await replay.wait(),
                         {"status": "failed", "code": "result-unknown"})
        self.assertEqual(self.signed, [("req-a", "alice")])
        facts = restored.tool_facts(
            request_id="req-a",
            conversation_id=restored.conversation["conversationId"])
        self.assertEqual([(item["status"], item.get("code"))
                          for item in facts["items"]],
                         [("unknown", "result-unknown")])

        # Recovery drops an unstarted queue, so B is the next admitted input.
        second = await restored.submit(
            request_id="req-b", content="second", mode="followUp",
            submitter={"namespace": "chat-test", "id": "bob"})
        self.assertEqual((await second.wait())["status"], "completed")
        self.assertEqual(self.signed, [("req-a", "alice"), ("req-b", "bob")])
        self.assertEqual(_rows(self.db), [
            (session_id, "req-a", "alice", '{"operation":"a"}'),
            (session_id, "req-b", "bob", '{"operation":"b"}'),
        ])
