"""Milestone: interactive A/B follow-ups reach the stdio MCP fixture.

The optional ``mcp`` extra is probed and the module skips when it is
absent. The fixture process, HMAC and sqlite rows are real; the model
protocol is scripted. Identity and the attestation token stay off the
provider request and the model-visible tool projection.
"""

import base64
import hashlib
import hmac
import importlib.util
import json
import sqlite3
import sys
import tempfile
import time
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import define_interactive_channel, define_mcp_tools

from .fakes import PRINCIPAL, make_interactive_server
from .test_tools import ScriptProtocol, text_result, tool_result

_FIXTURE = Path(__file__).resolve().parents[2] / "scripts" / "submitter-mcp-fixture.py"
_KEY = b"solaris-submitter-fixture"
_MCP = importlib.util.find_spec("mcp") is not None


def _sign(claims, arguments=None):
    """Host HMAC. ``exp`` is added here; the SDK does not hold the key."""
    payload = dict(claims)
    if arguments is not None:
        payload["arguments"] = arguments
    payload["exp"] = int(time.time()) + 120
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True,
                     separators=(",", ":")).encode("utf-8")
    body = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    mac = hmac.new(_KEY, body.encode("ascii"), hashlib.sha256).hexdigest()
    return body + "." + mac


def _project_result(value: str) -> str:
    """Model-visible status only. Drop receipt, token and submitter."""
    parsed = json.loads(value)
    return json.dumps({"status": parsed["status"]}, separators=(",", ":"))


def _policy(sign):
    return {"audience": "fixture:register", "sign": sign,
            "project_result": _project_result}


def _rows(path):
    connection = sqlite3.connect(path)
    try:
        return connection.execute(
            """
            SELECT session_id, request_id, submitter_id, arguments_json
            FROM registrations
            ORDER BY request_id
            """
        ).fetchall()
    finally:
        connection.close()


def _visible(protocol, session):
    blob = json.dumps(protocol.requests, ensure_ascii=False)
    messages = session.messages()["messages"]
    blob += json.dumps(messages, ensure_ascii=False)
    return blob


def _tool_messages(session):
    return [message for message in session.messages()["messages"]
            if message["role"] == "tool"]


@unittest.skipUnless(_MCP, 'optional extra: pip install "solaris-agent[mcp]"')
class SubmitterMcpStdioTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-mcp-submitter-")
        self.data_dir = Path(self._temp.name)
        self.db = self.data_dir / "registrations.sqlite"
        self.server = None
        self.source = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        connection = None if self.source is None else self.source.connection
        if connection is not None:
            await connection.aclose()
        self._temp.cleanup()

    async def _open(self, protocol, sign):
        self.source = define_mcp_tools(
            command=[sys.executable, str(_FIXTURE), str(self.db)],
            submitter_attestations={"register": _policy(sign)})
        await self.source.connect()
        self.server = make_interactive_server(
            self.data_dir, protocol,
            channels=[define_interactive_channel(
                name="chat", version="1", model="prov/text",
                instructions="Chat briefly.", tools=["mcp_register"])],
            mcp_sources=[self.source])
        return self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)

    async def test_same_session_records_a_then_b(self):
        protocol = ScriptProtocol([
            tool_result(("mcp_register", '{"operation": "a"}')),
            text_result("done-a"),
            tool_result(("mcp_register", '{"operation": "b"}')),
            text_result("done-b"),
        ])
        session = await self._open(protocol, _sign)
        first = await session.submit(
            request_id="req-a", content="first",
            submitter={"namespace": "chat-test", "id": "alice"})
        self.assertEqual((await first.wait())["status"], "completed")
        second = await session.submit(
            request_id="req-b", content="second", mode="followUp",
            submitter={"namespace": "chat-test", "id": "bob"})
        self.assertEqual((await second.wait())["status"], "completed")
        self.assertEqual(_rows(self.db), [
            (session.session_id, "req-a", "alice", '{"operation":"a"}'),
            (session.session_id, "req-b", "bob", '{"operation":"b"}'),
        ])
        receipts = _tool_messages(session)
        self.assertEqual(len(receipts), 2)
        self.assertTrue(all(message["isError"] is False for message in receipts))
        self.assertEqual([message["content"] for message in receipts],
                         ['{"status":"recorded"}', '{"status":"recorded"}'])
        visible = _visible(protocol, session)
        self.assertNotIn("receiptId", visible)
        for secret in ("alice", "bob", "chat-test", "fixture:register",
                       _KEY.decode("ascii")):
            self.assertNotIn(secret, visible)
        self.assertNotIn("submitter", visible)

    async def test_missing_submitter_or_bad_arguments_add_nothing(self):
        protocol = ScriptProtocol([
            tool_result(("mcp_register", '{"operation": "plain"}')),
            text_result("after-missing"),
            tool_result(("mcp_register", '{"operation": "signed"}')),
            text_result("after-bad"),
        ])

        def bad_sign(claims):
            return _sign(claims, arguments={"operation": "tampered"})

        session = await self._open(protocol, bad_sign)
        missing = await session.submit(request_id="req-none", content="none")
        await missing.wait()
        self.assertEqual(_rows(self.db), [])
        signed = await session.submit(
            request_id="req-bad", content="bad",
            submitter={"namespace": "chat-test", "id": "carol"})
        await signed.wait()
        self.assertEqual(_rows(self.db), [])
        receipts = _tool_messages(session)
        self.assertEqual(len(receipts), 2)
        self.assertTrue(all(message["isError"] is True for message in receipts))
        visible = _visible(protocol, session)
        self.assertNotIn("receiptId", visible)
        self.assertNotIn("carol", visible)
        self.assertNotIn("chat-test", visible)
