"""Opt-in MCP submitter attestation on the adapter and the stdio client wire.

The signer runs before the `tools/call` coroutine is returned. The token
moves only through `params._meta`; a source with no policy keeps the
original call. These tests do not install a key or stand in for the
separate post-sign scheduling gate.
"""

import inspect
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from solaris_agent import (ServiceError, define_interactive_channel,
                           define_mcp_tools)
from solaris_agent.core.tool import dispatch
from solaris_agent.core.tool.mcp import SUBMITTER_ATTESTATION_META
from solaris_agent.definitions.mcp_tool import convert_face

from .fakes import PRINCIPAL, make_interactive_server
from .test_mcp_tools import (ECHO_SCHEMA, McpServer, _close_when_done,
                             _install_memory_transport, _memory_factory)
from .test_tools import ScriptProtocol, text_result, tool_result

_META = "dev.solaris-agent/submitter-attestation"
_SUBMITTER = {"namespace": "chat-test", "id": "user-1"}


class _WireServer(McpServer):
    """Records each tools/call `_meta` beside the name and arguments."""

    def __init__(self):
        super().__init__()
        self.metas = []

    async def _call_tool(self, context, params):
        meta = getattr(params, "meta", None)
        self.metas.append({} if meta is None else dict(meta))
        return await super()._call_tool(context, params)


def _policy(sign, project, audience="fixture:register"):
    return {"audience": audience, "sign": sign, "project_result": project}


def _context(arguments, submitter=_SUBMITTER):
    context = {
        "callRef": "call-1",
        "name": "mcp_greet",
        "arguments": arguments,
        "sessionId": "sess-1",
        "requestId": "req-1",
    }
    if submitter is not None:
        context["submitter"] = submitter
    return context


class DeclarationTests(unittest.TestCase):
    """The policy map freezes at declaration and never starts a process."""

    def test_absent_and_empty_maps_protect_nothing(self):
        plain = define_mcp_tools(command=["python", "-m", "mcp_demo"])
        empty = define_mcp_tools(command=["python", "-m", "mcp_demo"],
                                 submitter_attestations={})
        self.assertIsNone(plain.submitter_attestations)
        self.assertIsNone(empty.submitter_attestations)

    def test_shape_errors_are_invalid_tool_and_do_not_call_back(self):
        called = []

        def sign(claims):
            called.append(claims)
            return "token"

        async def async_sign(claims):
            called.append(claims)
            return "token"

        cases = (
            [],
            {"": _policy(sign, lambda text: text)},
            {"greet": {"audience": "fixture:register", "sign": sign}},
            {"greet": {**_policy(sign, lambda text: text), "extra": True}},
            {"greet": _policy(async_sign, lambda text: text)},
            {"greet": _policy(sign, async_sign)},
            {"greet": _policy(sign, lambda text: text, audience="")},
            {"greet": "nope"},
            {"greet": _policy("not-callable", lambda text: text)},
        )
        for case in cases:
            with self.assertRaises(ServiceError) as raised:
                define_mcp_tools(command=["python", "-m", "mcp_demo"],
                                 submitter_attestations=case)
            self.assertEqual(raised.exception.code, "invalid-tool")
            self.assertIsNone(raised.exception.details)
        self.assertEqual(called, [])

    def test_host_mutation_does_not_replace_the_frozen_policy(self):
        def sign(_claims):
            return "signed-token"

        policy = _policy(sign, lambda text: text)
        bag = {"greet": policy}
        source = define_mcp_tools(command=["python", "-m", "mcp_demo"],
                                  submitter_attestations=bag)
        policy["audience"] = "hijack"
        policy["sign"] = lambda _claims: "hijacked"
        bag["farewell"] = _policy(lambda _claims: "other", lambda text: text)
        frozen = source.submitter_attestations
        self.assertEqual(frozen["greet"]["audience"], "fixture:register")
        self.assertIs(frozen["greet"]["sign"], sign)
        self.assertNotIn("farewell", frozen)
        with self.assertRaises(TypeError):
            frozen["greet"] = policy


class AttestationWireTests(unittest.IsolatedAsyncioTestCase):
    """Real client session, in-process transport, protected and plain tools."""

    async def asyncSetUp(self):
        self.server = _WireServer()
        self.server.tools["farewell"] = ("Say goodbye.", dict(ECHO_SCHEMA))
        self.seen = []
        self.projected = []
        self.signed = []

        def sign(claims):
            self.seen.append(json.loads(json.dumps(claims)))
            claims["arguments"]["word"] = "mutated"
            claims["submitter"]["id"] = "other"
            claims["audience"] = "rewritten"
            self.signed.append("sign")
            return "signed-token"

        def project(text):
            self.projected.append(text)
            return "allowed"

        policy = _policy(sign, project)
        self.source = define_mcp_tools(
            command=["python", "-m", "mcp_demo"],
            submitter_attestations={"greet": policy})
        _install_memory_transport(self, _memory_factory(self, self.server))
        await self.source.connect()
        _close_when_done(self, self.source)
        face = {tool.name: tool
                for tool in convert_face(self.source.connection, self.source)}
        self.greet = face["mcp_greet"]
        self.farewell = face["mcp_farewell"]

    def _public(self, error, code, *secrets):
        self.assertEqual(error.code, code)
        self.assertEqual(error.status, 400)
        self.assertIsNone(error.details)
        self.assertEqual(error.args, (code,))
        rendered = str(error) + json.dumps(error.details)
        for secret in secrets:
            self.assertNotIn(secret, rendered)

    async def test_protected_call_signs_a_copy_and_sends_only_meta(self):
        self.assertEqual(SUBMITTER_ATTESTATION_META, _META)
        self.assertEqual(self.greet.replay, "unsafe")
        self.assertTrue(self.greet.execute.signs_before_send)
        self.assertFalse(getattr(self.farewell.execute, "signs_before_send",
                                 False))
        self.assertFalse(inspect.iscoroutinefunction(self.greet.execute))
        arguments = {"word": "world", "nested": {"k": "v"}, _META: "forged"}
        context = _context(arguments)
        order = []

        def qualify():
            order.append("qualify")
            self.assertEqual(self.server.calls, [])

        host = SimpleNamespace(execute=self.greet.execute)
        value = await dispatch.execute(host, context, qualify=qualify)
        self.assertEqual(self.signed, ["sign"])
        self.assertEqual(order, ["qualify"])
        self.assertEqual(self.projected, ["hello world"])
        self.assertEqual(value, "allowed")
        self.assertEqual(self.seen[0], {
            "audience": "fixture:register",
            "tool": "greet",
            "sessionId": "sess-1",
            "requestId": "req-1",
            "callRef": "call-1",
            "submitter": {"namespace": "chat-test", "id": "user-1"},
            "arguments": {"word": "world", "nested": {"k": "v"},
                          _META: "forged"},
        })
        self.assertIsNot(self.seen[0]["arguments"], arguments)
        self.assertEqual(arguments["word"], "world")
        self.assertEqual(arguments["nested"], {"k": "v"})
        self.assertEqual(self.server.calls, [("greet", {
            "word": "world", "nested": {"k": "v"}, _META: "forged"})])
        self.assertEqual(self.server.metas[0][_META], "signed-token")
        self.assertNotIn("signed-token", self.server.calls[0][1].values())

    async def test_stop_after_sign_sends_nothing(self):
        def qualify():
            raise ServiceError("loop-stopped")

        host = SimpleNamespace(execute=self.greet.execute)
        with self.assertRaises(ServiceError) as raised:
            await dispatch.execute(
                host, _context({"word": "world"}), qualify=qualify)
        self.assertEqual(raised.exception.code, "loop-stopped")
        self.assertEqual(self.signed, ["sign"])
        self.assertEqual(self.projected, [])
        self.assertEqual(self.server.calls, [])

    async def test_closing_the_returned_coroutine_sends_nothing(self):
        work = self.greet.execute(_context({"word": "world"}))
        self.assertTrue(inspect.iscoroutine(work))
        work.close()
        self.assertEqual(self.signed, ["sign"])
        self.assertEqual(self.server.calls, [])

    async def test_missing_submitter_refuses_before_sign(self):
        bad = (
            None,
            {},
            {"namespace": "chat-test"},
            {"namespace": "", "id": "user-1"},
            {"namespace": "chat-test", "id": ""},
            {"namespace": "chat-test", "id": "user-1", "extra": "SECRET"},
            {"namespace": "chat-test", "id": 1},
        )
        for submitter in bad:
            with self.assertRaises(ServiceError) as raised:
                self.greet.execute(_context({"word": "world"}, submitter))
            self._public(raised.exception, "submitter-required", "SECRET")
        with self.assertRaises(ServiceError) as raised:
            self.greet.execute("not-a-context")
        self.assertEqual(raised.exception.code, "submitter-required")
        self.assertEqual(self.signed, [])
        self.assertEqual(self.server.calls, [])

    async def test_sign_failure_and_blank_token_send_nothing(self):
        def explode(_claims):
            raise RuntimeError("SECRET-SIGN")

        refusing = _replace_sign(self, explode)
        with self.assertRaises(ServiceError) as raised:
            refusing.execute(_context({"word": "world"}))
        self._public(raised.exception, "submitter-attestation-failed",
                     "SECRET-SIGN")
        self.assertIsNone(raised.exception.__cause__)

        blank = _replace_sign(self, lambda _claims: "")
        with self.assertRaises(ServiceError) as raised:
            blank.execute(_context({"word": "world"}))
        self._public(raised.exception, "submitter-attestation-failed")
        none = _replace_sign(self, lambda _claims: None)
        with self.assertRaises(ServiceError) as raised:
            none.execute(_context({"word": "world"}))
        self.assertEqual(raised.exception.code, "submitter-attestation-failed")
        self.assertEqual(self.server.calls, [])

    async def test_unprotected_tool_keeps_the_original_wire(self):
        self.assertTrue(inspect.iscoroutinefunction(self.farewell.execute))
        arguments = {"word": "world", _META: "forged"}
        value = await self.farewell.execute(_context(arguments, None))
        self.assertEqual(value, "hello world")
        self.assertEqual(self.signed, [])
        self.assertEqual(self.projected, [])
        self.assertEqual(self.server.calls, [("farewell", arguments)])
        self.assertNotIn(_META, self.server.metas[0])

    async def test_direct_client_omits_meta_unless_a_token_is_passed(self):
        connection = self.source.connection
        await connection.call_tool("farewell", {"word": "plain"})
        self.assertNotIn(_META, self.server.metas[-1])
        await connection.call_tool("farewell", {"word": "plain"},
                                   attestation="signed-token")
        self.assertEqual(self.server.metas[-1][_META], "signed-token")
        self.assertEqual(self.server.calls[-1][1], {"word": "plain"})
        before = len(self.server.calls)
        with self.assertRaises(ServiceError) as raised:
            await connection.call_tool("farewell", {"word": "plain"},
                                       attestation="")
        self._public(raised.exception, "submitter-attestation-failed")
        self.assertEqual(len(self.server.calls), before)

    async def test_projection_and_result_failures_hide_the_body(self):
        def project(text):
            raise RuntimeError(text + " SECRET-BODY")

        tool = _replace_project(self, project)
        with self.assertRaises(ServiceError) as raised:
            await tool.execute(_context({"word": "world"}))
        self._public(raised.exception, "invalid-tool-result",
                     "hello world", "SECRET-BODY")
        self.assertEqual(len(self.server.calls), 1)

        rejected = _replace_project(self, lambda _text: {"leaked": "SECRET-OBJECT"})
        with self.assertRaises(ServiceError) as raised:
            await rejected.execute(_context({"word": "world"}))
        self._public(raised.exception, "invalid-tool-result", "SECRET-OBJECT")

        self.server.call_result = lambda _name, _arguments: "error:nope"
        before_project = len(self.projected)
        with self.assertRaises(ServiceError) as raised:
            await self.greet.execute(_context({"word": "world"}))
        self.assertEqual(raised.exception.code, "tool-failed")
        self.assertIsNone(raised.exception.details)
        self.assertEqual(len(self.projected), before_project)

        self.server.call_result = lambda _name, _arguments: "image:secret"
        with self.assertRaises(ServiceError) as raised:
            await self.greet.execute(_context({"word": "world"}))
        self._public(raised.exception, "invalid-tool-result", "Zm9v", "secret")
        self.assertEqual(len(self.projected), before_project)

    async def test_attested_call_counts_as_inflight(self):
        import asyncio
        connection = self.source.connection
        release = asyncio.Event()
        started = asyncio.Event()
        self.server.gate = {"started": started, "release": release}
        work = self.greet.execute(_context({"word": "x"}))
        task = asyncio.create_task(work)
        try:
            await asyncio.wait_for(started.wait(), timeout=2)
            self.assertEqual(connection._inflight, 1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertEqual(connection._inflight, 0)
        finally:
            release.set()


def _replace_sign(test, sign):
    """A greet face bound to another signer on the already live connection."""
    source = define_mcp_tools(
        command=["python", "-m", "mcp_demo"],
        submitter_attestations={"greet": _policy(sign, lambda text: text)})
    face = {tool.name: tool
            for tool in convert_face(test.source.connection, source)}
    return face["mcp_greet"]


def _replace_project(test, project):
    source = define_mcp_tools(
        command=["python", "-m", "mcp_demo"],
        submitter_attestations={"greet": _policy(
            lambda _claims: "signed-token", project)})
    face = {tool.name: tool
            for tool in convert_face(test.source.connection, source)}
    return face["mcp_greet"]


class MissingSubmitterSessionTests(unittest.IsolatedAsyncioTestCase):
    """Today's tool context has no submitter, so a protected call stays local."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-mcp-attest-")
        self.data_dir = Path(self._temp.name)
        self.mcp = _WireServer()
        self.agent = None

    async def asyncTearDown(self):
        if self.agent is not None:
            await self.agent.close()
        self._temp.cleanup()

    async def test_dispatch_without_submitter_does_not_call_out(self):
        signed = []

        def sign(claims):
            signed.append(claims)
            return "signed-token"

        source = define_mcp_tools(
            command=["python", "-m", "mcp_demo"],
            submitter_attestations={"greet": _policy(sign, lambda text: text)})
        _install_memory_transport(self, _memory_factory(self, self.mcp))
        await source.connect()
        _close_when_done(self, source)
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["mcp_greet"], limits={"timeoutMs": 20000})
        protocol = ScriptProtocol([
            tool_result(("mcp_greet", '{"word": "world"}')),
            text_result("done")])
        self.agent = make_interactive_server(
            self.data_dir, protocol, channels=[channel], mcp_sources=[source])
        session = self.agent.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(request_id="bare", content="q")
        outcome = await submission.wait()
        self.assertEqual(outcome["status"], "completed")
        self.assertEqual(signed, [])
        self.assertEqual(self.mcp.calls, [])
        call = next(record for key, record in session._journal.records.items()
                    if key.startswith("call:") and record["name"] == "mcp_greet")
        self.assertEqual((call["status"], call["error"]["code"]),
                         ("failed", "submitter-required"))
        self.assertNotIn("details", call["error"])
        rendered = json.dumps(call)
        self.assertNotIn("signed-token", rendered)
        self.assertNotIn(_META, rendered)
        tool_message = next(
            record for key, record in session._journal.records.items()
            if key.startswith("message:") and record.get("role") == "tool")
        self.assertIn("submitter-required", tool_message["content"])
        self.assertNotIn("chat-test", tool_message["content"])
        self.assertNotIn("signed-token", tool_message["content"])

    async def test_interrupted_trusted_input_cannot_sign_or_send(self):
        import asyncio
        from .test_interrupt_in_turn import HeldAnswer
        signed = []
        source = define_mcp_tools(command=["python", "-m", "mcp_demo"],
            submitter_attestations={"greet": _policy(lambda claims: signed.append(claims) or "token", str)})
        _install_memory_transport(self, _memory_factory(self, self.mcp))
        await source.connect()
        _close_when_done(self, source)
        protocol = HeldAnswer([tool_result(("mcp_greet", '{"word":"world"}')), text_result("done")])
        self.agent = make_interactive_server(self.data_dir, protocol, tools=["mcp_greet"], mcp_sources=[source])
        session = self.agent.create_session(channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        owner = await session.submit(request_id="root", content="q", submitter=_SUBMITTER)
        await asyncio.wait_for(protocol.started.wait(), 2)
        fix = await session.submit(request_id="fix", content="correct", mode="interrupt", turn_id=session._inputs["root"]["turnId"])
        protocol.release.set()
        self.assertEqual(await asyncio.wait_for(fix.wait(), 2), await owner.wait())
        call = next(call for call in session._calls.values() if call["name"] == "mcp_greet")
        self.assertEqual(call["error"]["code"], "submitter-required")
        self.assertEqual((signed, self.mcp.calls), ([], []))

    async def test_deadline_during_sign_sends_nothing(self):
        holder = {}
        signed = []

        def sign(_claims):
            signed.append(True)
            session = holder["session"]
            record = session._inputs["late"]
            past = "2000-01-01T00:00:00+00:00"
            record["deadlineAt"] = past
            turn = session._turns[record["turnId"]]
            turn["deadlineAt"] = past
            return "signed-token"

        source = define_mcp_tools(
            command=["python", "-m", "mcp_demo"],
            submitter_attestations={"greet": _policy(sign, lambda text: text)})
        _install_memory_transport(self, _memory_factory(self, self.mcp))
        await source.connect()
        _close_when_done(self, source)
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["mcp_greet"], limits={"timeoutMs": 20000})
        protocol = ScriptProtocol([
            tool_result(("mcp_greet", '{"word": "world"}')),
            text_result("done")])
        self.agent = make_interactive_server(
            self.data_dir, protocol, channels=[channel], mcp_sources=[source])
        session = self.agent.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        holder["session"] = session
        submission = await session.submit(
            request_id="late", content="q",
            submitter={"namespace": "chat-test", "id": "user-1"})
        outcome = await submission.wait()
        self.assertEqual(outcome["status"], "failed")
        self.assertEqual(outcome["code"], "deadline")
        self.assertEqual(signed, [True])
        self.assertEqual(self.mcp.calls, [])
        rendered = json.dumps(
            [record for record in session._journal.records.values()])
        self.assertNotIn("signed-token", rendered)
        self.assertNotIn(_META, rendered)
