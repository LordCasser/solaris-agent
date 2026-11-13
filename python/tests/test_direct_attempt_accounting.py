"""Direct workflow protocol success survives business text rejection."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server, define_tool,
                           define_workflow_channel)

from .fakes import PRINCIPAL, PROVIDER
from .test_workflow import text_result, tool_result


class MeteredProtocol:
    def __init__(self, result, before_result=None):
        self.result = result
        self.before_result = before_result
        self.calls = 0

    def stream(self, request):
        self.calls += 1
        assert "tools" not in request["payload"]
        return self.events()

    async def events(self):
        yield {"type": "usage", "usage": {"input": 7, "output": 2},
               "finalFields": ["input", "output"]}
        if self.before_result is not None:
            self.before_result()
        yield self.result


class DirectAttemptAccountingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-direct-attempt-")
        self.servers = []

    async def asyncTearDown(self):
        for server in self.servers:
            await server.close()
        self.temp.cleanup()

    def create(self, protocol, advance, *, session_id=None, data_dir=None):
        self.executed = []
        tool = define_tool(name="fetch", description="Fetch.",
                           parameters={"type": "object"},
                           execute=lambda _ctx: self.executed.append(True))
        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda _content: {},
            advance=advance, execute={"configurations": {
                "ask": {"model": "prov/text", "instructions": "Answer.",
                        "tools": ["fetch"]}}})
        server = create_agent_server(
            data_dir=data_dir or Path(self.temp.name) / str(len(self.servers)),
            channels=[channel], providers=[PROVIDER], registered_tools=[tool],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        self.servers.append(server)
        return server.create_session(channel="flow", principal=PRINCIPAL,
                                     session_id=session_id or str(uuid4()))

    def attempts(self, session):
        return [value for key, value in session._journal.records.items()
                if key.startswith("attempt:")]

    async def test_rejected_text_keeps_success_and_usage_across_cold_open(self):
        for result, code in (
                ({**text_result("incomplete"), "stop": "length"},
                 "truncated-output"),
                (tool_result(("fetch", "{}")), "unexpected-tool-call")):
            with self.subTest(code=code):
                async def advance(_state, ctx):
                    ctx.finish(await ctx.request("direct", "ask", "material"))

                protocol = MeteredProtocol(result)
                session = self.create(protocol, advance)
                submission = await session.submit(request_id="r1", content="input")
                expected = {"status": "failed", "code": code}
                self.assertEqual(await submission.wait(), expected)
                [attempt] = self.attempts(session)
                self.assertEqual(attempt["status"], "succeeded")
                self.assertEqual(attempt["usage"], {"input": 7, "output": 2})
                self.assertEqual(set(attempt["finalFields"]), {"input", "output"})
                self.assertEqual(attempt["text"], result["text"])
                self.assertEqual(attempt["stop"], result["stop"])
                self.assertNotIn("direct", session._workflow["requests"])
                usage = session.usage(request_id="r1")
                self.assertEqual(usage["totals"]["attempts"], 1)
                self.assertEqual(usage["totals"]["tokens"]["total"], 9)
                self.assertEqual(protocol.calls, 1)
                self.assertEqual(self.executed, [])
                before = session._journal.path.read_bytes()
                data_dir = session._journal.path.parent.parent
                await self.servers[-1].close()
                cold_protocol = MeteredProtocol(text_result("must not run"))
                cold = self.create(cold_protocol, advance,
                                   session_id=session.session_id, data_dir=data_dir)
                self.assertEqual(cold.usage(request_id="r1")["totals"],
                                 usage["totals"])
                replay = await cold.submit(request_id="r1", content="input")
                self.assertEqual(await replay.wait(), expected)
                self.assertEqual(cold_protocol.calls, 0)
                self.assertEqual(cold._journal.path.read_bytes(), before)

    async def test_valid_text_keeps_atomic_cache_and_attempt(self):
        async def advance(_state, ctx):
            text = await ctx.request("direct", "ask")
            self.assertEqual(await ctx.request("direct", "ask"), text)
            ctx.finish(text)

        protocol = MeteredProtocol(text_result("accepted"))
        session = self.create(protocol, advance)
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "accepted"})
        batches = [json.loads(line)["changes"] for line in
                   session._journal.path.read_text().splitlines()]
        [success] = [batch for batch in batches if any(
            change["id"].startswith("attempt:")
            and change["value"]["status"] == "succeeded" for change in batch)]
        workflow = next(change["value"] for change in success
                        if change["id"] == "workflow")
        [(request_key, request)] = [
            (change["id"], change["value"]) for change in success
            if change["id"].startswith("request:")]
        reference = request_key[len("request:"):]
        self.assertEqual(request["owner"], {"submissionId": "r1"})
        self.assertEqual([change["value"]["responseRef"] for change in success
                          if change["id"].startswith("attempt:")
                          and change["value"]["status"] == "succeeded"],
                         [reference])
        self.assertEqual(workflow["requests"]["direct"],
                         {"status": "completed", "responseRef": reference})
        self.assertEqual(session._workflow["requests"]["direct"],
                         {"status": "completed", "text": "accepted",
                          "responseRef": reference})
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(session.usage()["totals"]["tokens"]["total"], 9)

    async def test_revoked_context_before_invalid_result_writes_no_success(self):
        contexts = []

        async def advance(_state, ctx):
            contexts.append(ctx)
            await ctx.request("direct", "ask")

        protocol = MeteredProtocol(
            {**text_result("late"), "stop": "length"},
            before_result=lambda: contexts[0]._revoke())
        session = self.create(protocol, advance)
        submission = await session.submit(request_id="r1", content="input")
        self.assertTrue(await submission._join(1))
        self.assertTrue(contexts[0]._closed)
        self.assertFalse(any(attempt["status"] == "succeeded"
                             for attempt in self.attempts(session)))
        self.assertNotIn("direct", session._workflow["requests"])
        self.assertEqual(protocol.calls, 1)

    async def test_real_journal_write_failure_propagates_without_cache(self):
        async def advance(_state, ctx):
            await ctx.request("direct", "ask")

        protocol = MeteredProtocol({**text_result("invalid"), "stop": "length"})
        session = self.create(protocol, advance)
        writer = session._journal._handle
        rejected = mock.Mock(wraps=writer)
        rejected.write.side_effect = OSError("write refused")
        protocol.before_result = lambda: setattr(session._journal, "_handle", rejected)
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "storage-failed"})
        server = self.servers.pop()
        with self.assertRaises(ServiceError) as caught:
            await server.close()
        self.assertEqual(caught.exception.code, "storage-failed")
        self.assertTrue(session._journal._faulted)
        self.assertFalse(any(attempt["status"] == "succeeded"
                             for attempt in self.attempts(session)))
        self.assertNotIn("direct", session._workflow["requests"])
        self.assertEqual(protocol.calls, 1)
