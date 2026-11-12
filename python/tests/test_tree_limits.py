"""Shared input-tree quotas for one external submission (D7).

Declared configuration.limits maxModelCalls / maxToolCalls count root
samples, investigations, children, asks and summaries together. The same
fields left undeclared keep the per-conversation ceilings.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ModelError, create_agent_server, define_tool,
                           define_workflow_channel)
from solaris_agent.core.execution.tree_quota import (admit_tool_batch,
                                                     logical_tool_calls)

from .fakes import PRINCIPAL, PROVIDER
from .test_compaction_trigger import (MATERIAL, SHORT_SUMMARY, TOOL_TEXT,
                                     ScriptedProtocol)
from .test_compaction_trigger import PROVIDER as TIGHT
from .test_delegation import (CHILD_MARKER, PARENT_MARKER, Lane,
                              RouterProtocol, cancel_child, create_call,
                              message_call, observe_child)
from .test_workflow import END_SCHEMA, FETCH_SCHEMA, ScriptProtocol, tool_result

HOST = 8


def text_result(text):
    return {"type": "result", "text": text, "stop": "stop"}


def end_call(answer="found"):
    return tool_result(("end", json.dumps({"answer": answer})))


class _HoldFirst:
    """Block inside the first stream so a sibling can race the freeze."""

    def __init__(self):
        self.calls = 0
        self.requests = []
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    def stream(self, request):
        self.calls += 1
        self.requests.append(request)
        return self._stream()

    async def _stream(self):
        self.entered.set()
        await self.release.wait()
        yield {"type": "result", "text": "", "stop": "tools",
               "toolCalls": [{"id": "call_0", "name": "end",
                              "arguments": '{"answer":"late"}'}]}


class TreeLimitTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-tree-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _open(self, protocol, advance, *, limits=None, configuration=None,
              delegation=None, provider=PROVIDER, instructions="Probe.",
              target_instructions="Probe deeply.", tools=True, on_fetch=None,
              child_tools=False):
        configurations = {
            "probe": {"model": "prov/text", "instructions": instructions,
                      "end": END_SCHEMA},
            "plain": {"model": "prov/text", "instructions": "Answer."},
        }
        if tools:
            configurations["probe"]["tools"] = ["fetch"]
        if delegation is not None:
            child = {"model": "prov/text", "instructions": target_instructions,
                     "end": END_SCHEMA}
            if child_tools:
                child["tools"] = ["fetch"]
            configurations["child"] = child
        channel = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": configurations},
            initial=lambda content: {"question": content}, advance=advance,
            limits=limits, delegation=delegation, configuration=configuration)
        registered = []
        if tools:

            def fetch(context):
                if on_fetch is not None:
                    return on_fetch(context)
                return {"data": "D"}

            registered.append(define_tool(
                name="fetch", description="Fetch.", parameters=FETCH_SCHEMA,
                execute=fetch))
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[provider],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=registered)
        return self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)

    def _configure(self, session, **limits):
        branch = session._journal.records["current"]["branchId"]
        session.configure({"limits": limits}, branch_id=branch)

    def _requests(self, session):
        return [value for key, value in session._journal.records.items()
                if key.startswith("request:") and isinstance(value, dict)]

    def _calls(self, session):
        return [value for key, value in session._journal.records.items()
                if key.startswith("call:") and isinstance(value, dict)]

    def _logical_requests(self, session, submission_id="r1"):
        return [request for request in self._requests(session)
                if not request.get("replaces")
                and (request.get("owner") or {}).get("submissionId")
                == submission_id]

    async def test_root_investigation_and_child_share_one_model_quota(self):
        delegation = {"maxGeneration": 2, "maxChildren": 4,
                      "targets": {"probe": {
                          "model": "prov/text", "instructions": CHILD_MARKER,
                          "end": END_SCHEMA}}}

        async def advance(_state, ctx):
            await ctx.request("root", "plain", "question")
            ctx.finish(await ctx.investigate("lookup", "probe", "material"))

        protocol = ScriptProtocol([
            text_result("rooted"),
            create_call("a"),
            text_result("child must not run"),
        ])
        session = self._open(
            protocol, advance, delegation=delegation,
            limits={"maxModelCalls": HOST, "maxToolCalls": HOST},
            configuration={"limits": {
                "maxModelCalls": {"min": 1, "max": HOST},
                "maxToolCalls": {"min": 1, "max": HOST}}})
        self._configure(session, maxModelCalls=2)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "model-call-limit"})
        self.assertEqual(protocol.calls, 2)
        origins = [request.get("origin") for request in self._requests(session)]
        self.assertNotIn("child-workflow", origins)
        self.assertEqual(len(self._logical_requests(session)), 2)
        self.assertFalse(any(request.get("replaces")
                             for request in self._requests(session)))

    async def test_tool_batch_over_the_shared_quota_does_not_execute(self):
        executed = []

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "material"))

        protocol = ScriptProtocol([
            tool_result(("fetch", '{"q":"a"}'), ("fetch", '{"q":"b"}')),
        ])
        session = self._open(
            protocol, advance, on_fetch=lambda context: executed.append(
                context["callRef"]) or {"data": "D"},
            limits={"maxModelCalls": HOST, "maxToolCalls": HOST},
            configuration={"limits": {
                "maxModelCalls": {"min": 1, "max": HOST},
                "maxToolCalls": {"min": 1, "max": HOST}}})
        self._configure(session, maxToolCalls=1)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "tool-call-limit"})
        self.assertEqual(executed, [])
        self.assertEqual(protocol.calls, 1)
        calls = self._calls(session)
        self.assertEqual(len(calls), 2)
        self.assertTrue(all(call["status"] == "not-executed"
                            and call["error"]["code"] == "tool-call-limit"
                            for call in calls))
        self.assertEqual(len({call["callRef"] for call in calls}), 2)

    async def test_child_tool_spend_counts_toward_the_same_input(self):
        executed = []
        delegation = {"maxGeneration": 2, "maxChildren": 4,
                      "targets": {"probe": {
                          "model": "prov/text", "instructions": CHILD_MARKER,
                          "tools": ["fetch"], "end": END_SCHEMA}}}

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "material"))

        # The parent must not spend the remaining slot on `end` before the
        # child admits `fetch`. Failing the input cancels this wait.
        hold = asyncio.Event()
        parent = Lane([create_call("a"), (hold, end_call("parent"))])
        child = Lane([tool_result(("fetch", '{"q":"child"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._open(
            protocol, advance, delegation=delegation, child_tools=True,
            on_fetch=lambda context: executed.append(
                context["callRef"]) or {"data": "D"},
            instructions=PARENT_MARKER, target_instructions=CHILD_MARKER,
            limits={"maxModelCalls": HOST, "maxToolCalls": HOST},
            configuration={"limits": {
                "maxModelCalls": {"min": 1, "max": HOST},
                "maxToolCalls": {"min": 1, "max": HOST}}})
        self._configure(session, maxToolCalls=1)
        submission = await session.submit(request_id="r1", content="go")
        try:
            self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                             {"status": "failed", "code": "tool-call-limit"})
        finally:
            hold.set()
        self.assertEqual(executed, [])
        names = [call["name"] for call in self._calls(session)]
        self.assertIn("conversation_create", names)
        fetch = next(call for call in self._calls(session)
                     if call["name"] == "fetch")
        self.assertEqual(fetch["status"], "not-executed")
        self.assertEqual(fetch["error"]["code"], "tool-call-limit")

    async def test_ask_consumes_the_shared_model_quota(self):
        child_frozen = asyncio.Event()
        hold = asyncio.Event()

        class _Child(Lane):
            def stream(self, request):
                child_frozen.set()
                return super().stream(request)

        delegation = {"maxGeneration": 2, "maxChildren": 4,
                      "targets": {"probe": {
                          "model": "prov/text", "instructions": CHILD_MARKER,
                          "end": END_SCHEMA}}}

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "material"))

        parent = Lane([
            create_call("a"),
            (child_frozen, message_call("ask", "ping")),
        ])
        child = _Child([(hold, end_call("held"))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._open(
            protocol, advance, delegation=delegation, tools=False,
            instructions=PARENT_MARKER, target_instructions=CHILD_MARKER,
            limits={"maxModelCalls": HOST},
            configuration={"limits": {
                "maxModelCalls": {"min": 1, "max": HOST}}})
        # Parent answer, child answer, and the answer that issues ask fit.
        # The ask sample itself is the call that must not freeze.
        self._configure(session, maxModelCalls=3)
        submission = await session.submit(request_id="r1", content="go")
        try:
            self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                             {"status": "failed", "code": "model-call-limit"})
        finally:
            hold.set()
        purposes = [request.get("purpose")
                    for request in self._logical_requests(session)]
        self.assertNotIn("ask", purposes)
        self.assertEqual(len(purposes), 3)
        self.assertEqual(protocol.calls, 3)

    def test_same_call_ref_is_not_a_second_logical_tool_call(self):
        """A revised or retried call reference does not add a logical call.

        No safe-replay executor resubmits a ToolCall. The quota still has to
        treat that reference as the call already admitted, and a different
        reference as a new one.
        """
        records = {"call:c1": {"callRef": "c1", "requestId": "r1",
                               "name": "fetch", "status": "running"}}
        self.assertEqual(logical_tool_calls(records, "r1"), 1)
        records["call:c1"] = {**records["call:c1"], "status": "succeeded"}
        self.assertEqual(logical_tool_calls(records, "r1"), 1)

        class _Session:
            def __init__(self):
                self._journal = type("Journal", (), {"records": records})()
                self._inputs = {"r1": {"selection": {
                    "limits": {"maxToolCalls": 1}}}}

            def _input_settled(self, _request_id):
                return False

        session = _Session()
        record = {"requestId": "r1"}
        same = {"callRef": "c1", "name": "fetch"}
        fresh = {"callRef": "c2", "name": "fetch"}
        self.assertEqual(admit_tool_batch(session, record, [same]), "execute")
        self.assertEqual(admit_tool_batch(session, record, [fresh]), "over")
        self.assertEqual(logical_tool_calls(records, "r1"), 1)

    async def test_undeclared_limits_stay_per_conversation(self):
        delegation = {"maxGeneration": 2, "maxChildren": 4,
                      "targets": {"probe": {
                          "model": "prov/text", "instructions": CHILD_MARKER,
                          "end": END_SCHEMA}}}

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "material"))

        parent = Lane([create_call("a"), observe_child(), end_call("parent")])
        child = Lane([end_call("child")])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._open(
            protocol, advance, delegation=delegation, tools=False,
            instructions=PARENT_MARKER, target_instructions=CHILD_MARKER,
            limits={"maxModelCalls": 2})
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "model-limit"})
        origins = [request.get("origin") for request in self._requests(session)]
        self.assertIn("child-workflow", origins)
        self.assertGreaterEqual(protocol.calls, 3)
        self.assertNotEqual(session._journal.records["input:r1"]["code"],
                            "model-call-limit")

    async def test_cancelled_child_does_not_refund_model_spend(self):
        delegation = {"maxGeneration": 2, "maxChildren": 4,
                      "targets": {"probe": {
                          "model": "prov/text", "instructions": CHILD_MARKER,
                          "end": END_SCHEMA}}}
        child_started = asyncio.Event()

        class _Child(Lane):
            def stream(self, request):
                child_started.set()
                return super().stream(request)

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "material"))

        parent = Lane([
            create_call("a"),
            (child_started, None),
            create_call("b"),
            end_call("parent"),
        ])
        # The gate tuple is (event, result). Fill the result after the lane
        # exists so cancel_child can read the created id from the request.
        child = _Child([end_call("spent")])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._open(
            protocol, advance, delegation=delegation, tools=False,
            instructions=PARENT_MARKER, target_instructions=CHILD_MARKER,
            limits={"maxModelCalls": HOST, "maxToolCalls": HOST},
            configuration={"limits": {
                "maxModelCalls": {"min": 1, "max": HOST}}})
        self._configure(session, maxModelCalls=3)
        # Parent's second result waits until the child has frozen a request.
        parent.results[1] = (child_started, cancel_child())
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "model-call-limit"})
        child_requests = [request for request in self._requests(session)
                          if request.get("origin") == "child-workflow"]
        self.assertEqual(len(child_requests), 1)
        self.assertEqual(len(self._logical_requests(session)), 3)
        self.assertLess(protocol.calls, 5)

    async def test_summary_consumes_the_shared_quota_and_stops_before_freeze(self):
        executed = []

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", MATERIAL))

        protocol = ScriptProtocol([
            tool_result(("fetch", '{"q":"0"}')),
            tool_result(("fetch", '{"q":"1"}')),
            tool_result(("fetch", '{"q":"2"}')),
            SHORT_SUMMARY,
            end_call("found"),
        ])
        session = self._open(
            protocol, advance, provider=TIGHT,
            on_fetch=lambda context: executed.append(context["callRef"])
            or TOOL_TEXT,
            limits={"maxModelCalls": HOST, "maxToolCalls": HOST},
            configuration={"limits": {
                "maxModelCalls": {"min": 1, "max": HOST},
                "maxToolCalls": {"min": 1, "max": HOST}}})
        self._configure(session, maxModelCalls=4)
        submission = await session.submit(request_id="r1", content="question")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "model-call-limit"})
        self.assertEqual(protocol.calls, 3)
        self.assertEqual(len(executed), 3)
        purposes = [request.get("purpose") for request in self._requests(session)]
        self.assertNotIn("summary", purposes)
        self.assertEqual(len(self._logical_requests(session)), 4)

    async def test_summary_retry_and_replacement_are_not_a_second_logical_call(self):
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", MATERIAL))

        protocol = ScriptedProtocol([
            tool_result(("fetch", '{"q":"0"}')),
            tool_result(("fetch", '{"q":"1"}')),
            tool_result(("fetch", '{"q":"2"}')),
            ModelError("transport", retryable=True),
            SHORT_SUMMARY,
            end_call("found"),
        ])
        session = self._open(
            protocol, advance, provider=TIGHT, on_fetch=lambda _context: TOOL_TEXT,
            limits={"maxModelCalls": HOST, "maxToolCalls": HOST},
            configuration={"limits": {
                "maxModelCalls": {"min": 1, "max": HOST},
                "maxToolCalls": {"min": 1, "max": HOST}}})
        self._configure(session, maxModelCalls=5)
        submission = await session.submit(request_id="r1", content="question")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": {"answer": "found"}})
        logical = self._logical_requests(session)
        self.assertEqual(len(logical), 5)
        purposes = [request.get("purpose") for request in logical]
        self.assertEqual(purposes.count("summary"), 1)
        replacements = [request for request in self._requests(session)
                        if request.get("replaces")]
        self.assertEqual(len(replacements), 1)
        summary = next(request for request in logical
                       if request.get("purpose") == "summary")
        summary_ref = next(key[len("request:"):]
                           for key, value in session._journal.records.items()
                           if value is summary)
        attempts = [value for key, value in session._journal.records.items()
                    if key.startswith("attempt:" + summary_ref)]
        self.assertEqual(len(attempts), 2)
        self.assertEqual(len(protocol.requests), 6)

    async def test_parallel_children_cannot_both_take_the_last_model_call(self):
        async def advance(_state, ctx):
            await asyncio.gather(
                ctx.investigate("K1", "probe", "one"),
                ctx.investigate("K2", "probe", "two"))

        protocol = _HoldFirst()
        session = self._open(
            protocol, advance, tools=False,
            limits={"maxModelCalls": HOST},
            configuration={"limits": {
                "maxModelCalls": {"min": 1, "max": HOST}}})
        self._configure(session, maxModelCalls=1)
        submission = await session.submit(request_id="r1", content="go")
        try:
            await asyncio.wait_for(protocol.entered.wait(), 1)
            for _ in range(100):
                if session._input_settled("r1"):
                    break
                await asyncio.sleep(0)
            self.assertEqual(session._journal.records["input:r1"]["code"],
                             "model-call-limit")
            self.assertEqual(protocol.calls, 1)
            self.assertEqual(len(self._logical_requests(session)), 1)
        finally:
            protocol.release.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "model-call-limit"})
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(len(self._logical_requests(session)), 1)
