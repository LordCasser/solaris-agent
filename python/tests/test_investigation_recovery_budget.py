"""S7 investigation budgets retain original answer spend across cold recovery."""

import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server, define_loop_channel,
                           define_tool, define_workflow_channel)
from solaris_agent.core.execution.workflow.investigation import take_model_call
from solaris_agent.core.tool.batch import _over_limit
from solaris_agent.records import checkpoint

from .fakes import PRINCIPAL, PROVIDER
from .test_workflow import END_SCHEMA, FETCH_SCHEMA, ScriptProtocol, tool_result


class RecoveryProtocol:
    """Complete one sibling and interrupt the other's real model or tool turn."""

    def __init__(self, boundary):
        self.boundary = boundary
        self.requests = []
        self.started = asyncio.Event()

    def stream(self, request):
        material = request["payload"]["messages"][1]["content"]
        self.requests.append((material, request))
        number = sum(key == material for key, _request in self.requests)
        return self._stream(material, number)

    async def _stream(self, material, number):
        if material == "cached":
            yield tool_result(("end", '{"answer":"cached"}'))
        elif (self.boundary == "model"
              or self.boundary == "invalid-tool" and number > 1):
            self.started.set()
            await asyncio.Event().wait()
        else:
            arguments = '{"q":3}' if self.boundary == "invalid-tool" else '{"q":"unfinished"}'
            yield tool_result(("fetch", arguments))


class InvestigationRecoveryBudgetTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-inv-budget-")
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self.temp.cleanup()

    def create(self, channel, protocol, tool, session_id=None):
        self.server = create_agent_server(
            data_dir=Path(self.temp.name), channels=[channel], providers=[PROVIDER],
            protocol=protocol, registered_tools=[tool],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server.create_session(
            channel="flow", session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    async def check_recovery(self, kind, boundary, *, model_allowance=1,
                             mixed_attempt_keys=False):
        protocol = RecoveryProtocol(boundary)
        tool_started = asyncio.Event()
        cached = asyncio.Event()
        adopted = []
        executions = []

        async def fetch(context):
            executions.append(context)
            tool_started.set()
            await asyncio.Event().wait()

        tool = define_tool(name="fetch", description="Fetch.",
                           parameters=FETCH_SCHEMA, execute=fetch)

        async def advance(_state, ctx):
            async def one(key):
                candidate = await ctx.investigate(key, "probe", key)
                if key == "cached":
                    adopted.append(candidate)
                    cached.set()
                return candidate
            ctx.finish(await asyncio.gather(one("cached"), one("unfinished")))

        define = define_workflow_channel if kind == "workflow" else define_loop_channel
        options = {"interval_ms": 3600000} if kind == "loop" else {}
        limits = ({"maxModelCalls": model_allowance} if boundary == "model"
                  else {"maxToolCalls": 1})
        channel = define(
            name="flow", version="1", initial=lambda _content: {}, advance=advance,
            execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "tools": ["fetch"], "end": END_SCHEMA}}},
            limits=limits, **options)
        session = self.create(channel, protocol, tool)
        await session.submit(request_id="original", content="input")
        await asyncio.wait_for(cached.wait(), 1)
        interrupted = tool_started if boundary == "tool" else protocol.started
        await asyncio.wait_for(interrupted.wait(), 1)
        entries = session._journal.records["workflow"]["investigations"]
        self.assertEqual(entries["cached"]["status"], "completed")
        self.assertEqual(entries["unfinished"]["status"], "active")
        original_key = entries["unfinished"]["conversationKey"]
        original_turn = session._journal.records[original_key]["turnId"]
        requests = {key: value for key, value in session._journal.records.items()
                    if key.startswith("request:")
                    and value["owner"].get("conversationKey") == original_key}
        self.assertEqual(len(requests), 2 if boundary == "invalid-tool" else 1)
        request_ref = next(iter(requests))[len("request:"):]
        original_attempt_key = "attempt:" + request_ref + ":1"
        attempt = session._journal.records[original_attempt_key]
        self.assertEqual(attempt["status"],
                         "pending" if boundary == "model" else "succeeded")
        self.assertEqual(next(iter(requests.values()))["owner"], {
            "submissionId": "original", "turnId": original_turn,
            "conversationKey": original_key})
        accepted_at = session._journal.records["input:original"]["acceptedAt"]
        round_number = session._workflow.get("round")
        if mixed_attempt_keys:
            # Represent the same actual dispatched identity in the readable
            # legacy form as well. Close will settle the numbered form only.
            session._append([{"id": "attempt:" + request_ref,
                             "value": dict(attempt)}])
        await self.server.close()
        self.server = None

        # Cold open and queries remain read-only. Explicit recovery rebuilds
        # only the unfinished key; the completed sibling is returned from cache.
        after = ScriptProtocol([tool_result(("end", '{"answer":"extra"}'))])
        restored = self.create(channel, after, tool, session.session_id)
        before = restored._journal.path.read_bytes()
        restored.view()
        self.assertEqual(after.calls, 0)
        self.assertEqual(restored._journal.path.read_bytes(), before)
        self.assertTrue(restored.recover())
        submission = await restored.submit(request_id="original", content="ignored")
        has_remaining_model = boundary == "model" and model_allowance > 1
        expected = "model-limit" if boundary == "model" else "tool-limit"
        result = ({"status": "completed", "output": [
            {"answer": "cached"}, {"answer": "extra"}]} if has_remaining_model
            else {"status": "failed", "code": expected})
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2), result)
        await asyncio.wait_for(submission._join(), 2)
        self.assertEqual(after.calls,
                         1 if boundary != "model" or has_remaining_model else 0)
        self.assertEqual(len(executions), 1 if boundary == "tool" else 0)
        self.assertEqual(adopted, [{"answer": "cached"}] * 2)
        entries = restored._journal.records["workflow"]["investigations"]
        self.assertEqual(entries["cached"]["status"], "completed")
        self.assertEqual(entries["unfinished"]["conversationKey"], original_key)
        self.assertNotEqual(restored._journal.records[original_key]["turnId"], original_turn)
        self.assertEqual(restored._workflow.get("round"), round_number)
        self.assertEqual(restored._journal.records["input:original"]["acceptedAt"], accepted_at)
        if boundary == "model":
            settled = restored._journal.records[original_attempt_key]
            self.assertEqual(settled["status"], "failed")
            self.assertEqual(settled["error"], {"code": "stop-unknown"})
        else:
            calls = list(restored._calls.values())
            self.assertEqual(len(calls), 2)  # cached end and original fetch
            original_calls = [call for call in calls if call["turnId"] == original_turn]
            self.assertEqual(len(original_calls), 1)
            if boundary == "invalid-tool":
                self.assertEqual(original_calls[0]["status"], "failed")
                self.assertEqual(original_calls[0]["error"]["code"], "invalid-arguments")
        if mixed_attempt_keys:
            self.assertEqual(restored._journal.records["attempt:" + request_ref]["status"],
                             "pending")
        await self.server.close()
        self.server = None

    async def test_root_model_attempt_is_charged_after_rebuild(self):
        await self.check_recovery("workflow", "model")

    async def test_root_old_tool_turn_is_charged_after_rebuild(self):
        await self.check_recovery("workflow", "tool")

    async def test_loop_model_attempt_is_charged_in_original_round(self):
        await self.check_recovery("loop", "model")

    async def test_loop_old_tool_turn_is_charged_in_original_round(self):
        await self.check_recovery("loop", "tool")

    async def test_failed_undispatched_tools_still_spend_recovery_allowance(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                await self.check_recovery(kind, "invalid-tool")

    async def test_mixed_attempt_keys_leave_exactly_one_call_remaining(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                await self.check_recovery(
                    kind, "model", model_allowance=2, mixed_attempt_keys=True)


class ScopedBudgetSelectionTests(unittest.TestCase):
    """Adversarial ownership and attempt identities at the budget consumers."""

    def carrier(self, scope):
        key = checkpoint.investigation_key("lookup", scope)
        records = {"turn:current": {"requestId": "original"}}
        calls = {}

        def request(ref, turn, *, purpose="answer", origin="investigation",
                    submission="original", conversation=key):
            records["request:" + ref] = {
                "purpose": purpose, "origin": origin,
                "owner": {"submissionId": submission, "conversationKey": conversation,
                          "turnId": turn}}
            records["attempt:" + ref + ":1"] = {"number": 1, "status": "pending"}
            calls[ref] = {"turnId": turn, "status": "not-executed"}

        # Each dispatched answer attempt charges separately, including lost
        # outcomes. A never-dispatched frozen request charges no model attempt.
        request("answer:one", "old-one")
        records["attempt:answer:one:1"].update(
            status="failed", error={"code": "stop-unknown"})
        records["attempt:answer:one:2"] = {"number": 2, "status": "pending"}
        request("answer-two", "old-two", origin="loop-round")
        records["attempt:answer-two:1"]["status"] = "succeeded"
        records["attempt:answer-two"] = {"number": 1, "status": "pending"}
        records["request:frozen-only"] = dict(records["request:answer-two"])
        # An ask or a summary charges this conversation only inside the turns
        # it already ran; these two sit in turns of their own.
        request("ask", "ask-turn", purpose="ask")
        request("summary", "summary-turn", purpose="summary")
        request("child", "child-turn", origin="child-workflow")
        request("sibling", "sibling-turn", conversation=key + "-sibling")
        request("ancestor", "ancestor-turn", submission="ancestor")
        request("other-round", "round-turn",
                conversation=checkpoint.investigation_key("lookup", "r99"))
        request("direct", "direct-turn", conversation=None)
        calls["current"] = {"turnId": "current", "status": "failed"}
        return SimpleNamespace(
            session=SimpleNamespace(_turns={"current": records["turn:current"]}),
            _journal=SimpleNamespace(records=records),
            channel=SimpleNamespace(limits={}), record_key=key, turn_id="current",
            conversation={"key": key}, _calls=calls)

    def test_model_budget_counts_attempts_and_excludes_other_work(self):
        for scope in ("", "r1", str(uuid4())):
            with self.subTest(scope=scope):
                carrier = self.carrier(scope)
                record = {"requestId": "original", "turnId": "current"}
                carrier.channel.limits["maxModelCalls"] = 3
                with self.assertRaises(ServiceError) as raised:
                    take_model_call(carrier, record)
                self.assertEqual(raised.exception.code, "model-limit")
                carrier.channel.limits["maxModelCalls"] = 4
                take_model_call(carrier, record)

    def test_tool_budget_uses_prior_answer_turns_plus_current_turn(self):
        for scope in ("", "r1", str(uuid4())):
            with self.subTest(scope=scope):
                carrier = self.carrier(scope)
                records = carrier._journal.records
                self.assertEqual(checkpoint.investigation_turns(
                    records, carrier.record_key, "current"),
                    {"old-one", "old-two", "current"})
                carrier.channel.limits["maxToolCalls"] = 3
                self.assertTrue(_over_limit(carrier, "current", [{}]))
                carrier.channel.limits["maxToolCalls"] = 4
                self.assertFalse(_over_limit(carrier, "current", [{}]))
