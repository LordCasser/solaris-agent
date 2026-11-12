"""S3 workflow continuation through real admission, rewind and cold recovery."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel, define_tool,
                           define_workflow_channel)
from solaris_agent.records import checkpoint
from solaris_agent.session import continuation, history

from .fakes import PRINCIPAL, PROVIDER
from .test_workflow import (END_SCHEMA, FETCH_SCHEMA, ScriptProtocol,
                            text_result, tool_result)


class PausedProtocol(ScriptProtocol):
    """Commit scripted results, then hold the next actual model dispatch."""

    def __init__(self, results=()):
        super().__init__(results)
        self.started = asyncio.Event()

    async def _stream(self):
        if self._results:
            yield dict(self._results.pop(0))
        else:
            self.started.set()
            await asyncio.Event().wait()


class WorkflowContinuationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-continuation-")
        self.data_dir = Path(self.temp.name)
        self.server = None
        self.parsed = []

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self.temp.cleanup()

    def channel(self, advance, *, tools=False, limits=None):
        def initial(content):
            self.parsed.append(content)
            return {"original": content}
        probe = {"model": "prov/text", "instructions": "Investigate.",
                 "end": END_SCHEMA}
        if tools:
            probe["tools"] = ["fetch"]
        return define_workflow_channel(
            name="flow", version="1", initial=initial, advance=advance,
            execute={"configurations": {
                "probe": probe,
                "ask": {"model": "prov/text", "instructions": "Ask."}}},
            limits=limits)

    def create(self, channel, protocol=None, *, session_id=None,
               authorize=None, registered=()):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            protocol=protocol or ScriptProtocol([]),
            authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            registered_tools=list(registered))
        return self.server.create_session(
            channel=channel.name, session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    def path(self, session):
        return self.data_dir / session.channel.name / (session.session_id + ".jsonl")

    def unchanged(self, session):
        return (session._journal.seq, self.path(session).read_bytes(),
                dict(session._journal.records["current"]),
                tuple(session._inputs), tuple(session._submissions),
                session._active)

    async def rejected(self, session, code, *, request_id="new", branch_id=None):
        before = self.unchanged(session)
        with self.assertRaises(ServiceError) as raised:
            await session.continue_workflow(request_id=request_id,
                                            branch_id=branch_id)
        self.assertEqual(raised.exception.code, code)
        self.assertEqual(self.unchanged(session), before)

    def fork(self, session, *, point=None, operation_id="fork"):
        points = session.safe_points()["items"]
        point = point or next(item for item in points
                              if item["kind"] == "workflow-checkpoint")
        return session.rewind(
            operation_id=operation_id, point_id=point["pointId"],
            expected_head=dict(session._journal.records["current"]))["branch"]

    async def test_checkpoint_progress_and_original_identity_survive_sibling_forks(self):
        seen = []

        def advance(state, ctx):
            seen.append((ctx._record["requestId"], state))
            if not state["saved"]:
                ctx.save({"phase": "A3"})
            else:
                if ctx._record["requestId"] == "A":
                    ctx.save({"phase": "A4"})
                ctx.finish(state["saved"])

        session = self.create(self.channel(advance))
        original = await session.submit(request_id="A", content="original text")
        original_result = await original.wait()
        point = next(item for item in session.safe_points()["items"]
                     if item["kind"] == "workflow-checkpoint")
        original_record = dict(session._journal.records["input:A"])
        branch = self.fork(session, point=point)
        inherited = history.snapshot(session, branch["branchId"], branch["head"])
        expected = inherited.records["workflow"]
        self.assertFalse(session.recover())
        continued = await session.continue_workflow(
            request_id="B", branch_id=branch["branchId"])
        admission = json.loads(self.path(session).read_text().splitlines()[-1])
        ids = {change["id"] for change in admission["changes"]}
        self.assertTrue({"input:B", "workflow", "current"} <= ids)
        self.assertEqual(len([key for key in ids if key.startswith("node:")]), 1)
        accepted = session._journal.records["input:B"]
        self.assertEqual(accepted["content"], "original text")
        self.assertEqual(accepted["continuation"],
                         {"requestId": "A", "head": branch["head"]})
        workflow = session._workflow
        self.assertEqual({key: value for key, value in workflow.items()
                          if key != "scope"}, expected)
        self.assertEqual(len(workflow["scope"]), 36)
        self.assertNotIn("round", workflow)
        self.assertEqual(await continued.wait(),
                         {"status": "completed", "output": {"1": {"phase": "A3"}}})
        self.assertEqual(session._journal.records["input:A"], original_record)
        self.assertIs(await session.continue_workflow(request_id="A", branch_id=[]),
                      original)
        self.assertEqual(await original.wait(), original_result)
        # B is now physically last, but C's selected prefix contains only A.
        second = self.fork(session, point=point, operation_id="fork-again")
        final = await session.continue_workflow(
            request_id="C", branch_id=second["branchId"])
        self.assertEqual(session._journal.records["input:C"]["continuation"]["requestId"],
                         "A")
        self.assertEqual((await final.wait())["output"], {"1": {"phase": "A3"}})
        self.assertEqual(self.parsed, ["original text"])
        self.assertEqual([state["saved"] for request_id, state in seen
                          if request_id in ("B", "C")],
                         [{"1": {"phase": "A3"}}, {"1": {"phase": "A3"}}])

    async def test_idempotency_validation_and_reentrant_authority_leave_no_write(self):
        def advance(state, ctx):
            if not state["saved"]:
                ctx.save("A3")
            else:
                ctx.finish("done")

        decision = [True]
        session = self.create(self.channel(advance), authorize=lambda access: (
            decision[0] if access["action"] == "read" else True))
        root = session._journal.records["current"]["branchId"]
        await self.rejected(session, "invalid-input", branch_id=root)
        original = await session.submit(request_id="A", content="input")
        await original.wait()
        point = next(item for item in session.safe_points()["items"]
                     if item["kind"] == "workflow-checkpoint")
        branch = self.fork(session, point=point)
        for value in (None, "", [], {}, False):
            await self.rejected(session, "invalid-branch-id", branch_id=value)
        await self.rejected(session, "stale-branch", branch_id=root)
        await self.rejected(session, "stale-branch", branch_id="unknown")
        await self.rejected(session, "invalid-request-id", request_id="bad/id",
                            branch_id=branch["branchId"])
        for value, code in ((False, "forbidden"),
                            (None, "authorization-unavailable")):
            decision[0] = value
            await self.rejected(session, code, request_id="A", branch_id=[])
            await self.rejected(session, code, branch_id=branch["branchId"])
        decision[0] = True
        before = self.unchanged(session)
        self.assertIs(await session.continue_workflow(request_id="A", branch_id=[]),
                      original)
        self.assertEqual(self.unchanged(session), before)

        switched = []
        def reentrant(access):
            if access["action"] == "read" and not switched:
                switched.append(True)
                self.fork(session, operation_id="during-auth")
            return True
        session.authorize = reentrant
        before_inputs = tuple(session._inputs)
        with self.assertRaises(ServiceError) as raised:
            await session.continue_workflow(request_id="stale", branch_id=branch["branchId"])
        self.assertEqual(raised.exception.code, "stale-branch")
        self.assertEqual(tuple(session._inputs), before_inputs)
        self.assertNotIn("stale", session._submissions)
        session.authorize = lambda _access: True
        current = session._journal.records["current"]["branchId"]
        winning = []
        def admit_during_read(access):
            if access["action"] == "read" and not winning:
                winning.append(None)
                nested = session.continue_workflow(request_id="B", branch_id=current)
                try:
                    nested.send(None)
                except StopIteration as completed:
                    winning[0] = completed.value
            return True
        session.authorize = admit_during_read
        with self.assertRaises(ServiceError) as raised:
            await session.continue_workflow(request_id="racing", branch_id=current)
        self.assertEqual(raised.exception.code, "input-limit")
        self.assertNotIn("racing", session._submissions)
        self.assertNotIn("input:racing", session._journal.records)
        admitted = winning[0]
        await self.rejected(session, "input-limit", request_id="duplicate", branch_id=current)
        await admitted.wait()
        await self.rejected(session, "input-limit", request_id="after", branch_id=current)
        self.assertIs(await session.continue_workflow(request_id="B", branch_id=[]), admitted)

        drives = []
        original_drive = session._drive
        original_now = continuation.now

        def count_drive(submission, record):
            drives.append((submission, dict(record)))
            original_drive(submission, record)

        session._drive = count_drive
        try:
            for suffix, final_read, expected_code in (
                    ("allowed", True, None),
                    ("denied", False, "forbidden"),
                    ("unknown", None, "authorization-unavailable")):
                session.authorize = lambda _access: True
                continuation.now = original_now
                fresh = self.fork(
                    session, point=point, operation_id="same-id-" + suffix)
                current = fresh["branchId"]
                request_id = "same-id-" + suffix
                decision = [True]
                nested = []
                nested_state = []
                read_results = []
                entered = [False]
                staged = [0]

                def staging_now():
                    instant = original_now()
                    staged[0] += 1
                    if staged[0] == 2:
                        decision[0] = final_read
                    return instant

                continuation.now = staging_now

                def reenter_same_id(access):
                    if access["action"] != "read":
                        return True
                    read_results.append(decision[0])
                    if not entered[0]:
                        entered[0] = True
                        inner = session.continue_workflow(
                            request_id=request_id, branch_id=current)
                        try:
                            inner.send(None)
                        except StopIteration as completed:
                            nested.append(completed.value)
                        else:
                            self.fail("inner continuation did not finish admission")
                        nested_state.append((
                            self.unchanged(session), dict(session._workflow),
                            dict(session._journal.records["workflow"]),
                            dict(session._journal.records["input:" + request_id]),
                            len(drives)))
                    return decision[0]

                session.authorize = reenter_same_id
                drive_count = len(drives)
                if expected_code is None:
                    outer = await session.continue_workflow(
                        request_id=request_id, branch_id=current)
                    self.assertIs(outer, nested[0])
                else:
                    with self.assertRaises(ServiceError) as raised:
                        await session.continue_workflow(
                            request_id=request_id, branch_id=current)
                    self.assertEqual(raised.exception.code, expected_code)

                self.assertTrue(entered[0])
                self.assertEqual(staged[0], 2)
                self.assertEqual(read_results, [True, True, final_read])
                self.assertEqual(len(nested), 1)
                self.assertIs(session._submissions[request_id], nested[0])
                self.assertEqual(
                    [record["requestId"] for record in session._inputs.values()
                     if record.get("branchId") == current], [request_id])
                self.assertEqual(len(drives), drive_count + 1)
                self.assertEqual(
                    (self.unchanged(session), dict(session._workflow),
                     dict(session._journal.records["workflow"]),
                     dict(session._journal.records["input:" + request_id]),
                     len(drives)), nested_state[0])
                self.assertEqual(len(session._workflow["scope"]), 36)
                await nested[0].wait()
        finally:
            continuation.now = original_now
            session._drive = original_drive
            session.authorize = lambda _access: True

        # An old ID remains readable even through a different kind's continuation API.
        await self.server.close()
        self.server = None
        generation = define_generation_channel(name="gen", version="1",
                                                model="prov/text", instructions="Answer.")
        other = self.create(generation)
        with self.assertRaises(ServiceError) as raised:
            await other.continue_workflow(request_id="new", branch_id=current)
        self.assertEqual(raised.exception.code, "unsupported-capability")

    async def test_adopted_cache_is_reused_and_new_investigation_uses_short_scope(self):
        long_key = "k" * 64
        async def advance(state, ctx):
            if not state["saved"]:
                text = await ctx.request("cached", "ask", "original sample")
                candidate = await ctx.investigate("adopted", "probe", "old")
                ctx.save({"text": text, "candidate": candidate})
            elif ctx._record["requestId"] == "A":
                await ctx.investigate("suffix", "probe", "A4 only")
                ctx.finish("A")
            else:
                self.assertEqual(await ctx.request("cached", "ask", "never sample"), "cached")
                self.assertEqual(await ctx.investigate("adopted", "probe", "never rerun"),
                                 {"answer": "adopted"})
                ctx.finish(await ctx.investigate(long_key, "probe", "new branch"))

        protocol = ScriptProtocol([
            text_result("cached"), tool_result(("end", '{"answer":"adopted"}')),
            tool_result(("end", '{"answer":"A4"}')),
            tool_result(("end", '{"answer":"new"}'))])
        session = self.create(self.channel(advance, limits={"maxModelCalls": 1,
                                                           "maxToolCalls": 1}), protocol)
        original = await session.submit(request_id="A", content="input")
        self.assertEqual((await original.wait())["status"], "completed")
        old = dict(session._journal.records["conversation:investigation:adopted"])
        attempts = {key: value for key, value in session._journal.records.items()
                    if key.startswith("attempt:")}
        branch = self.fork(session)
        # A long admitted id must never become the investigation namespace.
        continued = await session.continue_workflow(request_id="B" * 120,
                                                    branch_id=branch["branchId"])
        scope = session._workflow["scope"]
        self.assertEqual((await continued.wait())["output"], {"answer": "new"})
        self.assertEqual(protocol.calls, 4)
        self.assertEqual(session._journal.records["conversation:investigation:adopted"], old)
        self.assertEqual(session._workflow["investigations"]["adopted"]["conversationKey"],
                         "conversation:investigation:adopted")
        self.assertNotIn("suffix", session._workflow["investigations"])
        new_key = checkpoint.investigation_key(long_key, scope)
        self.assertLessEqual(len(new_key), 128)
        self.assertIn(new_key, session._journal.records)
        self.assertEqual(checkpoint.scope_of({"scope": scope, "round": 99}), scope)
        for key, value in attempts.items():
            self.assertEqual(session._journal.records[key], value)

    async def test_inherited_facts_keep_original_resources_and_exclude_a4(self):
        refs = {}
        read_decision = {}
        reads = []
        def fetch(context):
            refs[context["arguments"]["q"]] = context["callRef"]
            return {"answer": context["arguments"]["q"]}
        tool = define_tool(name="fetch", description="Fetch.", parameters=FETCH_SCHEMA,
                           parse=lambda value: {**value, "padding": "p" * 70000},
                           sources=["research"], execute=fetch)
        def authorize(access):
            if access["action"] == "read" and access.get("tool", {}).get("name") == "fetch":
                reads.append(access)
                return read_decision.get(access["tool"]["arguments"]["q"], True)
            return True
        async def advance(state, ctx):
            if not state["saved"]:
                ctx.save(await ctx.investigate("adopted", "probe", "A3"))
            elif ctx._record["requestId"] == "A":
                ctx.finish(await ctx.investigate("suffix", "probe", "A4"))
            else:
                self.assertEqual(ctx.tool_facts(refs["A3"])["prepared"], old_call["prepared"])
                self.assertEqual(ctx.read_tool_value(refs["A3"]), {"answer": "A3"})
                before = len(reads)
                for callback in (ctx.tool_facts, ctx.read_tool_value):
                    with self.assertRaises(ServiceError) as raised:
                        callback(refs["A4"])
                    self.assertEqual(raised.exception.code, "invalid-workflow-call")
                self.assertEqual(len(reads), before)
                for value, code in ((False, "forbidden"),
                                    (None, "authorization-unavailable")):
                    read_decision["A3"] = value
                    for callback in (ctx.tool_facts, ctx.read_tool_value):
                        with self.assertRaises(ServiceError) as raised:
                            callback(refs["A3"])
                        self.assertEqual(raised.exception.code, code)
                read_decision["A3"] = True
                ctx.finish("B")
        protocol = ScriptProtocol([
            tool_result(("fetch", '{"q":"A3"}')),
            tool_result(("end", '{"answer":"A3"}')),
            tool_result(("fetch", '{"q":"A4"}')),
            tool_result(("end", '{"answer":"A4"}'))])
        session = self.create(self.channel(advance, tools=True), protocol,
                              registered=[tool], authorize=authorize)
        original = await session.submit(request_id="A", content="input")
        self.assertEqual((await original.wait())["status"], "completed")
        old_call = dict(session._journal.records["call:" + refs["A3"]])
        branch = self.fork(session)
        for value, code in ((False, "forbidden"),
                            (None, "authorization-unavailable")):
            read_decision["A3"] = value
            await self.rejected(session, code, branch_id=branch["branchId"])
        read_decision.update({"A3": True, "A4": False})
        reads.clear()
        continued = await session.continue_workflow(request_id="B", branch_id=branch["branchId"])
        self.assertEqual(await continued.wait(), {"status": "completed", "output": "B"})
        self.assertTrue(reads)
        self.assertTrue(all(access["tool"]["arguments"] == {"q": "A3", "padding": "p" * 70000}
                            and access["sources"] == ["research"] for access in reads))
        self.assertEqual(session._journal.records["call:" + refs["A3"]], old_call)
        self.assertEqual(old_call["requestId"], "A")
        self.assertEqual(protocol.calls, 4)

    async def test_empty_branch_cold_recover_waits_and_accepted_recover_keeps_scope(self):
        entered = asyncio.Event()
        release = asyncio.Event()
        seen = []
        async def advance(state, ctx):
            seen.append(ctx._record["requestId"])
            if not state["saved"]:
                ctx.save("A3")
            elif ctx._record["requestId"] == "A":
                ctx.finish("A4")
            else:
                if "2" not in state["saved"]:
                    ctx.save(await ctx.investigate("new", "probe", "B"))
                    entered.set()
                    await release.wait()
                ctx.finish("B")
        channel = self.channel(advance, limits={"maxModelCalls": 1, "maxToolCalls": 1})
        session = self.create(channel)
        original = await session.submit(request_id="A", content="input")
        await original.wait()
        branch = self.fork(session)
        await self.server.close()
        self.server = None
        protocol = ScriptProtocol([tool_result(("end", '{"answer":"B"}'))])
        restored = self.create(channel, protocol, session_id=session.session_id)
        before = self.unchanged(restored)
        seen_before = list(seen)
        self.assertFalse(restored.recover())
        restored.view()
        restored.safe_points()
        self.assertEqual(seen, seen_before)
        self.assertEqual(protocol.calls, 0)
        self.assertEqual(self.unchanged(restored), before)
        continued = await restored.continue_workflow(request_id="B", branch_id=branch["branchId"])
        accepted = dict(restored._journal.records["input:B"])
        scope = restored._workflow["scope"]
        await self.server.close()
        self.server = None
        self.assertEqual(protocol.calls, 0)
        recovered = self.create(channel, protocol, session_id=session.session_id)
        self.assertEqual(recovered._recovering[1]["requestId"], "B")
        self.assertEqual(recovered._workflow["scope"], scope)
        self.assertEqual(recovered._journal.records["input:B"], accepted)
        self.assertTrue(recovered.recover())
        await asyncio.wait_for(entered.wait(), 1)
        self.assertEqual(protocol.calls, 1)
        await self.server.close()
        self.server = None
        last_protocol = ScriptProtocol([])
        last = self.create(channel, last_protocol, session_id=session.session_id)
        self.assertTrue(last.recover())
        result = await last.continue_workflow(request_id="B", branch_id=[])
        self.assertEqual(await result.wait(), {"status": "completed", "output": "B"})
        terminal = last._journal.records["input:B"]
        for field in ("acceptedAt", "continuation", "branchId"):
            self.assertEqual(terminal[field], accepted[field])
        self.assertNotIn("deadlineAt", terminal)
        self.assertEqual(last._workflow["scope"], scope)
        self.assertEqual(last_protocol.calls, 0)
        self.assertEqual(seen.count("A"), 2)
        self.assertEqual(seen.count("B"), 2)
        await self.check_recovered_budget(
            {"maxModelCalls": 1}, (), "model-limit", 0)
        await self.check_recovered_budget(
            {"maxToolCalls": 1},
            [tool_result(("fetch", '{"q":"B"}'))], "tool-limit", 1)

    async def check_recovered_budget(self, limits, first, expected_code, dispatches):
        """A replaced recovery turn must keep its scoped investigation spend."""
        await self.server.close()
        self.server = None
        async def advance(state, ctx):
            if not state["saved"]:
                ctx.save("A3")
            elif ctx._record["requestId"] == "A":
                ctx.finish("A4")
            else:
                ctx.finish(await ctx.investigate("new", "probe", "B"))
        executions = []
        tool = define_tool(name="fetch", description="Fetch.", parameters=FETCH_SCHEMA,
                           execute=lambda value: executions.append(value) or {"ok": True})
        channel = self.channel(advance, tools=True, limits=limits)
        protocol = PausedProtocol(first)
        session = self.create(channel, protocol, registered=[tool])
        original = await session.submit(request_id="A", content="input")
        await original.wait()
        branch = self.fork(session)
        await session.continue_workflow(request_id="B", branch_id=branch["branchId"])
        scope = session._workflow["scope"]
        accepted = dict(session._journal.records["input:B"])
        await asyncio.wait_for(protocol.started.wait(), 1)
        calls = {key: value for key, value in session._journal.records.items()
                 if key.startswith("call:")}
        attempts = {key: value for key, value in session._journal.records.items()
                    if key.startswith("attempt:")}
        await self.server.close()
        self.server = None
        after = ScriptProtocol([tool_result(("end", '{"answer":"extra"}'))])
        restored = self.create(channel, after, session_id=session.session_id,
                               registered=[tool])
        self.assertTrue(restored.recover())
        continued = await restored.continue_workflow(request_id="B", branch_id=[])
        self.assertEqual(await continued.wait(),
                         {"status": "failed", "code": expected_code})
        self.assertEqual(after.calls, dispatches)
        self.assertEqual(len(executions), len(first))
        self.assertEqual(restored._workflow["scope"], scope)
        self.assertEqual(restored._journal.records["input:B"]["acceptedAt"],
                         accepted["acceptedAt"])
        for key, value in calls.items():
            self.assertEqual(restored._journal.records[key], value)
        for key, value in attempts.items():
            settled = restored._journal.records[key]
            if value["status"] == "pending":
                self.assertEqual(settled["status"], "failed")
                self.assertEqual(settled["error"], {"code": "stop-unknown"})
                self.assertEqual(
                    {field: settled[field] for field in value if field != "status"},
                    {field: value[field] for field in value if field != "status"})
                self.assertIn("finishedAt", settled)
            else:
                self.assertEqual(settled, value)
        self.assertEqual({key for key in restored._journal.records if key.startswith("call:")},
                         set(calls))

    async def test_real_journal_rejection_registers_no_dead_handle(self):
        def advance(state, ctx):
            if not state["saved"]:
                ctx.save("s" * 360_000)
            else:
                ctx.finish("done")
        session = self.create(self.channel(advance))
        # Input and checkpoint each fit; inheriting both exceeds one line.
        original = await session.submit(
            request_id="A", content="c" * 360_000)
        self.assertEqual((await original.wait())["status"], "completed")
        self.assertTrue(all(len(line) <= 1024 * 1024 for line in
                            self.path(session).read_bytes().splitlines(True)))
        branch = self.fork(session)
        before = self.unchanged(session)
        records = session._journal.snapshot()
        workflow = session._workflow
        for _ in range(2):
            with self.assertRaises(ServiceError) as raised:
                await session.continue_workflow(
                    request_id="refused", branch_id=branch["branchId"])
            self.assertEqual((raised.exception.code, raised.exception.status),
                             ("record-too-large", 413))
            self.assertEqual(self.unchanged(session), before)
            self.assertEqual(session._journal.snapshot(), records)
            self.assertIs(session._workflow, workflow)
            self.assertNotIn("input:refused", session._journal.records)
            self.assertNotIn("refused", session._submissions)
        self.assertEqual(self.parsed, ["c" * 360_000])
        # The smaller workflow-start prefix can still accept and run normally.
        start = next(item for item in session.safe_points()["items"]
                     if item["kind"] == "workflow-start")
        smaller = self.fork(session, point=start, operation_id="smaller")
        valid = await session.continue_workflow(
            request_id="B", branch_id=smaller["branchId"])
        self.assertEqual((await valid.wait())["status"], "completed")
