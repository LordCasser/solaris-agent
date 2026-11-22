"""Round hands consumers the adopted request, without mutating model results."""

import asyncio
import copy
import tempfile
import unittest
from contextlib import ExitStack, contextmanager
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel
from solaris_agent.core.execution import interactive
from solaris_agent.core.execution import round as model_round
from solaris_agent.core.execution.workflow import investigation

from . import test_compaction_trigger as compact
from .fakes import PRINCIPAL, PROVIDER, PendingProtocol
from . import test_response_adoption as adoption
from .test_workflow import ScriptProtocol, tool_result


class RoundResponseHandoffTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-round-handoff-")
        self.servers = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await server.close()
        self.temp.cleanup()

    def create(self, protocol, *, channel=None, provider=PROVIDER):
        channel = channel or define_interactive_channel(
            name="flow", version="1", model="prov/text", instructions="Main.")
        server = create_agent_server(
            data_dir=Path(self.temp.name) / str(uuid4()), channels=[channel],
            providers=[provider], protocol=protocol, authorize=lambda _: True,
            resolve_credential=lambda *_: "secret")
        self.servers.append(server)
        return server.create_session(channel=channel.name, principal=PRINCIPAL,
                                     session_id=str(uuid4()))

    @contextmanager
    def capture(self):
        """Observe the actual handle argument and run_attempt return object."""
        handed, returned = [], []
        run_attempt = model_round.run_attempt

        async def attempt(*args, **kwargs):
            result = await run_attempt(*args, **kwargs)
            returned.append((result, copy.deepcopy(result)))
            return result

        async def run(carrier, source, entry, record, specs, handle, fail):
            async def receive(result, *, request=None):
                session = getattr(carrier, "session", carrier)
                reference = result.get("responseRef")
                if reference is not None:
                    stored = session._journal.records["request:" + reference]
                    self.assertEqual(stored["purpose"], "answer")
                    self.assertEqual(stored["result"], {
                        field: result[field]
                        for field in ("text", "blocks", "stop")})
                handed.append(result)
                if request is None:
                    return await handle(result)
                return await handle(result, request=request)

            return await model_round.run_round(
                carrier, source, entry, record, specs, receive, fail)

        with ExitStack() as stack:
            stack.enter_context(mock.patch.object(model_round, "run_attempt",
                                                  side_effect=attempt))
            for caller in (interactive, investigation):
                stack.enter_context(mock.patch.object(caller, "run_round",
                                                      side_effect=run))
            yield handed, returned
        for result, original in returned:
            self.assertEqual(result, original)
            self.assertNotIn("responseRef", result)
        for result, (original, _) in zip(handed, returned):
            self.assertIsNot(result, original)
            self.assertEqual({key: value for key, value in result.items()
                              if key != "responseRef"}, original)

    async def test_main_and_investigation_receive_original_result_fields(self):
        for kind in ("interactive", "workflow"):
            with self.subTest(kind=kind):
                events = [adoption.content("original", marker={"kept": True})]
                channel = adoption.ResponseAdoptionTests.channel(self, kind)
                if kind == "workflow":
                    events.append(adoption.content(
                        "", "tools", toolCalls=tool_result(
                            ("end", '{"answer":"found"}'))["toolCalls"]))
                before = copy.deepcopy(events)
                session = self.create(ScriptProtocol(events), channel=channel)
                with self.capture() as (handed, returned):
                    result = await (await session.submit(
                        request_id="original", content="go")).wait()
                self.assertEqual(result["status"], "completed")
                self.assertEqual(len(handed), len(events))
                self.assertTrue(all("responseRef" in item for item in handed))
                self.assertEqual(handed[0]["marker"], {"kept": True})
                if kind == "workflow":
                    self.assertEqual(handed[1]["toolCalls"],
                                     before[1]["toolCalls"])
                self.assertEqual(events, before)
                self.assertEqual(len(returned), len(events))

    async def test_compaction_hands_replacement_not_source_or_summary(self):
        event = adoption.content("done")
        protocol = compact.ScriptedProtocol(
            [compact.REPLY, compact.SUMMARY, event])
        session = self.create(protocol, provider=compact.PROVIDER)
        with self.capture() as (handed, returned):
            await (await session.submit(request_id="first", content="q")).wait()
            result = await (await session.submit(
                request_id="second", content=compact.QUESTION)).wait()
        self.assertEqual(result, {"status": "completed", "output": "done"})
        [span] = [value for key, value in session._journal.records.items()
                  if key.startswith("compaction:")]
        self.assertEqual(handed[-1]["responseRef"], span["replacement"])
        self.assertNotIn(handed[-1]["responseRef"],
                         (span["source"], span["summary"]))
        self.assertEqual(len(handed), 2)
        self.assertEqual(len(returned), 2)
        self.assertNotIn("responseRef", event)

    async def test_cancelled_late_main_pairs_without_unadopted_reference(self):
        protocol = PendingProtocol(swallow_cancel=True)
        session = self.create(protocol)
        with self.capture() as (handed, _):
            submission = await session.submit(request_id="original", content="go")
            await asyncio.wait_for(protocol.started.wait(), 1)
            await session.cancel()
            self.assertTrue(await submission._join(1))
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        self.assertEqual(len(handed), 1)
        self.assertNotIn("responseRef", handed[0])
        self.assertTrue(all("result" not in value
                            for key, value in session._journal.records.items()
                            if key.startswith("request:")))

    async def test_close_never_hands_unadopted_result(self):
        protocol = PendingProtocol(swallow_cancel=True)
        session = self.create(protocol)
        with self.capture() as (handed, _):
            submission = await session.submit(request_id="original", content="go")
            await asyncio.wait_for(protocol.started.wait(), 1)
            await self.servers[-1].close()
        self.assertEqual(handed, [])
        self.assertTrue(submission._task.cancelled())

    async def test_bound_invocation_rejects_unadopted_result(self):
        channel = adoption.ResponseAdoptionTests.channel(self, "workflow")
        protocol = ScriptProtocol([adoption.content("", "tools", toolCalls=tool_result(
            ("end", '{"answer":"found"}'))["toolCalls"])])
        session = self.create(protocol, channel=channel)
        record_attempt = session._record_attempt

        def reject(request_id, reference, attempt):
            if attempt["status"] == "succeeded":
                return False
            return record_attempt(request_id, reference, attempt)

        with self.capture() as (handed, returned), mock.patch.object(
                session, "_record_attempt", side_effect=reject):
            submission = await session.submit(request_id="original", content="go")
            self.assertTrue(await submission._join(1))
        self.assertEqual(handed, [])
        self.assertEqual(len(returned), 1)
        self.assertTrue(all("result" not in value
                            for key, value in session._journal.records.items()
                            if key.startswith("request:")))

    async def test_revoked_phase_never_hands_protocol_result(self):
        contexts = []
        channel = adoption.ResponseAdoptionTests.channel(self, "workflow")
        advance = channel.advance

        async def remember(state, ctx):
            contexts.append(ctx)
            await advance(state, ctx)

        channel.advance = remember
        protocol = adoption.Metered(ScriptProtocol([adoption.content("late")]))
        protocol.before_result = lambda: contexts[0]._revoke()
        session = self.create(protocol, channel=channel)
        with self.capture() as (handed, _):
            submission = await session.submit(request_id="original", content="go")
            self.assertTrue(await submission._join(1))
        self.assertEqual(handed, [])
        self.assertTrue(all("result" not in value
                            for key, value in session._journal.records.items()
                            if key.startswith("request:")))
