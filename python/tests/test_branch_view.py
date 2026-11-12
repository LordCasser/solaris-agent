"""Current-branch Session.view projections through real session APIs."""

import asyncio
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (create_agent_server, define_generation_channel,
                           define_loop_channel, define_workflow_channel)

from .fakes import (FakeProtocol, PRINCIPAL, PROVIDER,
                    make_interactive_server)
from .test_interactive import GatedProtocol


class BranchViewTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-branch-view-")
        self.data_dir = Path(self.temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self.temp.cleanup()

    def path(self, session):
        return (self.data_dir / session.channel.name
                / (session.session_id + ".jsonl"))

    def read_only_view(self, session, actions):
        before_seq = session._journal.seq
        before_bytes = self.path(session).read_bytes()
        actions.clear()
        view = session.view()
        self.assertEqual(actions, ["read"])
        self.assertEqual(session._journal.seq, before_seq)
        self.assertEqual(self.path(session).read_bytes(), before_bytes)
        return view

    async def test_empty_interactive_branch_does_not_show_ancestor_result(self):
        actions = []
        protocol = GatedProtocol(["A answer", "B answer"])
        protocol.release.set()
        self.server = make_interactive_server(
            self.data_dir, protocol,
            authorize=lambda access: actions.append(access["action"]) or True)
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        original = await session.submit(request_id="A", content="branch A")
        original_result = await original.wait()
        point = next(item for item in session.safe_points()["items"]
                     if item["kind"] == "interactive-turn")
        fork = session.rewind(
            operation_id="fork-empty", point_id=point["pointId"],
            expected_head=dict(session._journal.records["current"]))
        expected_branch = dict(fork["branch"])

        view = self.read_only_view(session, actions)
        self.assertEqual(view["status"], "open")
        self.assertEqual(view["branch"], {
            "branchId": expected_branch["branchId"],
            "head": expected_branch["head"],
        })
        self.assertFalse(view["active"])
        empty_current = dict(session._journal.records["current"])
        view["branch"]["head"] = "caller-change"
        self.assertEqual(session._journal.records["current"], empty_current)
        self.assertEqual(await original.wait(), original_result)

        protocol.started = asyncio.Event()
        protocol.release = asyncio.Event()
        running = await session.submit(request_id="B1", content="branch B")
        await asyncio.wait_for(protocol.started.wait(), 1)
        queued = await session.submit(request_id="B2", content="queued B")
        view = self.read_only_view(session, actions)
        self.assertEqual(view["status"], "running")
        self.assertEqual(view["branch"], session._journal.records["current"])
        self.assertTrue(view["active"])

        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await running.wait(), {"status": "cancelled"})
        self.assertEqual(await queued.wait(), {
            "status": "discarded", "code": "cancelled"})
        view = self.read_only_view(session, actions)
        self.assertEqual(view["status"], "cancelled")
        self.assertEqual(view["branch"], session._journal.records["current"])
        self.assertFalse(view["active"])
        self.assertEqual(await original.wait(), original_result)

    async def test_workflow_branch_activity_and_non_timeline_shapes(self):
        actions = []
        entered = asyncio.Event()
        release = asyncio.Event()

        async def advance(state, context):
            if not state["saved"]:
                context.save({"stage": "checkpoint"})
            elif context._record["requestId"] == "A":
                context.finish("A done")
            else:
                entered.set()
                await release.wait()
                context.finish("B done")

        configurations = {"configurations": {
            "ask": {"model": "prov/text", "instructions": "Ask."}}}
        workflow = define_workflow_channel(
            name="flow", version="1", execute=configurations,
            initial=lambda content: {"value": content}, advance=advance)
        generation = define_generation_channel(
            name="gen", version="1", model="prov/text", instructions="Answer.")

        def finish_loop(checkpoint, context):
            context.finish({"value": checkpoint["state"]["value"]})

        loop = define_loop_channel(
            name="tick", version="1", interval_ms=3600000,
            execute=configurations, initial=lambda content: {"value": content},
            advance=finish_loop)

        def make_server(protocol):
            return create_agent_server(
                data_dir=self.data_dir, channels=[workflow, generation, loop],
                providers=[PROVIDER], protocol=protocol,
                authorize=lambda access: actions.append(access["action"]) or True,
                resolve_credential=lambda _principal, _ref: "secret")

        self.server = make_server(FakeProtocol())
        session = self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        initial = self.read_only_view(session, actions)
        initial_current = session._journal.records.get("current")
        expected_initial_branch = (
            {"branchId": initial_current["branchId"],
             "head": initial_current["head"]}
            if initial_current is not None else None)
        self.assertEqual((initial["status"], initial["branch"], initial["active"]),
                         ("open", expected_initial_branch, False))

        original = await session.submit(request_id="A", content="branch A")
        original_result = await original.wait()
        point = next(item for item in session.safe_points()["items"]
                     if item["kind"] == "workflow-checkpoint")
        fork = session.rewind(
            operation_id="fork-empty", point_id=point["pointId"],
            expected_head=dict(session._journal.records["current"]))
        branch = dict(fork["branch"])
        empty = self.read_only_view(session, actions)
        self.assertEqual(empty["status"], "open")
        self.assertEqual(empty["branch"], {
            "branchId": branch["branchId"], "head": branch["head"]})
        self.assertFalse(empty["active"])
        self.assertEqual(await original.wait(), original_result)

        await self.server.close()
        protocol = FakeProtocol()
        self.server = make_server(protocol)
        session = self.server.create_session(
            channel="flow", session_id=session.session_id, principal=PRINCIPAL)
        self.assertFalse(session.recover())
        cold = self.read_only_view(session, actions)
        self.assertEqual((cold["status"], cold["branch"], cold["active"]),
                         ("open", {"branchId": branch["branchId"],
                                    "head": branch["head"]}, False))
        self.assertEqual(protocol.calls, 0)

        continued = await session.continue_workflow(
            request_id="B", branch_id=branch["branchId"])
        await asyncio.wait_for(entered.wait(), 1)
        active = self.read_only_view(session, actions)
        self.assertEqual(active["status"], "accepted")
        self.assertEqual(active["branch"], session._journal.records["current"])
        self.assertTrue(active["active"])
        release.set()
        self.assertEqual(await continued.wait(), {
            "status": "completed", "output": "B done"})
        terminal = self.read_only_view(session, actions)
        self.assertEqual(terminal["status"], "completed")
        self.assertEqual(terminal["branch"], session._journal.records["current"])
        self.assertFalse(terminal["active"])
        self.assertEqual(await original.wait(), original_result)
        self.assertEqual(protocol.calls, 0)

        generated = self.server.create_session(
            channel="gen", session_id=str(uuid4()), principal=PRINCIPAL)
        generated_view = self.read_only_view(generated, actions)
        self.assertEqual(generated_view["status"], "open")
        self.assertNotIn("branch", generated_view)
        self.assertNotIn("active", generated_view)

        scheduled = self.server.create_session(
            channel="tick", session_id=str(uuid4()), principal=PRINCIPAL)
        loop_submission = await scheduled.submit(request_id="L", content="loop")
        self.assertEqual((await loop_submission.wait())["status"], "completed")
        loop_view = self.read_only_view(scheduled, actions)
        self.assertNotIn("branch", loop_view)
        self.assertNotIn("active", loop_view)
        self.assertIn("active", loop_view["loop"])
