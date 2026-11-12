"""Branch-bound cancel behavior through real Session APIs (three cases)."""

import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel, define_interactive_channel,
                           define_loop_channel, define_workflow_channel)

from .fakes import FakeProtocol, PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, text_result,
                              tool_result)


class BranchCancelTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-branch-cancel-")
        self.data_dir = Path(self.temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self.temp.cleanup()

    def path(self, session):
        return (self.data_dir / session.channel.name
                / (session.session_id + ".jsonl"))

    def changes(self, session):
        return [change for line in self.path(session).read_text().splitlines()
                for change in json.loads(line)["changes"]]

    def create(self, channels, protocol, authorize=None):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=channels, providers=[PROVIDER],
            protocol=protocol, authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server

    async def test_reentrant_cancel_stays_on_captured_branch_and_stale_is_read_only(self):
        protocol = FakeProtocol(texts=["A answer", "B answer"])
        session_box = {}
        authorize_calls = []
        reentered = []
        nested_state = {}

        def authorize(access):
            authorize_calls.append(access)
            session = session_box.get("session")
            if access["action"] == "cancel" and session is not None and not reentered:
                reentered.append(True)
                current = dict(session._journal.records["current"])
                point = next(item for item in session.safe_points()["items"]
                             if item["kind"] == "interactive-turn")
                fork = session.rewind(
                    operation_id="during-cancel", point_id=point["pointId"],
                    expected_head=current)
                branch_b = fork["branch"]["branchId"]
                nested = session.submit(request_id="B", content="branch B",
                                        branch_id=branch_b)
                try:
                    nested.send(None)
                except StopIteration as completed:
                    nested_state["submission"] = completed.value
                nested_state["branch_id"] = branch_b
                nested_state["journal"] = (session._journal.seq,
                                            self.path(session).read_bytes())
            return True

        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat.")
        server = self.create([channel], protocol, authorize)
        session = server.create_session(channel="chat", session_id=str(uuid4()),
                                        principal=PRINCIPAL)
        session_box["session"] = session
        original = await session.submit(request_id="A", content="branch A")
        original_result = await original.wait()
        branch_a = session._journal.records["current"]["branchId"]
        for invalid in ("", False, 7):
            before = (session._journal.seq, self.path(session).read_bytes(),
                      len(authorize_calls))
            with self.assertRaises(ServiceError) as raised:
                await session.cancel(branch_id=invalid)
            self.assertEqual(raised.exception.code, "invalid-branch-id")
            self.assertEqual((session._journal.seq, self.path(session).read_bytes(),
                              len(authorize_calls)), before)

        with self.assertRaises(ServiceError) as raised:
            await session.cancel()
        self.assertEqual(raised.exception.code, "stale-branch")
        branch_b = nested_state["branch_id"]
        self.assertEqual(session._journal.records["current"]["branchId"], branch_b)
        self.assertEqual((session._journal.seq, self.path(session).read_bytes()),
                         nested_state["journal"])
        self.assertEqual(session._journal.records["input:B"]["status"], "accepted")
        self.assertEqual(session._journal.records["input:B"]["branchId"], branch_b)
        self.assertEqual([value for value in self.changes(session)
                          if value["id"] == "stop"], [])

        before = (session._journal.seq, self.path(session).read_bytes())
        with self.assertRaises(ServiceError) as raised:
            await session.cancel(branch_id=branch_a)
        self.assertEqual(raised.exception.code, "stale-branch")
        self.assertEqual((session._journal.seq, self.path(session).read_bytes()), before)
        self.assertEqual(await nested_state["submission"].wait(),
                         {"status": "completed", "output": "B answer"})
        self.assertEqual(await original.wait(), original_result)

    async def test_exact_settled_main_turn_reads_its_branch_and_rejects_other_turns(self):
        parent = Lane([create_call("child"), text_result("parent answer")])
        child = Lane([tool_result(("end", '{"answer": "child answer"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION)
        session = self.create([channel], protocol).create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        branch_a = session._journal.records["current"]["branchId"]
        original = await session.submit(request_id="A", content="parent input")
        original_result = await original.wait()
        main_turn = session._journal.records["input:A"]["turnId"]
        child_record = next(value for key, value in session._journal.records.items()
                            if key.startswith("conversation:child:"))
        child_turn = child_record["turnId"]
        point = next(item for item in session.safe_points()["items"]
                     if item["kind"] == "interactive-turn")
        fork = session.rewind(
            operation_id="fork", point_id=point["pointId"],
            expected_head=dict(session._journal.records["current"]))
        branch_b = fork["branch"]["branchId"]
        before = (session._journal.seq, self.path(session).read_bytes())

        self.assertEqual(await session.cancel(turn_id=main_turn, branch_id=branch_a),
                         original_result)
        for target_turn, target_branch in (
                (main_turn, branch_b), (child_turn, branch_a)):
            with self.assertRaises(ServiceError) as raised:
                await session.cancel(turn_id=target_turn,
                                     branch_id=target_branch)
            self.assertEqual(raised.exception.code, "nothing-to-cancel")
        self.assertEqual((session._journal.seq, self.path(session).read_bytes()), before)
        self.assertEqual(session._journal.records["current"]["branchId"], branch_b)
        self.assertEqual(await original.wait(), original_result)

    async def test_empty_workflow_branch_and_generation_loop_defaults(self):
        def advance(checkpoint, context):
            context.finish({"value": checkpoint["state"]["value"]})

        execute = {"configurations": {
            "ask": {"model": "prov/text", "instructions": "Answer."}}}
        flow = define_workflow_channel(
            name="flow", version="1", execute=execute,
            initial=lambda content: {"value": content}, advance=advance)
        generation = define_generation_channel(
            name="gen", version="1", model="prov/text", instructions="Answer.")
        loop = define_loop_channel(
            name="tick", version="1", interval_ms=3600000,
            execute=execute, initial=lambda content: {"value": content},
            advance=advance)
        server = self.create([flow, generation, loop], FakeProtocol(text="answer"))

        workflow = server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        ancestor = await workflow.submit(request_id="A", content="ancestor")
        await ancestor.wait()
        point = workflow.safe_points()["items"][0]
        fork = workflow.rewind(
            operation_id="empty", point_id=point["pointId"],
            expected_head=dict(workflow._journal.records["current"]))
        before = (workflow._journal.seq, self.path(workflow).read_bytes())
        with self.assertRaises(ServiceError) as raised:
            await workflow.cancel()
        self.assertEqual(raised.exception.code, "nothing-to-cancel")
        self.assertEqual((workflow._journal.seq, self.path(workflow).read_bytes()), before)
        self.assertEqual(workflow._journal.records["current"]["branchId"],
                         fork["branch"]["branchId"])
        self.assertEqual(await ancestor.wait(),
                         {"status": "completed", "output": {"value": "ancestor"}})

        generated = server.create_session(
            channel="gen", session_id=str(uuid4()), principal=PRINCIPAL)
        generated_submission = await generated.submit(
            request_id="G", content="generation")
        generated_result = await generated_submission.wait()
        before = (generated._journal.seq, self.path(generated).read_bytes())
        with self.assertRaises(ServiceError) as raised:
            await generated.cancel(branch_id="branch")
        self.assertEqual(raised.exception.code, "unsupported-capability")
        self.assertEqual((generated._journal.seq, self.path(generated).read_bytes()), before)
        self.assertEqual(await generated.cancel(), generated_result)

        scheduled = server.create_session(
            channel="tick", session_id=str(uuid4()), principal=PRINCIPAL)
        round_submission = await scheduled.submit(request_id="L", content="loop")
        round_result = await round_submission.wait()
        before = (scheduled._journal.seq, self.path(scheduled).read_bytes())
        with self.assertRaises(ServiceError) as raised:
            await scheduled.cancel(branch_id="branch")
        self.assertEqual(raised.exception.code, "unsupported-capability")
        self.assertEqual((scheduled._journal.seq, self.path(scheduled).read_bytes()), before)
        self.assertEqual(await scheduled.cancel(), round_result)
        self.assertEqual(scheduled.view()["loop"]["status"], "stopped")


if __name__ == "__main__":
    unittest.main()
