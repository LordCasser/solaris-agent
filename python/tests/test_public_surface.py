"""Handles a host holds expose only the documented session operations.

`create_session`, `open_session`, and `list_sessions` hand the host a real
`Session`, `submit` hands it a `Submission`, and a workflow's `advance`
receives a `WorkflowContext`. Everything else that touches durable state stays
inside the package: a host that "helpfully" finalized work, wrote a journal
batch, or closed an invocation could otherwise bypass admission, the stop
decision, or the terminal guards. The retained names are the ones the shipped
example drives.
"""

import asyncio
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (WorkflowContext, create_agent_server,
                           define_workflow_channel)

from .fakes import (PROVIDER, FakeProtocol, PendingProtocol, PRINCIPAL,
                    make_server)

# Engine-side bookkeeping on `Session`: admission, commit, terminal, and
# read-path helpers the execution layer calls on its own carrier.
SESSION_INTERNAL = (
    "append", "apply_batch", "journal", "commit_workflow", "commit_sample",
    "fail_input", "block_input", "complete_input", "complete_turn", "history",
    "check", "check_tool", "sources_for", "end_validate", "input_record",
    "input_settled", "settled_view", "result_view", "settled_code",
    "claim_steer", "defer_completion", "steer_pending", "turn_interrupted",
    "effective_record", "track_tool", "observe_attempt", "record_attempt",
    "stopped_terminal", "stopped_turn", "record_stop_unknown", "loop_terminal",
    "loop_stop", "workflow_child_tasks", "workflow_stop_wait",
)
SESSION_PUBLIC = (
    "submit", "cancel", "interrupt_and_send", "recover", "close", "when_idle",
    "continue_workflow", "view", "messages", "find_input", "list_inputs",
    "response", "context", "usage", "activity", "watch", "tool_facts",
    "read_tool_value", "safe_points", "rewind", "configure", "configuration",
    "rebind",
)
SUBMISSION_INTERNAL = ("attach", "finish", "reopen", "cancel", "join")
SUBMISSION_PUBLIC = ("wait", "request_id")
CONTEXT_INTERNAL = ("revoke",)
CONTEXT_PUBLIC = ("finish", "save", "investigate", "request", "tool_facts",
                  "read_tool_value")


class PublicSurfaceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-surface-")
        self.data_dir = Path(self.temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await asyncio.wait_for(self.server.close(), 5)
        self.temp.cleanup()

    @staticmethod
    def present(handle, names):
        """The names a handle exposes; empty means the boundary holds."""
        return [name for name in names if hasattr(handle, name)]

    @staticmethod
    def missing(handle, names):
        """The names a handle lacks; empty means the retained API is intact."""
        return [name for name in names if not hasattr(handle, name)]

    async def test_a_generation_session_hides_its_engine_methods(self):
        self.server = make_server(self.data_dir, FakeProtocol(text="answer"))
        session = self.server.create_session(
            channel="gen", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="go")

        self.assertEqual(self.present(session, SESSION_INTERNAL), [])
        self.assertEqual(self.present(submission, SUBMISSION_INTERNAL), [])
        self.assertEqual(self.missing(session, SESSION_PUBLIC), [])
        self.assertEqual(self.missing(submission, SUBMISSION_PUBLIC), [])
        # Driving-task settlement stays on the handle, but it is not a host
        # operation: `wait` is the business result, `_join` only settles the task.
        self.assertFalse(hasattr(submission, "join"))
        self.assertTrue(hasattr(submission, "_join"))

        # The retained operations still run through the same handles.
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        self.assertTrue(await submission._join(1))
        self.assertEqual(session.view()["sessionId"], session.session_id)
        self.assertEqual(session.find_input("r1")["requestId"], "r1")
        self.assertEqual([item["requestId"]
                          for item in session.list_inputs()["items"]], ["r1"])
        await session.close()

    async def test_stopping_work_uses_only_the_public_cancel(self):
        protocol = PendingProtocol()
        self.server = make_server(self.data_dir, protocol)
        session = self.server.create_session(
            channel="gen", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(protocol.started.wait(), 5)

        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        self.assertIsInstance(session.recover(), bool)

    async def test_a_workflow_context_keeps_its_phase_api(self):
        seen = []

        def advance(state, ctx):
            seen.append(ctx)
            ctx.save({"phase": 1})
            ctx.finish({"answer": "done"})

        channel = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": "Probe."}}},
            initial=lambda content: {"seed": content},
            advance=advance,
            read_output=lambda output, _state: output)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=FakeProtocol(text="unused"))
        session = self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="seed")

        self.assertEqual(await submission.wait(),
                         {"status": "completed",
                          "output": {"answer": "done"}})
        [ctx] = seen
        self.assertIsInstance(ctx, WorkflowContext)
        self.assertEqual(self.present(ctx, CONTEXT_INTERNAL), [])
        self.assertEqual(self.missing(ctx, CONTEXT_PUBLIC), [])
        # Revocation is how the driver closes an invocation; a host that
        # reached it would end its own phase without a stop or a deadline.
        self.assertFalse(hasattr(ctx, "revoke"))

    async def test_no_handle_reaches_the_journal(self):
        self.server = make_server(self.data_dir, FakeProtocol(text="answer"))
        session = self.server.create_session(
            channel="gen", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="go")
        await submission.wait()

        for handle in (session, submission):
            self.assertFalse(hasattr(handle, "journal"))
        # The fact is still committed and readable through the read API.
        self.assertTrue(
            (self.data_dir / "gen" / (session.session_id + ".jsonl")).exists())
        self.assertEqual(session.view()["status"], "completed")
