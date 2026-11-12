"""Request-ID type validation through real session admission APIs."""

import asyncio
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel,
                           define_interactive_channel, define_loop_channel,
                           define_workflow_channel)

from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER


INVALID_IDS = ([], {}, None, False, 7, 1.5)


class RequestIdAdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-request-id-")
        self.data_dir = Path(self.temp.name)
        self.server = None
        self.parsed = []
        self.actions = []
        self.decisions = {}

    async def asyncTearDown(self):
        if self.server is not None:
            await asyncio.wait_for(self.server.close(), 3)
        self.temp.cleanup()

    def create(self, protocol):
        def initial(content):
            self.parsed.append(content)
            return {"input": content}

        def advance(state, ctx):
            if not state["saved"]:
                ctx.save("checkpoint")
            else:
                ctx.finish("done")

        def authorize(access):
            self.actions.append(access["action"])
            return self.decisions.get(access["action"], True)

        execute = {"configurations": {
            "ask": {"model": "prov/text", "instructions": "Answer."}}}
        channels = [
            define_generation_channel(
                name="gen", version="1", model="prov/text",
                instructions="Answer."),
            define_interactive_channel(
                name="chat", version="1", model="prov/text",
                instructions="Chat."),
            define_workflow_channel(
                name="flow", version="1", execute=execute,
                initial=initial, advance=advance),
            define_loop_channel(
                name="tick", version="1", interval_ms=3600000,
                execute=execute, initial=initial, advance=advance),
        ]
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=channels, providers=[PROVIDER],
            protocol=protocol, authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret")

    def session(self, channel):
        return self.server.create_session(
            channel=channel, session_id=str(uuid4()), principal=PRINCIPAL)

    def unchanged(self, session, protocol):
        path = (self.data_dir / session.channel.name
                / (session.session_id + ".jsonl"))
        return (session._journal.seq, path.read_bytes(), dict(session._inputs),
                dict(session._submissions), session._active,
                list(self.parsed), protocol.calls)

    async def rejected(self, operation, code, status, **parameters):
        with self.assertRaises(ServiceError) as raised:
            await asyncio.wait_for(operation(**parameters), 2)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         (code, status))

    async def test_non_string_ids_create_no_input_handle_initial_or_dispatch(self):
        protocol = FakeProtocol()
        self.create(protocol)
        for channel in ("gen", "chat", "flow", "tick"):
            session = self.session(channel)
            before = self.unchanged(session, protocol)
            for entry in ("submit", "interrupt_and_send"):
                for request_id in INVALID_IDS:
                    with self.subTest(channel=channel, entry=entry,
                                      request_id=request_id):
                        await self.rejected(
                            getattr(session, entry), "invalid-request-id", 400,
                            request_id=request_id, content="valid input")
                        self.assertEqual(self.unchanged(session, protocol),
                                         before)
                        self.assertEqual(session._inputs, {})
                        self.assertEqual(session._submissions, {})
                        self.assertIsNone(session._active)
                        self.assertEqual(self.parsed, [])
                        self.assertEqual(protocol.calls, 0)

    async def test_busy_interrupt_checks_cancel_then_rejects_without_stopping(self):
        protocol = PendingProtocol(text="original completed")
        self.create(protocol)
        session = self.session("chat")
        original = await session.submit(request_id="original", content="input")
        await asyncio.wait_for(protocol.started.wait(), 2)
        turn_id = session._journal.records["input:original"]["turnId"]
        before = self.unchanged(session, protocol)
        try:
            for request_id in INVALID_IDS:
                for decision, code, status in (
                        (True, "invalid-request-id", 400),
                        (False, "forbidden", 403),
                        (None, "authorization-unavailable", 503)):
                    with self.subTest(request_id=request_id, cancel=decision):
                        self.decisions["cancel"] = decision
                        self.actions.clear()
                        await self.rejected(
                            session.interrupt_and_send, code, status,
                            request_id=request_id, content="valid input",
                            turn_id=turn_id,
                            branch_id=session._journal.records["current"][
                                "branchId"])
                        # F12 B2:非字符串 ID 在查找边界视为新输入,先过
                        # submit 门再进 cancel;cancel 先于格式校验拒绝的
                        # 既有顺序与零接纳零停止不变。
                        self.assertEqual(self.actions, ["submit", "cancel"])
                        self.assertEqual(self.unchanged(session, protocol),
                                         before)
                        self.assertNotIn("stop", session._journal.records)
                        self.assertFalse(protocol.cancelled)
                        self.assertEqual(session._journal.records[
                            "turn:" + turn_id]["status"], "running")
            protocol.release.set()
            self.assertEqual(await asyncio.wait_for(original.wait(), 2),
                             {"status": "completed",
                              "output": "original completed"})
        finally:
            protocol.release.set()

    async def test_continuation_rejects_non_strings_on_real_rewind_branch(self):
        protocol = FakeProtocol()
        self.create(protocol)
        session = self.session("flow")
        original = await session.submit(request_id="original", content="input")
        self.assertEqual((await asyncio.wait_for(original.wait(), 2))["status"],
                         "completed")
        point = next(item for item in session.safe_points()["items"]
                     if item["kind"] == "workflow-checkpoint")
        branch = session.rewind(
            operation_id="fork", point_id=point["pointId"],
            expected_head=dict(session._journal.records["current"]))["branch"]
        before = self.unchanged(session, protocol)
        for request_id in INVALID_IDS:
            with self.subTest(request_id=request_id):
                self.actions.clear()
                await self.rejected(
                    session.continue_workflow, "invalid-request-id", 400,
                    request_id=request_id, branch_id=branch["branchId"])
                self.assertEqual(self.actions, [])
                self.assertEqual(self.unchanged(session, protocol), before)
                self.assertEqual(self.parsed, ["input"])
                self.assertEqual(protocol.calls, 0)
        continued = await session.continue_workflow(
            request_id="continued", branch_id=branch["branchId"])
        self.assertEqual(await asyncio.wait_for(continued.wait(), 2),
                         {"status": "completed", "output": "done"})
        self.assertEqual(self.parsed, ["input"])

    async def test_old_string_ids_keep_authority_before_invalid_new_parameters(self):
        protocol = FakeProtocol()
        self.create(protocol)
        for channel in ("gen", "chat", "flow", "tick"):
            self.decisions.clear()
            session = self.session(channel)
            original = await session.submit(
                request_id="original", content="input")
            result = await asyncio.wait_for(original.wait(), 2)
            before = self.unchanged(session, protocol)
            for entry in ("submit", "interrupt_and_send", "continue_workflow"):
                cases = [(True, True, None, None),
                         (True, False, "forbidden", 403),
                         (True, None, "authorization-unavailable", 503)]
                if entry == "interrupt_and_send":
                    cases += [(False, False, "forbidden", 403),
                              (None, False, "authorization-unavailable", 503)]
                for cancel, read, code, status in cases:
                    with self.subTest(channel=channel, entry=entry,
                                      cancel=cancel, read=read):
                        self.decisions.update(cancel=cancel, read=read)
                        self.actions.clear()
                        parameters = {"request_id": "original",
                                      "branch_id": []}
                        if entry != "continue_workflow":
                            parameters["content"] = None
                        if entry == "interrupt_and_send":
                            parameters.update(turn_id=[], scope="invalid",
                                              queue="invalid")
                        operation = getattr(session, entry)
                        if code is None:
                            repeated = await asyncio.wait_for(
                                operation(**parameters), 2)
                            self.assertIs(repeated, original)
                            self.assertEqual(await repeated.wait(), result)
                        else:
                            await self.rejected(operation, code, status,
                                                **parameters)
                        expected = ["read"]
                        if entry == "interrupt_and_send":
                            expected = (["cancel", "read"] if cancel is True
                                        else ["cancel"])
                        self.assertEqual(self.actions, expected)
                        self.assertEqual(self.unchanged(session, protocol),
                                         before)
                        self.assertNotIn("stop", session._journal.records)
