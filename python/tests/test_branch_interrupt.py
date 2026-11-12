"""Branch-bound interrupt admission through real Session APIs."""

import asyncio
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel, define_loop_channel,
                           define_workflow_channel)

from .fakes import FakeProtocol, PRINCIPAL, PROVIDER
from .test_s2 import LaneProtocol, StepProtocol, _Case


class BranchInterruptTests(_Case):
    def _submit_now(self, session, **input_):
        """Drive the no-await admission from a synchronous host callback."""
        admission = session.submit(**input_)
        try:
            admission.send(None)
        except StopIteration as completed:
            return completed.value
        finally:
            admission.close()
        self.fail("submit unexpectedly yielded inside the host callback")

    def _journal(self, session):
        path = (self.data_dir / session.channel.name
                / (session.session_id + ".jsonl"))
        return session._journal.seq, path.read_bytes()

    async def test_open_target_admission_and_stop_share_branch_and_batch(self):
        protocol = LaneProtocol()
        session = self._create(protocol, limits={"maxQueuedInputs": 1})
        branch_a = session._journal.records["current"]["branchId"]
        original = await session.submit(request_id="A", content="branch A")
        await asyncio.wait_for(protocol.started.wait(), 1)
        turn_a = session._journal.records["input:A"]["turnId"]
        queued = await session.submit(request_id="queued", content="old queue")
        before = self._batches(session)
        with self.assertRaises(ServiceError) as raised:
            await session.interrupt_and_send(
                request_id="next", content="new instruction", turn_id=turn_a,
                queue="preserve", branch_id=branch_a)
        self.assertEqual(raised.exception.code, "queue-full")
        self.assertEqual(self._batches(session), before)

        sending = await asyncio.wait_for(session.interrupt_and_send(
            request_id="next", content="new instruction", turn_id=turn_a,
            queue="discard", branch_id=branch_a), 2)
        self.assertEqual(await asyncio.wait_for(original.wait(), 2),
                         {"status": "cancelled"})
        self.assertEqual(await asyncio.wait_for(queued.wait(), 2),
                         {"status": "discarded", "code": "cancelled"})
        self.assertEqual(await asyncio.wait_for(sending.wait(), 2),
                         {"status": "completed", "output": "answer"})
        stop_batches = [batch for batch in self._batches(session)
                        if any(change["id"] == "stop" for change in batch)]
        self.assertEqual(len(stop_batches), 1)
        stop_batch = stop_batches[0]
        self.assertEqual(self._values(stop_batch, "stop")[0]["requestId"], "A")
        admitted = self._values(stop_batch, "input:next")
        self.assertEqual(len(admitted), 1)
        self.assertEqual((admitted[0]["status"], admitted[0]["branchId"]),
                         ("queued", branch_a))
        self.assertEqual(self._values(stop_batch, "turn:" + turn_a)[0]["status"],
                         "cancelled")
        self.assertEqual(self._values(stop_batch, "input:queued")[0]["status"],
                         "discarded")
        self.assertFalse(any(value["status"] == "discarded" for value in
                             self._values(self._changes(session), "input:next")))
        self.assertEqual(session._journal.records["input:next"]["branchId"],
                         branch_a)

    async def test_old_id_rechecks_cancel_and_read_before_returning_original(self):
        protocol = StepProtocol(held={2})
        decisions = {"cancel": True, "read": True}
        actions = []
        nested = {}

        def authorize(access):
            action = access["action"]
            actions.append(action)
            if action == "cancel" and nested.get("armed"):
                nested["armed"] = False
                nested["submission"] = self._submit_now(
                    session, request_id="reentrant", content="nested input",
                    branch_id=branch_b)
                nested["journal"] = self._journal(session)
            return decisions.get(action, True)

        session = self._create(protocol, authorize=authorize)
        branch_a = session._journal.records["current"]["branchId"]
        original = await session.interrupt_and_send(
            request_id="original", content="A input")
        result = await asyncio.wait_for(original.wait(), 2)
        point = session.safe_points()["items"][-1]
        branch_b = session.rewind(
            operation_id="fork", point_id=point["pointId"],
            expected_head=dict(session._journal.records["current"]))[
                "branch"]["branchId"]
        active = await session.submit(request_id="B", content="B input",
                                      branch_id=branch_b)
        await protocol.wait_call(2)
        turn_b = session._journal.records["input:B"]["turnId"]
        before = self._journal(session)
        for invalid_branch in (branch_a, "", False, [], {}):
            actions.clear()
            retry = await session.interrupt_and_send(
                request_id="original", content=None, turn_id=[],
                scope="invalid", queue="invalid", branch_id=invalid_branch)
            self.assertIs(retry, original)
            self.assertEqual(await asyncio.wait_for(retry.wait(), 2), result)
            self.assertEqual(actions, ["cancel", "read"])
            self.assertEqual(self._journal(session), before)

        for action in ("read", "cancel"):
            for decision, code, status in (
                    (False, "forbidden", 403),
                    (None, "authorization-unavailable", 503)):
                decisions[action] = decision
                actions.clear()
                with self.assertRaises(ServiceError) as raised:
                    await session.interrupt_and_send(
                        request_id="original", content=None, turn_id=[],
                        branch_id=[])
                self.assertEqual((raised.exception.code, raised.exception.status),
                                 (code, status))
                self.assertEqual(actions, ["cancel", "read"] if action == "read"
                                 else ["cancel"])
                self.assertEqual(self._journal(session), before)
                self.assertEqual(session._journal.records[
                    "turn:" + turn_b]["status"], "running")
            decisions[action] = True

        # The cancel callback may admit this same id after the initial lookup.
        nested["armed"] = True
        actions.clear()
        retry = await session.interrupt_and_send(
            request_id="reentrant", content=None, turn_id=[], branch_id=branch_b)
        self.assertIs(retry, nested["submission"])
        # F12 B2:外层新 ID 的 submit 门先于它携带的 cancel;回调里嵌套的
        # 新 ID 接纳记录自己的 submit 门,外层最终沿 replay 段 read。
        self.assertEqual(actions, ["submit", "cancel", "submit", "read"])
        self.assertEqual(self._journal(session), nested["journal"])
        self.assertEqual(session._journal.records["turn:" + turn_b]["status"],
                         "running")
        self.assertEqual(self._values(self._changes(session), "stop"), [])
        protocol.release.set()
        self.assertEqual((await asyncio.wait_for(active.wait(), 2))["status"],
                         "completed")
        self.assertEqual((await asyncio.wait_for(retry.wait(), 2))["status"],
                         "completed")

    async def test_reentrant_rewind_rejects_captured_branch_and_idle_just_submits(self):
        protocol = StepProtocol(held={2})
        nested = {}

        def authorize(access):
            if access["action"] == "cancel" and nested.get("armed"):
                nested["armed"] = False
                point = session.safe_points()["items"][-1]
                fork = session.rewind(
                    operation_id="during-interrupt", point_id=point["pointId"],
                    expected_head=dict(session._journal.records["current"]))
                nested["branch"] = fork["branch"]["branchId"]
                nested["submission"] = self._submit_now(
                    session, request_id="B", content="B input",
                    branch_id=nested["branch"])
                nested["journal"] = self._journal(session)
            return True

        session = self._create(protocol, authorize=authorize)
        original = await session.submit(request_id="A", content="A input")
        original_result = await asyncio.wait_for(original.wait(), 2)
        branch_a = session._journal.records["current"]["branchId"]
        turn_a = session._journal.records["input:A"]["turnId"]
        nested["armed"] = True
        with self.assertRaises(ServiceError) as raised:
            await session.interrupt_and_send(request_id="outer", content="old A")
        self.assertEqual(raised.exception.code, "stale-branch")
        self.assertEqual(self._journal(session), nested["journal"])
        self.assertNotIn("input:outer", session._journal.records)
        self.assertNotIn("outer", session._submissions)
        branch_b = nested["branch"]
        self.assertEqual(session._journal.records["current"]["branchId"], branch_b)
        turn_b = session._journal.records["input:B"]["turnId"]
        for parameters, code in (
                ({"branch_id": branch_a}, "stale-branch"),
                ({"branch_id": branch_a, "turn_id": turn_a}, "stale-branch"),
                ({"branch_id": branch_b, "turn_id": turn_a}, "nothing-to-cancel"),
                ({"branch_id": branch_b, "turn_id": "missing"}, "nothing-to-cancel")):
            with self.assertRaises(ServiceError) as raised:
                await session.interrupt_and_send(
                    request_id="rejected", content="new input", **parameters)
            self.assertEqual(raised.exception.code, code)
            self.assertEqual(self._journal(session), nested["journal"])
            self.assertEqual(session._journal.records["turn:" + turn_b]["status"],
                             "running")
        self.assertEqual(self._values(self._changes(session), "stop"), [])
        await protocol.wait_call(2)
        protocol.release.set()
        self.assertEqual((await asyncio.wait_for(
            nested["submission"].wait(), 2))["status"], "completed")

        # A settled matching turn admits a fresh input, rather than its receipt.
        sending = await asyncio.wait_for(session.interrupt_and_send(
            request_id="idle", content="after B", turn_id=turn_b,
            branch_id=branch_b), 2)
        self.assertIsNot(sending, nested["submission"])
        self.assertEqual(await asyncio.wait_for(sending.wait(), 2),
                         {"status": "completed", "output": "answer"})
        self.assertEqual(session._journal.records["input:idle"]["branchId"], branch_b)
        self.assertEqual(self._values(self._changes(session), "stop"), [])
        self.assertEqual(await asyncio.wait_for(original.wait(), 2), original_result)
        await self._check_noninteractive_degradation()

    async def _check_noninteractive_degradation(self):
        await self.server.close()
        self.server = None
        parsed = []

        def initial(content):
            parsed.append(content)
            return {"value": content}

        def advance(checkpoint, context):
            context.finish(checkpoint["state"])

        execute = {"configurations": {
            "ask": {"model": "prov/text", "instructions": "Answer."}}}
        channels = [
            define_generation_channel(name="gen", version="1",
                                      model="prov/text", instructions="Answer."),
            define_loop_channel(name="tick", version="1", interval_ms=3600000,
                                execute=execute, initial=initial, advance=advance),
            define_workflow_channel(name="flow", version="1", execute=execute,
                                    initial=initial, advance=advance),
        ]
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=channels, providers=[PROVIDER],
            protocol=FakeProtocol(), authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret")
        for channel in ("gen", "tick", "flow"):
            with self.subTest(channel=channel):
                session = self.server.create_session(
                    channel=channel, session_id=str(uuid4()), principal=PRINCIPAL)
                original = await session.interrupt_and_send(
                    request_id="first", content="original")
                self.assertEqual((await asyncio.wait_for(original.wait(), 2))[
                    "status"], "completed")
                before = self._journal(session)
                self.assertIs(await session.interrupt_and_send(
                    request_id="first", content=None, turn_id=[], branch_id=[]),
                    original)
                if channel == "flow":
                    point = session.safe_points()["items"][0]
                    session.rewind(
                        operation_id="fork", point_id=point["pointId"],
                        expected_head=dict(session._journal.records["current"]))
                    before = self._journal(session)
                    code = "invalid-input"
                    branch_id = session._journal.records["current"]["branchId"]
                else:
                    code = "unsupported-capability"
                    branch_id = "branch"
                parsed_before = list(parsed)
                with self.assertRaises(ServiceError) as raised:
                    await session.interrupt_and_send(
                        request_id="new", content="new input", branch_id=branch_id)
                self.assertEqual(raised.exception.code, code)
                self.assertEqual(self._journal(session), before)
                self.assertEqual(parsed, parsed_before)
                self.assertNotIn("new", session._submissions)
                if channel != "flow":
                    with self.assertRaises(ServiceError) as raised:
                        await session.interrupt_and_send(
                            request_id="new", content="new input")
                    self.assertEqual(raised.exception.code, "input-limit")
                    self.assertEqual(self._journal(session), before)
