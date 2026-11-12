"""F12 authorization surface: the submit, when_idle and recover gates.

Everything here drives the real public entries. A new-id submit or steer is
decided by the `submit` action at the admission boundary: deny and unknown
cost exactly one authorize callback, zero appends and zero host staging
callbacks, while the same-id replay keeps its original `read`. `when_idle`
decides by `read` at entry; `recover` decides by `execute` for the resume,
not the settlement (B3+③): pure persistent fact disposal runs under every
verdict, and only the re-drive, revival and queue-head promotion wait for
allow. The action vocabulary every entry may emit is
{create, submit, read, execute, cancel, rewind} (plus `delete`, exercised by
the session-management tests).
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel, define_interactive_channel,
                           define_loop_channel, define_workflow_channel)
from solaris_agent.core.conversation import inbox
from solaris_agent.core.conversation.delegation import state as delegation_state
from solaris_agent.util import time as time_util

from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, text_result,
                              tool_result)
from .test_loop import FakeClock as LoopClock
from .test_queue_expiry import FakeClock

ACTIONS = frozenset({"create", "submit", "read", "execute", "cancel", "rewind"})
END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}


class AuthSurfaceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-auth-")
        self.data_dir = Path(self.temp.name)
        self.server = None
        self.actions = []
        self.decisions = {}

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await asyncio.wait_for(self.server.close(), 5)
        finally:
            self.temp.cleanup()

    def authorize(self, access):
        self.actions.append(access["action"])
        return self.decisions.get(access["action"], True)

    def create(self, protocol, *, channel=None, session_id=None):
        channel = channel or define_generation_channel(
            name="gen", version="1", model="prov/text", instructions="Answer.",
            read_output=lambda text, _content: {"text": text.upper()})
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            protocol=protocol, authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server.create_session(
            channel=channel.name, session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    def path(self, session):
        return (self.data_dir / session.channel.name
                / (session.session_id + ".jsonl"))

    def frozen(self, session):
        """Everything a zero-cost rejection must leave untouched."""
        return (session._journal.seq, self.path(session).read_bytes(),
                dict(session._journal.records), dict(session._inputs),
                dict(session._submissions))

    def submit_sync(self, session, **parameters):
        """Run one admission's synchronous segment without its driving task."""
        coroutine = session.submit(**parameters)
        try:
            with self.assertRaises(StopIteration) as returned:
                coroutine.send(None)
            return returned.exception.value
        finally:
            coroutine.close()

    def idle_sync(self, session):
        """Drive when_idle up to its entry gate without awaiting the wait."""
        coroutine = session.when_idle()
        try:
            coroutine.send(None)
        finally:
            coroutine.close()

    async def _fire_due(self, session):
        """Fire the injected clock's due timers; return admitted submissions."""
        known = set(session._submissions)
        fired = time_util.clock().fire_due()
        await asyncio.sleep(0)
        admitted = [value for key, value in session._submissions.items()
                    if key not in known]
        return fired, admitted

    def rejected(self, session, code, status, action, decision, call):
        """One refused entry must cost exactly its action and zero state."""
        before = self.frozen(session)
        self.actions.clear()
        self.decisions[action] = decision
        try:
            with self.assertRaises(ServiceError) as raised:
                call()
        finally:
            self.decisions.pop(action, None)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         (code, status))
        self.assertEqual(self.actions, [action])
        self.assertEqual(self.frozen(session), before)

    async def test_submit_new_id_three_states(self):
        session = self.create(FakeProtocol(text="answer"))
        with mock.patch.object(inbox, "deliver", wraps=inbox.deliver) as deliver:
            self.rejected(session, "forbidden", 403, "submit", False,
                          lambda: self.submit_sync(
                              session, request_id="r1", content="hello"))
            self.assertEqual(deliver.call_count, 0)
            self.rejected(session, "authorization-unavailable", 503, "submit",
                          None,
                          lambda: self.submit_sync(
                              session, request_id="r1", content="hello"))
            self.assertEqual(deliver.call_count, 0)
            self.actions.clear()
            submission = self.submit_sync(session, request_id="r1",
                                          content="hello")
            self.assertEqual(self.actions, ["submit"])
            self.assertEqual(deliver.call_count, 1)
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        self.assertIn("execute", self.actions)

    async def test_workflow_submit_new_id_three_states(self):
        initial_calls = []

        def initial(content):
            initial_calls.append(content)
            return {"job": content}

        async def advance(state, ctx):
            ctx.finish({"done": state["state"]["job"]})

        channel = define_workflow_channel(
            name="flow", version="1", initial=initial, advance=advance,
            execute={"configurations": {"unused": {
                "model": "prov/text", "instructions": "Idle."}}})
        session = self.create(FakeProtocol(), channel=channel)
        self.rejected(session, "forbidden", 403, "submit", False,
                      lambda: self.submit_sync(
                          session, request_id="w1", content="job"))
        self.assertEqual(initial_calls, [])
        self.rejected(session, "authorization-unavailable", 503, "submit", None,
                      lambda: self.submit_sync(
                          session, request_id="w1", content="job"))
        self.assertEqual(initial_calls, [])
        self.actions.clear()
        submission = self.submit_sync(session, request_id="w1", content="job")
        self.assertEqual(self.actions, ["submit"])
        self.assertEqual(initial_calls, ["job"])
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"done": "job"}})
        self.assertIn("execute", self.actions)

    async def test_loop_first_round_three_states(self):
        initial_calls = []

        def initial(content):
            initial_calls.append(content)
            return {"job": content}

        async def advance(state, ctx):
            ctx.finish({"done": state["state"]["job"]})

        channel = define_loop_channel(
            name="tick", version="1", interval_ms=3600000, initial=initial,
            advance=advance,
            execute={"configurations": {"unused": {
                "model": "prov/text", "instructions": "Idle."}}})
        session = self.create(FakeProtocol(), channel=channel)
        self.rejected(session, "forbidden", 403, "submit", False,
                      lambda: self.submit_sync(
                          session, request_id="r1", content="job"))
        self.assertEqual(initial_calls, [])
        self.rejected(session, "authorization-unavailable", 503, "submit", None,
                      lambda: self.submit_sync(
                          session, request_id="r1", content="job"))
        self.assertEqual(initial_calls, [])
        self.actions.clear()
        submission = self.submit_sync(session, request_id="r1", content="job")
        self.assertEqual(self.actions, ["submit"])
        self.assertEqual(initial_calls, ["job"])
        self.assertEqual((await submission.wait())["status"], "completed")
        self.assertIn("execute", self.actions)

    async def test_continuation_new_id_three_states(self):
        async def advance(state, ctx):
            ctx.finish({"done": state["state"]["job"]})

        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda content: {"job": content},
            advance=advance,
            execute={"configurations": {"unused": {
                "model": "prov/text", "instructions": "Idle."}}})
        session = self.create(FakeProtocol(), channel=channel)
        first = await session.submit(request_id="A", content="job")
        self.assertEqual(await first.wait(),
                         {"status": "completed", "output": {"done": "job"}})
        start = next(item for item in session.safe_points()["items"]
                     if item["kind"] == "workflow-start")
        session.rewind(operation_id="restart", point_id=start["pointId"],
                       expected_head=dict(session._journal.records["current"]))
        branch = session._journal.records["current"]["branchId"]
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            before = self.frozen(session)
            self.actions.clear()
            self.decisions["submit"] = decision
            try:
                with self.assertRaises(ServiceError) as raised:
                    await session.continue_workflow(request_id="C1",
                                                    branch_id=branch)
            finally:
                self.decisions.pop("submit", None)
            self.assertEqual((raised.exception.code, raised.exception.status),
                             (code, status))
            # The gate precedes every staging callback: no History read, no
            # delivery, no append.
            self.assertEqual(self.actions, ["submit"])
            self.assertEqual(self.frozen(session), before)
        self.actions.clear()
        continuation = await session.continue_workflow(request_id="C1",
                                                       branch_id=branch)
        # the submit gate, then the staging segment's adopted-facts read
        self.assertEqual(self.actions, ["submit", "read"])
        self.assertEqual(await continuation.wait(),
                         {"status": "completed", "output": {"done": "job"}})
        # The replay under a denied submit keeps its plain read.
        before = self.frozen(session)
        self.actions.clear()
        self.decisions["submit"] = False
        try:
            replay = await session.continue_workflow(request_id="C1",
                                                     branch_id=branch)
        finally:
            self.decisions.pop("submit", None)
        self.assertIs(replay, continuation)
        self.assertEqual(self.actions, ["read"])
        self.assertEqual(self.frozen(session), before)

    async def test_interrupt_and_send_new_input_three_states(self):
        protocol = PendingProtocol()
        session = self.create(protocol, channel=define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat."))
        owner = await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        turn_id = session._inputs["owner"]["turnId"]
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            before = self.frozen(session)
            self.actions.clear()
            self.decisions["submit"] = decision
            try:
                with self.assertRaises(ServiceError) as raised:
                    await session.interrupt_and_send(request_id="next",
                                                     content="hint")
            finally:
                self.decisions.pop("submit", None)
            self.assertEqual((raised.exception.code, raised.exception.status),
                             (code, status))
            # The submit gate precedes the interrupt it carries: the host
            # sees no cancel action, and neither admission nor stop happens.
            self.assertEqual(self.actions, ["submit"])
            self.assertEqual(self.frozen(session), before)
            self.assertEqual(session._turns[turn_id]["status"], "running")
            self.assertFalse(protocol.cancelled)
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(owner.wait(), 0.02)
        # Allow: the existing interrupt+admit behavior, one combined batch.
        seq = session._journal.seq
        self.actions.clear()
        interrupt = await session.interrupt_and_send(request_id="next",
                                                     content="hint")
        self.assertEqual(self.actions, ["submit", "cancel"])
        combined = json.loads(
            self.path(session).read_text().splitlines()[seq])
        ids = {change["id"] for change in combined["changes"]}
        self.assertIn("stop", ids)
        admitted = next(change["value"] for change in combined["changes"]
                        if change["id"] == "input:next")
        self.assertEqual(admitted["status"], "queued")
        self.assertEqual((await owner.wait())["status"], "cancelled")
        # the bounded settle promoted the admitted input before returning
        self.assertEqual(session._inputs["next"]["status"], "accepted")
        protocol.release.set()
        self.assertEqual((await asyncio.wait_for(interrupt.wait(), 2))
                         ["status"], "completed")

    async def test_steer_new_id_three_states(self):
        protocol = PendingProtocol()
        session = self.create(protocol, channel=define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat."))
        await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        self.assertEqual(session._inputs["owner"]["status"], "accepted")
        with mock.patch.object(inbox, "deliver", wraps=inbox.deliver) as deliver:
            self.rejected(session, "forbidden", 403, "submit", False,
                          lambda: self.submit_sync(
                              session, request_id="steer", content="hint",
                              mode="steer"))
            self.assertEqual(deliver.call_count, 0)
            self.rejected(session, "authorization-unavailable", 503, "submit",
                          None,
                          lambda: self.submit_sync(
                              session, request_id="steer", content="hint",
                              mode="steer"))
            self.assertEqual(deliver.call_count, 0)
            self.actions.clear()
            steer = self.submit_sync(session, request_id="steer",
                                     content="hint", mode="steer")
            self.assertEqual(self.actions, ["submit"])
            self.assertEqual(deliver.call_count, 1)
        self.assertEqual((session._inputs["steer"]["status"],
                          session._inputs["steer"].get("delivery")),
                         ("queued", "next-step"))
        self.assertIsNone(steer._task)

    async def test_replay_stays_read_under_denied_submit(self):
        protocol = FakeProtocol(text="answer")
        session = self.create(protocol)
        first = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await first.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        dispatches = protocol.calls
        before = self.frozen(session)
        self.actions.clear()
        self.decisions["submit"] = False
        try:
            again = await session.submit(request_id="r1", content="hello")
        finally:
            self.decisions.pop("submit", None)
        self.assertEqual(self.actions, ["read"])
        self.assertEqual(await again.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        self.assertEqual(protocol.calls, dispatches)
        self.assertEqual(self.frozen(session), before)

    async def test_when_idle_three_states(self):
        session = self.create(FakeProtocol(text="answer"))
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        self.actions.clear()
        await session.when_idle()
        self.assertEqual(self.actions, ["read"])
        self.rejected(session, "forbidden", 403, "read", False,
                      lambda: self.idle_sync(session))
        self.rejected(session, "authorization-unavailable", 503, "read", None,
                      lambda: self.idle_sync(session))

    @staticmethod
    def _line(record) -> bytes:
        return (json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8")

    def _write_interrupted(self, session_id) -> Path:
        """Hand-write one crash-left generation input: accepted, unsettled."""
        path = self.data_dir / "gen" / (session_id + ".jsonl")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(
            self._line({"version": 1, "seq": 1, "changes": [{
                "id": "session",
                "value": {"sessionId": session_id, "channel": "gen",
                          "kind": "generation",
                          "createdAt": "2026-01-01T00:00:00Z"}}]})
            + self._line({"version": 1, "seq": 2, "changes": [
                {"id": "input:r1",
                 "value": {"requestId": "r1", "content": "hello",
                           "status": "accepted",
                           "acceptedAt": "2026-01-01T00:00:01Z"}}]}))
        return path

    async def test_recover_three_states(self):
        """B3: the gate rules the resume; the saved-decision settlement runs."""
        # (a) generation: the interrupted settlement lands under deny/unknown —
        # the result-unknown finalize extends the already-saved interruption —
        # with no re-drive and no dispatch.
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            session_id = str(uuid4())
            self._write_interrupted(session_id)
            protocol = FakeProtocol(text="must-not-run")
            session = self.create(protocol, session_id=session_id)
            handle = await session.submit(request_id="r1", content="hello")
            self.actions.clear()
            self.decisions["execute"] = decision
            try:
                with self.assertRaises(ServiceError) as raised:
                    session.recover()
            finally:
                self.decisions.pop("execute", None)
            self.assertEqual((raised.exception.code, raised.exception.status),
                             (code, status))
            self.assertEqual(self.actions, ["execute"])
            self.assertEqual(session._journal.seq, 3)
            self.assertEqual(await handle.wait(),
                             {"status": "failed", "code": "result-unknown"})
            self.assertEqual(protocol.calls, 0)
            self.assertEqual(session.view()["status"], "failed")
            await asyncio.wait_for(self.server.close(), 5)
            self.server = None
        # (b) allow: the same fixture recovers fully and without error.
        session_id = str(uuid4())
        self._write_interrupted(session_id)
        session = self.create(FakeProtocol(text="unused"),
                              session_id=session_id)
        handle = await session.submit(request_id="r1", content="hello")
        self.actions.clear()
        self.assertTrue(session.recover())
        self.assertEqual(self.actions, ["execute"])
        self.assertEqual(await handle.wait(),
                         {"status": "failed", "code": "result-unknown"})
        self.assertEqual(session._journal.seq, 3)
        self.actions.clear()
        self.assertFalse(session.recover())
        self.assertEqual(self.actions, ["execute"])
        await asyncio.wait_for(self.server.close(), 5)
        self.server = None
        # (c) workflow: a refusal refuses only the resume — an interruption
        # with nothing to settle costs zero writes and stays pending, and the
        # next allowed recover resumes the very same input to completion.
        gate = asyncio.Event()

        async def advance(state, ctx):
            if not state["saved"]:
                ctx.save({"started": True})
                await gate.wait()
            ctx.finish({"done": True})

        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda content: {"job": content},
            advance=advance,
            execute={"configurations": {"unused": {
                "model": "prov/text", "instructions": "Idle."}}})
        session = self.create(FakeProtocol(), channel=channel)
        await session.submit(request_id="w1", content="job")
        for _ in range(200):
            if (session._journal.records.get("workflow") or {}).get("saved"):
                break
            await asyncio.sleep(0)
        else:
            self.fail("the first checkpoint save never committed")
        session_id = session.session_id
        await asyncio.wait_for(self.server.close(), 5)
        self.server = None
        session = self.create(FakeProtocol(), channel=channel,
                              session_id=session_id)
        handle = session._submissions["w1"]
        self.assertIsNotNone(session._recovering)
        before = self.frozen(session)
        self.actions.clear()
        self.decisions["execute"] = False
        try:
            with self.assertRaises(ServiceError) as raised:
                session.recover()
        finally:
            self.decisions.pop("execute", None)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("forbidden", 403))
        self.assertEqual(self.actions, ["execute"])
        self.assertEqual(self.frozen(session), before)
        self.assertFalse(session._input_settled("w1"))
        self.actions.clear()
        self.assertTrue(session.recover())
        self.assertEqual(await handle.wait(),
                         {"status": "completed", "output": {"done": True}})
        # the resume gate and the re-driven finish each authorize execute
        self.assertEqual(self.actions, ["execute", "execute"])
        await asyncio.wait_for(self.server.close(), 5)
        self.server = None

    async def test_action_vocabulary(self):
        protocol = PendingProtocol()
        # 全程记录器:分段 clear 不丢词,收尾对六词表做全集等式。
        seen = []
        base = self.authorize

        def recording(access):
            seen.append(access["action"])
            return base(access)

        self.authorize = recording
        session = self.create(protocol, channel=define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat."))
        self.assertEqual(set(self.actions), {"create"})
        # submit at admission; execute arrives later from the model dispatch.
        self.actions.clear()
        first = self.submit_sync(session, request_id="r1", content="hello")
        self.assertEqual(self.actions, ["submit"])
        await asyncio.wait_for(protocol.started.wait(), 2)
        protocol.release.set()
        self.assertEqual((await first.wait())["status"], "completed")
        self.assertTrue(set(self.actions) <= ACTIONS)
        self.assertIn("execute", self.actions)
        # replay and the read entries: read only.
        self.actions.clear()
        again = await session.submit(request_id="r1", content="hello")
        self.assertEqual(self.actions, ["read"])
        self.assertEqual((await again.wait())["status"], "completed")
        self.actions.clear()
        await session.when_idle()
        self.assertEqual(self.actions, ["read"])
        self.actions.clear()
        session.view()
        self.assertEqual(self.actions, ["read"])
        self.actions.clear()
        self.assertEqual(session.safe_points()["items"][-1]["kind"],
                         "interactive-turn")
        self.assertEqual(self.actions, ["read"])
        # recover with nothing interrupted: the entry gate still runs.
        self.actions.clear()
        self.assertFalse(session.recover())
        self.assertEqual(self.actions, ["execute"])
        # rewind: its own action, one check per command.
        point = session.safe_points()["items"][-1]
        receipt = session.rewind(operation_id="fork",
                                 point_id=point["pointId"],
                                 expected_head=dict(
                                     session._journal.records["current"]))
        self.assertEqual(receipt["created"], True)
        # cancel: the cancel action over a live pending turn.
        self.actions.clear()
        second = await session.submit(request_id="r2", content="again")
        await asyncio.wait_for(protocol.started.wait(), 2)
        self.actions.clear()
        await session.cancel()
        self.assertEqual(self.actions, ["cancel"])
        self.assertEqual((await second.wait())["status"], "cancelled")
        self.assertTrue(set(self.actions) <= ACTIONS)
        # F12 B2: interrupt_and_send's denied submit precedes the cancel it
        # carries — one submit action, no cancel, zero writes.
        protocol.release.clear()
        third = self.submit_sync(session, request_id="r3", content="third")
        await asyncio.wait_for(protocol.started.wait(), 2)
        before = self.frozen(session)
        self.actions.clear()
        self.decisions["submit"] = False
        try:
            with self.assertRaises(ServiceError) as raised:
                await session.interrupt_and_send(request_id="r4",
                                                 content="hint")
        finally:
            self.decisions.pop("submit", None)
        self.assertEqual(raised.exception.code, "forbidden")
        self.assertEqual(self.actions, ["submit"])
        self.assertEqual(self.frozen(session), before)
        protocol.release.set()
        self.assertEqual((await third.wait())["status"], "completed")
        self.assertTrue(set(self.actions) <= ACTIONS)
        # 全集等式:整个会话观察到的动作恰为六词表,无遗漏也无超集。
        self.assertEqual(set(seen), ACTIONS)

    def _chat(self, *, limits=None):
        return define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            limits=limits)

    async def test_recover_deny_promotes_nothing(self):
        """B3+③: settle 段只做事实收尾;冷开 running+steer 的 deny recover
        不晋升不派发,steer 保持 queued 原因不变,allow 重调才晋升完成。"""
        protocol = PendingProtocol()
        session = self.create(protocol, channel=self._chat())
        await session.submit(request_id="r1", content="first")
        await asyncio.wait_for(protocol.started.wait(), 2)
        await session.submit(request_id="s2", content="hint", mode="steer")
        session_id = session.session_id
        await asyncio.wait_for(self.server.close(), 5)
        self.server = None
        dispatched = FakeProtocol(text="answer")
        session = self.create(dispatched, channel=self._chat(),
                              session_id=session_id)
        self.assertIsNotNone(session._recovering)
        seq_before = session._journal.seq
        self.actions.clear()
        self.decisions["execute"] = False
        try:
            with self.assertRaises(ServiceError) as raised:
                session.recover()
        finally:
            self.decisions.pop("execute", None)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("forbidden", 403))
        self.assertEqual(self.actions, ["execute"])
        # 收尾只有中断输入自身的终态批:steer 保持 queued 且无新原因,
        # 零晋升零派发,deny 不为队列推进买单。
        self.assertEqual(await session._submissions["r1"].wait(),
                         {"status": "failed", "code": "result-unknown"})
        self.assertEqual(session.find_input("s2")["progress"],
                         {"phase": "queued"})
        self.assertNotIn("code", session._journal.records["input:s2"])
        self.assertEqual(len(session._turns), 1)
        self.assertEqual(session._journal.seq, seq_before + 1)
        self.assertEqual(dispatched.calls, 0)
        # allow 重调才晋升完成。
        self.actions.clear()
        self.assertTrue(session.recover())
        self.assertEqual(await session._submissions["s2"].wait(),
                         {"status": "completed", "output": "answer"})
        self.assertEqual(set(self.actions), {"execute", "read"})

    async def test_recover_deny_judges_expired_active_input_by_deadline(self):
        """B3+裁定③: 已到期的中断 active 输入按原期限落 deadline 终态,
        不是丢失结果的 result-unknown;deny 下照常落盘,零派发。"""
        real_clock = time_util.clock()
        clock = FakeClock()
        time_util.use_clock(clock)
        try:
            protocol = PendingProtocol()
            channel = self._chat(limits={"timeoutMs": 2000})
            session = self.create(protocol, channel=channel)
            await session.submit(request_id="r1", content="first")
            await asyncio.wait_for(protocol.started.wait(), 2)
            session_id = session.session_id
            await asyncio.wait_for(self.server.close(), 5)
            self.server = None
            clock.advance(3000)
            dispatched = FakeProtocol(text="must-not-run")
            session = self.create(dispatched, channel=channel,
                                  session_id=session_id)
            self.assertIsNotNone(session._recovering)
            self.actions.clear()
            self.decisions["execute"] = False
            try:
                with self.assertRaises(ServiceError):
                    session.recover()
            finally:
                self.decisions.pop("execute", None)
            self.assertEqual(await session._submissions["r1"].wait(),
                             {"status": "failed", "code": "deadline"})
            self.assertEqual(dispatched.calls, 0)
        finally:
            time_util.use_clock(real_clock)

    async def test_recover_deny_discards_expired_head_without_promotion(self):
        """B3+裁定②: preserve 决策在力时,deny 的 recover 仍落盘过期队首的
        discarded/deadline 持久修订,存活队首留待获准后的晋升。"""
        real_clock = time_util.clock()
        clock = FakeClock()
        time_util.use_clock(clock)
        try:
            held = PendingProtocol()
            channel = self._chat(limits={"timeoutMs": 2000})
            session = self.create(held, channel=channel)
            first = await session.submit(request_id="r1", content="q1")
            await asyncio.wait_for(held.started.wait(), 2)
            await session.submit(request_id="r2", content="q2")
            clock.advance(1500)
            await session.submit(request_id="r3", content="q3")
            self.assertEqual(await session.cancel(queue="preserve"),
                             {"status": "cancelled"})
            self.assertEqual(await asyncio.wait_for(first.wait(), 2),
                             {"status": "cancelled"})
            # 真实崩溃切口:截断在停止批之后,去掉其后续的队列推进。
            path = self.path(session)
            lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
            stop_index = next(
                index for index, line in enumerate(lines)
                if any(change["id"] == "stop"
                       and change["value"].get("queue") == "preserve"
                       for change in json.loads(line)["changes"]))
            path.write_text("".join(lines[:stop_index + 1]), encoding="utf-8")
            session_id = session.session_id
            await asyncio.wait_for(self.server.close(), 5)
            self.server = None
            clock.advance(1000)  # r2(T+2000) 已过期,r3(T+3500) 仍有效
            dispatched = FakeProtocol(text="answer")
            session = self.create(dispatched, channel=channel,
                                  session_id=session_id)
            seq_before = session._journal.seq
            self.actions.clear()
            self.decisions["execute"] = False
            try:
                with self.assertRaises(ServiceError) as raised:
                    session.recover()
            finally:
                self.decisions.pop("execute", None)
            self.assertEqual((raised.exception.code, raised.exception.status),
                             ("forbidden", 403))
            self.assertEqual(self.actions, ["execute"])
            # 过期队首的持久修订落盘;存活队首不晋升、零派发。
            self.assertEqual(session.find_input("r2")["status"], "discarded")
            self.assertEqual(session._journal.records["input:r2"]["code"],
                             "deadline")
            self.assertEqual(session.find_input("r3")["progress"],
                             {"phase": "queued"})
            self.assertEqual(len(session._turns), 1)
            self.assertEqual(session._journal.seq, seq_before + 1)
            self.assertEqual(dispatched.calls, 0)
            # allow 重调才晋升存活队首并完成。
            self.actions.clear()
            self.assertTrue(session.recover())
            third = session._submissions["r3"]
            self.assertEqual((await asyncio.wait_for(third.wait(), 2))["status"],
                             "completed")
            self.assertEqual(set(self.actions), {"execute", "read"})
        finally:
            time_util.use_clock(real_clock)

    async def test_recover_deny_judges_expired_workflow_by_deadline(self):
        """B3+裁定: 期限判定覆盖全部 kind 的中断输入。workflow/loop 共用
        `workflow.settle` 的 settle 段(Python 里 workflow 类输入只有 loop
        轮携带 deadlineAt):已到期的中断输入在保留检查点之前先判原期限,
        deny 下照常落 failed/deadline 终态,被打断调查同批以 result-unknown
        闭合,零派发零续行;对照未到期的同一形态 deny 后仍保留检查点,
        allow 续行完成。"""
        real_clock = time_util.clock()
        time_util.use_clock(LoopClock())
        try:
            async def advance(state, ctx):
                candidate = await ctx.investigate("k", "probe", "material")
                ctx.finish(candidate)

            channel = define_loop_channel(
                name="tick", version="1", interval_ms=3600000,
                initial=lambda content: {"job": content}, advance=advance,
                limits={"timeoutMs": 2000},
                execute={"configurations": {"probe": {
                    "model": "prov/text", "instructions": "Probe.",
                    "end": END_SCHEMA}}})
            held = PendingProtocol()
            session = self.create(held, channel=channel)
            await session.submit(request_id="r1", content="job")
            await asyncio.wait_for(held.started.wait(), 2)
            session_id = session.session_id
            await asyncio.wait_for(self.server.close(), 5)
            self.server = None
            # 期限(接纳起 2000ms)在重开前已到。
            clock = time_util.clock()
            clock.at("2026-01-01T10:00:03+00:00")
            dispatched = FakeProtocol(text="must-not-run")
            session = self.create(dispatched, channel=channel,
                                  session_id=session_id)
            self.assertIsNotNone(session._recovering)
            seq_before = session._journal.seq
            self.actions.clear()
            self.decisions["execute"] = False
            try:
                with self.assertRaises(ServiceError) as raised:
                    session.recover()
            finally:
                self.decisions.pop("execute", None)
            self.assertEqual((raised.exception.code, raised.exception.status),
                             ("forbidden", 403))
            self.assertEqual(self.actions, ["execute"])
            # 同一批落盘:输入 failed/deadline(先红:现状为保留未终态),
            # 被打断调查同批 result-unknown 闭合,调度随批进入下一等待点;
            # 零派发,settle 段不做任何续行。
            self.assertTrue(session._input_settled("r1"))
            self.assertEqual(await session._submissions["r1"].wait(),
                             {"status": "failed", "code": "deadline"})
            self.assertEqual(session._journal.records["input:r1"]["code"],
                             "deadline")
            workflow = session._journal.records["workflow"]
            self.assertEqual(workflow["investigations"]["k"]["status"], "failed")
            self.assertEqual(workflow["investigations"]["k"]["code"],
                             "result-unknown")
            self.assertIsNone(session.view()["loop"]["active"])
            self.assertEqual(session._journal.seq, seq_before + 1)
            self.assertEqual(dispatched.calls, 0)
            await asyncio.wait_for(self.server.close(), 5)
            self.server = None
            # 对照:同一形态不推进时钟,期限未到;deny 后输入与检查点保留
            # 待门后(仅 settle 既有的调查 result-unknown 收束落盘),
            # allow 续行重建调查并完成该轮。
            held = PendingProtocol()
            session = self.create(held, channel=channel)
            await session.submit(request_id="r1", content="job")
            await asyncio.wait_for(held.started.wait(), 2)
            session_id = session.session_id
            await asyncio.wait_for(self.server.close(), 5)
            self.server = None
            dispatched = FakeProtocol(
                text="", stop="tools",
                tool_calls=[{"id": "call_0", "name": "end",
                             "arguments": '{"answer": "late"}'}])
            session = self.create(dispatched, channel=channel,
                                  session_id=session_id)
            self.assertIsNotNone(session._recovering)
            self.actions.clear()
            self.decisions["execute"] = False
            try:
                with self.assertRaises(ServiceError):
                    session.recover()
            finally:
                self.decisions.pop("execute", None)
            self.assertFalse(session._input_settled("r1"))
            self.assertIsNotNone(session._recovering)
            self.assertEqual(
                session._journal.records["workflow"]["investigations"]["k"],
                {"conversationKey": session._workflow["investigations"]["k"][
                    "conversationKey"],
                 "status": "failed", "code": "result-unknown"})
            self.assertEqual(dispatched.calls, 0)
            self.actions.clear()
            self.assertTrue(session.recover())
            self.assertEqual(await session._submissions["r1"].wait(),
                             {"status": "completed",
                              "output": {"answer": "late"}})
            self.assertEqual(dispatched.calls, 1)
        finally:
            time_util.use_clock(real_clock)

    async def test_recover_deny_does_not_rearm_the_next_point(self):
        """B3 尾项: settle 段收尾 loop 轮只落盘调度修订,不重装定时器。

        已到期中断轮沿既有 deadline 终态路径收尾(任何裁决下),同批提交的
        下一等待点是持久事实,但重装进程内定时器是获准恢复的续行——deny 后
        时钟走过下一时点必须零派发;随后 allow 的 recover 重新启用调度,下一
        时点恰派发一次;首次 recover 即 allow 的同一形态由 resume 段重装。
        对照:非恢复路径的普通 cancel(current-turn)收尾本轮后下一时点照常
        自动调度,不经 recover(既有语义回归钉住)。
        """
        real_clock = time_util.clock()
        time_util.use_clock(LoopClock())
        try:
            async def advance(state, ctx):
                candidate = await ctx.investigate("k", "probe", "material")
                ctx.finish(candidate)

            channel = define_loop_channel(
                name="tick", version="1", interval_ms=3600000,
                initial=lambda content: {"job": content}, advance=advance,
                limits={"timeoutMs": 2000},
                execute={"configurations": {"probe": {
                    "model": "prov/text", "instructions": "Probe.",
                    "end": END_SCHEMA}}})
            end_call = [{"id": "call_0", "name": "end",
                         "arguments": '{"answer": "late"}'}]

            def dispatched_protocol():
                return FakeProtocol(text="must-not-run", stop="tools",
                                    tool_calls=end_call)

            # (a) deny:终态与调度修订落盘,定时器未装,走过下一时点零派发。
            held = PendingProtocol()
            session = self.create(held, channel=channel)
            await session.submit(request_id="r1", content="job")
            await asyncio.wait_for(held.started.wait(), 2)
            session_id = session.session_id
            await asyncio.wait_for(self.server.close(), 5)
            self.server = None
            clock = time_util.clock()
            # 期限(接纳起 2000ms)已过,下一时点(11:00)未到。
            clock.at("2026-01-01T10:00:05+00:00")
            dispatched = dispatched_protocol()
            session = self.create(dispatched, channel=channel,
                                  session_id=session_id)
            self.assertIsNotNone(session._recovering)
            seq_before = session._journal.seq
            self.actions.clear()
            self.decisions["execute"] = False
            try:
                with self.assertRaises(ServiceError) as raised:
                    session.recover()
            finally:
                self.decisions.pop("execute", None)
            self.assertEqual((raised.exception.code, raised.exception.status),
                             ("forbidden", 403))
            self.assertEqual(self.actions, ["execute"])
            # settle 同批落盘:deadline 终态与下一等待点都是持久事实。
            self.assertEqual(session._journal.seq, seq_before + 1)
            self.assertTrue(session._input_settled("r1"))
            self.assertEqual(session._journal.records["input:r1"]["code"],
                             "deadline")
            schedule = session._journal.records["loop"]
            self.assertIsNone(schedule["active"])
            self.assertEqual(schedule["nextAt"], "2026-01-01T11:00:00+00:00")
            # 定时器未装:走过下一时点零派发。先红:修复前 settle 已重装
            # 定时器,此处会派发一轮(dispatched.calls 与新轮接纳各一次)。
            clock.at("2026-01-01T11:00:05+00:00")
            fired, admitted = await self._fire_due(session)
            self.assertEqual((fired, admitted), (0, []))
            self.assertEqual(dispatched.calls, 0)
            self.assertEqual(len(session._inputs), 1)
            # (b) allow:获准恢复=重新启用调度——重算下一时点并重装,
            # 恰派发一次;该轮收尾后调度照常推进到再下一个时点。
            self.actions.clear()
            self.assertTrue(session.recover())
            self.assertEqual(self.actions, ["execute"])
            self.assertEqual(clock.alive(), ["2026-01-01T12:00:00+00:00"])
            clock.at("2026-01-01T12:00:05+00:00")
            fired, admitted = await self._fire_due(session)
            self.assertEqual((fired, len(admitted)), (1, 1))
            self.assertEqual(await asyncio.wait_for(admitted[0].wait(), 2),
                             {"status": "completed",
                              "output": {"answer": "late"}})
            self.assertEqual(dispatched.calls, 1)
            self.assertEqual(clock.alive(), ["2026-01-01T13:00:00+00:00"])
            await asyncio.wait_for(self.server.close(), 5)
            self.server = None
            # (c) 同一形态首次 recover 即 allow:settle 已收尾的 loop 由
            # resume 段重装定时器,下一时点照常派发。
            clock.armed.clear()
            clock.at("2026-01-01T10:00:00+00:00")
            held = PendingProtocol()
            session = self.create(held, channel=channel)
            await session.submit(request_id="r1", content="job")
            await asyncio.wait_for(held.started.wait(), 2)
            session_id = session.session_id
            await asyncio.wait_for(self.server.close(), 5)
            self.server = None
            clock.at("2026-01-01T10:00:05+00:00")
            dispatched = dispatched_protocol()
            session = self.create(dispatched, channel=channel,
                                  session_id=session_id)
            self.assertIsNotNone(session._recovering)
            self.actions.clear()
            self.assertTrue(session.recover())
            self.assertEqual(clock.alive(), ["2026-01-01T11:00:00+00:00"])
            clock.at("2026-01-01T11:00:05+00:00")
            fired, admitted = await self._fire_due(session)
            self.assertEqual((fired, len(admitted)), (1, 1))
            self.assertEqual(await asyncio.wait_for(admitted[0].wait(), 2),
                             {"status": "completed",
                              "output": {"answer": "late"}})
            self.assertEqual(dispatched.calls, 1)
            await asyncio.wait_for(self.server.close(), 5)
            self.server = None
            # (d) 对照:非恢复路径的普通 cancel 只收尾本轮,下一时点照常
            # 自动调度,不经 recover(既有语义)。
            clock.armed.clear()
            clock.at("2026-01-01T10:00:00+00:00")
            gate = asyncio.Event()
            entered = asyncio.Event()

            async def pause(state, ctx):
                entered.set()
                await gate.wait()
                ctx.finish({"round": state["round"]})

            idle = define_loop_channel(
                name="tick", version="1", interval_ms=3600000,
                initial=lambda content: {"job": content}, advance=pause,
                execute={"configurations": {"unused": {
                    "model": "prov/text", "instructions": "Idle."}}})
            session = self.create(FakeProtocol(), channel=idle)
            submission = await session.submit(request_id="r1", content="daily")
            await asyncio.wait_for(entered.wait(), 2)
            self.assertEqual(await session.cancel(scope="current-turn"),
                             {"status": "cancelled"})
            self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                             {"status": "cancelled"})
            self.assertEqual(len(clock.alive()), 1)
            clock.at("2026-01-01T11:00:05+00:00")
            fired, admitted = await self._fire_due(session)
            self.assertEqual((fired, len(admitted)), (1, 1))
            gate.set()
            self.assertEqual(await asyncio.wait_for(admitted[0].wait(), 2),
                             {"status": "completed", "output": {"round": 2}})
        finally:
            time_util.use_clock(real_clock)

    async def test_recover_deny_judges_expired_suspended_wait_by_deadline(self):
        """B3: 挂起在已接纳 observe 等待上的输入同样先判原期限——已到期的
        挂起等待不是可复活位置,deny 的 recover 落 failed/deadline 终态并按
        既有中断语义闭合等待与子树(先红:现状复活分支先于期限判定,deny 后
        仍 running/挂起、零收尾);对照未到期的同一形态 deny 后保持挂起零收尾,
        allow 复活续行完成。"""
        real_clock = time_util.clock()
        clock = FakeClock()
        time_util.use_clock(clock)
        try:
            chat = define_interactive_channel(
                name="chat", version="1", model="prov/text",
                instructions=PARENT_MARKER, delegation=dict(DELEGATION),
                limits={"timeoutMs": 2000})
            gate = asyncio.Event()
            held = RouterProtocol({
                PARENT_MARKER: Lane([create_call("c"),
                                     tool_result(("conversation_observe",
                                                  '{"wait": true}'))]),
                CHILD_MARKER: Lane([(gate, text_result("never"))])})
            session = self.create(held, channel=chat)
            await session.submit(request_id="r1", content="go")
            turn_id = session._journal.records["input:r1"]["turnId"]
            for _ in range(200):
                if (delegation_state.suspended_wait(session, session, turn_id)
                        is not None):
                    break
                await asyncio.sleep(0.01)
            else:
                self.fail("the parent never reached the admitted observe wait")
            session_id = session.session_id
            await asyncio.wait_for(self.server.close(), 5)
            self.server = None
            # 期限(接纳起 2000ms)在重开前已到;deny 的收尾段先判期限。
            clock.advance(3000)
            dispatched = RouterProtocol({
                PARENT_MARKER: Lane([text_result("must-not-run")]),
                CHILD_MARKER: Lane([text_result("must-not-run")])})
            session = self.create(dispatched, channel=chat,
                                  session_id=session_id)
            self.assertIsNotNone(session._recovering)
            self.actions.clear()
            self.decisions["execute"] = False
            try:
                with self.assertRaises(ServiceError) as raised:
                    session.recover()
            finally:
                self.decisions.pop("execute", None)
            self.assertEqual((raised.exception.code, raised.exception.status),
                             ("forbidden", 403))
            self.assertEqual(self.actions, ["execute"])
            self.assertEqual(await asyncio.wait_for(
                session._submissions["r1"].wait(), 2),
                {"status": "failed", "code": "deadline"})
            r1_turn = session._journal.records[
                "turn:" + session._journal.records["input:r1"]["turnId"]]
            self.assertEqual(r1_turn["status"], "failed")
            self.assertEqual(r1_turn["code"], "deadline")
            self.assertIsNone(session._recovering)
            # 等待按既有中断语义闭合:observe 调用随批配对收束,子树随批
            # cancelled;零派发。
            waits = [record for record in session._calls.values()
                     if record["name"] == "conversation_observe"]
            self.assertEqual(len(waits), 1)
            self.assertNotEqual(waits[0]["status"], "running")
            children = [record for key, record in session._journal.records.items()
                        if key.startswith("conversation:child:")]
            self.assertEqual(len(children), 1)
            self.assertEqual(children[0]["status"], "cancelled")
            self.assertEqual(children[0]["code"], "deadline")
            self.assertEqual(dispatched.calls, 0)
            # 挂起等待不再复活:重调 allow 也无续行可做,零派发。
            self.actions.clear()
            self.assertFalse(session.recover())
            self.assertEqual(self.actions, ["execute"])
            self.assertEqual(dispatched.calls, 0)
            await asyncio.wait_for(self.server.close(), 5)
            self.server = None
            # 对照:同一形态不推进时钟,期限未到;deny 后输入保持挂起零收尾
            # (仅恢复资格),allow 复活从原 ToolCall 重建等待并续行完成。
            gate = asyncio.Event()
            held = RouterProtocol({
                PARENT_MARKER: Lane([create_call("c"),
                                     tool_result(("conversation_observe",
                                                  '{"wait": true}'))]),
                CHILD_MARKER: Lane([(gate, text_result("never"))])})
            session = self.create(held, channel=chat)
            await session.submit(request_id="r1", content="go")
            turn_id = session._journal.records["input:r1"]["turnId"]
            for _ in range(200):
                if (delegation_state.suspended_wait(session, session, turn_id)
                        is not None):
                    break
                await asyncio.sleep(0.01)
            else:
                self.fail("the parent never reached the admitted observe wait")
            session_id = session.session_id
            await asyncio.wait_for(self.server.close(), 5)
            self.server = None
            resumed = RouterProtocol({
                PARENT_MARKER: Lane([text_result("resumed")]),
                CHILD_MARKER: Lane([text_result("late")])})
            session = self.create(resumed, channel=chat, session_id=session_id)
            self.assertIsNotNone(session._recovering)
            self.actions.clear()
            self.decisions["execute"] = False
            try:
                with self.assertRaises(ServiceError):
                    session.recover()
            finally:
                self.decisions.pop("execute", None)
            self.assertEqual(self.actions, ["execute"])
            self.assertFalse(session._input_settled("r1"))
            self.assertIsNotNone(session._recovering)
            self.assertEqual(resumed.calls, 0)
            self.actions.clear()
            self.assertTrue(session.recover())
            replayed = await session.submit(request_id="r1", content="go")
            self.assertEqual(await asyncio.wait_for(replayed.wait(), 2),
                             {"status": "completed", "output": "resumed"})
            self.assertEqual(set(self.actions), {"execute", "read"})
        finally:
            time_util.use_clock(real_clock)

    async def test_recover_deny_discards_expired_head_without_interrupted_work(self):
        """B3+③: 无任何中断工作的 recover 仍执行门前过期队首处置——首个
        输入正常完成、崩溃切口截断在完成批与其后的队首晋升批之间,重开无
        `_recovering`,deny 的 recover 照常落盘过期队首的 discarded/deadline
        持久修订,零晋升零派发;重调无续行可做。"""
        real_clock = time_util.clock()
        clock = FakeClock()
        time_util.use_clock(clock)
        try:
            channel = self._chat(limits={"timeoutMs": 2000})
            held = PendingProtocol()
            session = self.create(held, channel=channel)
            first = await session.submit(request_id="r1", content="q1")
            await asyncio.wait_for(held.started.wait(), 2)
            await session.submit(request_id="r2", content="q2")
            held.release.set()
            self.assertEqual((await asyncio.wait_for(first.wait(), 2))["status"],
                             "completed")
            # 真实崩溃切口:截断在 r1 完成批之后、r2 的队首晋升批之前,
            # r2 保持 queued 且无 turn。
            path = self.path(session)
            lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
            promotion_index = next(
                index for index, line in enumerate(lines)
                if any(change["id"] == "input:r2"
                       and change["value"].get("status") == "accepted"
                       for change in json.loads(line)["changes"]))
            path.write_text("".join(lines[:promotion_index]), encoding="utf-8")
            session_id = session.session_id
            await asyncio.wait_for(self.server.close(), 5)
            self.server = None
            clock.advance(2500)  # r2(接纳起 2000ms)在重开前已过期
            dispatched = FakeProtocol(text="answer")
            session = self.create(dispatched, channel=channel,
                                  session_id=session_id)
            # 无中断工作:r1 的 turn 已终态,r2 无 turn,恢复槽为空。
            self.assertIsNone(session._recovering)
            self.assertEqual(session._journal.records[
                "turn:" + session._journal.records["input:r1"]["turnId"]]
                ["status"], "completed")
            seq_before = session._journal.seq
            self.actions.clear()
            self.decisions["execute"] = False
            try:
                with self.assertRaises(ServiceError) as raised:
                    session.recover()
            finally:
                self.decisions.pop("execute", None)
            self.assertEqual((raised.exception.code, raised.exception.status),
                             ("forbidden", 403))
            self.assertEqual(self.actions, ["execute"])
            # 门前收尾段照跑:过期队首的持久修订落盘;零晋升零派发。
            self.assertEqual(session.find_input("r2")["status"], "discarded")
            self.assertEqual(session._journal.records["input:r2"]["code"],
                             "deadline")
            self.assertEqual(session._journal.seq, seq_before + 1)
            self.assertEqual(dispatched.calls, 0)
            # 重调无续行:队列已清空,recover 汇报未发生。
            self.actions.clear()
            self.assertFalse(session.recover())
            self.assertEqual(self.actions, ["execute"])
            self.assertEqual(dispatched.calls, 0)
        finally:
            time_util.use_clock(real_clock)


if __name__ == "__main__":
    unittest.main()
