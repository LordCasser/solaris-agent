"""F12 authorization surface: the submit, when_idle and recover gates.

Everything here drives the real public entries. A new-id submit or steer is
decided by the `submit` action at the admission boundary: deny and unknown
cost exactly one authorize callback, zero appends and zero host staging
callbacks, while the same-id replay keeps its original `read`. `when_idle`
decides by `read` at entry; `recover` decides by `execute` before any settle,
close or re-drive and must leave the journal byte-identical when refused. The
action vocabulary every entry may emit is
{create, submit, read, execute, cancel, rewind}.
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

from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER

ACTIONS = frozenset({"create", "submit", "read", "execute", "cancel", "rewind"})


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
        return (session.journal.seq, self.path(session).read_bytes(),
                dict(session.journal.records), dict(session._inputs),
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
                       expected_head=dict(session.journal.records["current"]))
        branch = session.journal.records["current"]["branchId"]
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
        seq = session.journal.seq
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
            self.assertEqual(session.journal.seq, 3)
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
        self.assertEqual(session.journal.seq, 3)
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
            if (session.journal.records.get("workflow") or {}).get("saved"):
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
        self.assertFalse(session.input_settled("w1"))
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
                                     session.journal.records["current"]))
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


if __name__ == "__main__":
    unittest.main()
