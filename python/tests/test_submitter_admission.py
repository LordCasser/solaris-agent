"""Trusted followUp submitter binding through the public Session entry."""

import asyncio
import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel,
                           define_interactive_channel, define_loop_channel,
                           define_workflow_channel)
from solaris_agent.util import time as time_util

from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER


ALICE = {"namespace": "people", "id": "owner-a"}
BAKER = {"namespace": "people", "id": "owner-b"}


class ReentrantClock:
    """Fire one synchronous callback on the next staging timestamp."""

    def __init__(self):
        self.current = datetime.fromisoformat("2026-01-01T10:00:00+00:00")
        self.callback = None

    def now(self):
        callback, self.callback = self.callback, None
        if callback is not None:
            callback()
        return self.current

    def advance(self, milliseconds):
        self.current += timedelta(milliseconds=milliseconds)


class Bag(dict):
    """A dict subclass, which is not a plain submitter object."""


class Word(str):
    """A str subclass, which is not a plain submitter string."""


class SubmitterAdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-submitter-")
        self.data_dir = Path(self.temp.name)
        self.server = None
        self.accesses = []
        self.decisions = {}
        self.previous_clock = time_util.clock()

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await asyncio.wait_for(self.server.close(), 3)
        finally:
            time_util.use_clock(self.previous_clock)
            self.temp.cleanup()

    def authorize(self, access):
        recorded = dict(access)
        if "submitter" in access:
            recorded["submitter"] = dict(access["submitter"])
        self.accesses.append(recorded)
        return self.decisions.get(access["action"], True)

    def create(self, protocol, *, limits=None):
        def initial(content):
            return {"input": content}

        def advance(state, ctx):
            ctx.finish("done")

        execute = {"configurations": {
            "ask": {"model": "prov/text", "instructions": "Answer."}}}
        channels = [
            define_interactive_channel(
                name="chat", version="1", model="prov/text",
                instructions="Chat.", limits=limits),
            define_generation_channel(
                name="gen", version="1", model="prov/text",
                instructions="Answer."),
            define_workflow_channel(
                name="flow", version="1", execute=execute,
                initial=initial, advance=advance),
            define_loop_channel(
                name="tick", version="1", interval_ms=3600000,
                execute=execute, initial=initial, advance=advance),
        ]
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=channels, providers=[PROVIDER],
            protocol=protocol, authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret")

    def session(self, channel="chat"):
        return self.server.create_session(
            channel=channel, session_id=str(uuid4()), principal=PRINCIPAL)

    def path(self, session):
        return (self.data_dir / session.channel.name
                / (session.session_id + ".jsonl"))

    def snapshot(self, session):
        return (session._journal.seq, self.path(session).read_bytes(),
                dict(session._inputs), dict(session._submissions),
                session._active, session.principal)

    def submit_sync(self, session, **parameters):
        coroutine = session.submit(**parameters)
        try:
            with self.assertRaises(StopIteration) as returned:
                coroutine.send(None)
            return returned.exception.value
        finally:
            coroutine.close()

    async def rejected(self, session, code, status, **parameters):
        before = self.snapshot(session)
        with self.assertRaises(ServiceError) as raised:
            await session.submit(**parameters)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         (code, status))
        self.assertEqual(self.snapshot(session), before)
        return raised.exception

    def assert_private(self, session, request_id, submitter):
        record = session._inputs[request_id]
        journal = session._journal.records["input:" + request_id]
        self.assertEqual(record["submitter"], submitter)
        self.assertEqual(journal["submitter"], submitter)
        self.assertIsNot(record["submitter"], submitter)

    def public_text(self, session, request_id, protocol):
        views = [
            session.find_input(request_id),
            session.list_inputs(),
            session.messages(),
            session.view(),
            session.activity(),
            getattr(protocol, "requests", []),
        ]
        return json.dumps(views, ensure_ascii=False)

    async def test_followups_keep_distinct_bindings_out_of_public_views(self):
        protocol = PendingProtocol()
        self.create(protocol)
        session = self.session()
        caller = dict(ALICE)
        first = await session.submit(
            request_id="a", content="question-a", submitter=caller)
        await asyncio.wait_for(protocol.started.wait(), 2)
        caller["id"] = "mutated"
        self.accesses.clear()
        second = await session.submit(
            request_id="b", content="question-b", submitter=dict(BAKER))
        self.assertEqual(session._inputs["b"]["status"], "queued")
        self.assert_private(session, "a", ALICE)
        self.assert_private(session, "b", BAKER)
        self.assertIs(session.principal, PRINCIPAL)
        submit = self.accesses[0]
        self.assertEqual(submit["action"], "submit")
        self.assertIs(submit["principal"], PRINCIPAL)
        self.assertEqual(submit["submitter"], BAKER)
        self.assertIsNot(submit["submitter"], session._inputs["b"]["submitter"])
        protocol.release.set()
        self.assertEqual((await first.wait())["status"], "completed")
        self.assertEqual((await second.wait())["status"], "completed")
        self.assert_private(session, "a", ALICE)
        self.assert_private(session, "b", BAKER)
        self.assertEqual(
            [(message["role"], message["content"])
             for message in session._messages if message["role"] == "user"],
            [("user", "question-a"), ("user", "question-b")])
        visible = self.public_text(session, "a", protocol) + self.public_text(
            session, "b", protocol)
        self.assertNotIn("submitter", visible)
        self.assertNotIn("owner-a", visible)
        self.assertNotIn("owner-b", visible)
        same = await session.submit(
            request_id="a", content="other", submitter=dict(ALICE))
        plain = await session.submit(request_id="b", content="ignored")
        self.assertIs(same, first)
        self.assertIs(plain, second)
        self.assert_private(session, "a", ALICE)

    async def test_retry_conflict_follows_read_and_leaves_the_input(self):
        protocol = FakeProtocol()
        self.create(protocol)
        session = self.session()
        original = await session.submit(
            request_id="a", content="question", submitter=dict(ALICE))
        self.assertEqual(await original.wait(),
                         {"status": "completed", "output": "answer"})
        calls = protocol.calls
        self.accesses.clear()
        await self.rejected(
            session, "submitter-conflict", 409, request_id="a",
            content="other", submitter=dict(BAKER))
        self.assertEqual([item["action"] for item in self.accesses], ["read"])
        self.assertNotIn("submitter", self.accesses[0])
        self.assertEqual(protocol.calls, calls)
        self.assert_private(session, "a", ALICE)

        unbound = await session.submit(request_id="old", content="legacy")
        await unbound.wait()
        self.assertNotIn("submitter", session._inputs["old"])
        self.accesses.clear()
        await self.rejected(
            session, "submitter-conflict", 409, request_id="old",
            content="other", submitter=dict(ALICE))
        self.assertEqual([item["action"] for item in self.accesses], ["read"])
        self.assertNotIn("submitter", session._inputs["old"])

    async def test_read_failure_wins_over_shape_and_conflict(self):
        protocol = FakeProtocol()
        self.create(protocol)
        session = self.session()
        await session.submit(request_id="a", content="question",
                             submitter=dict(ALICE))
        for decision, code, status in (
                (False, "forbidden", 403),
                (None, "authorization-unavailable", 503)):
            self.decisions["read"] = decision
            for claim in (dict(BAKER), {"namespace": "people"}, "nope"):
                self.accesses.clear()
                await self.rejected(
                    session, code, status, request_id="a", content="other",
                    submitter=claim)
                self.assertEqual(
                    [item["action"] for item in self.accesses], ["read"])
        self.decisions.clear()
        self.accesses.clear()
        await self.rejected(
            session, "invalid-submitter", 400, request_id="a", content="other",
            submitter={"namespace": "people"})
        self.assertEqual([item["action"] for item in self.accesses], ["read"])
        self.assert_private(session, "a", ALICE)

    async def test_read_callback_cannot_change_the_captured_claim(self):
        protocol = FakeProtocol()
        self.create(protocol)
        session = self.session()
        await session.submit(request_id="a", content="question",
                             submitter=dict(ALICE))
        shared = dict(ALICE)

        def authorize(access):
            self.accesses.append(access["action"])
            if access["action"] == "read":
                shared["id"] = "changed-during-read"
                shared.clear()
            return True

        self.accesses.clear()
        session.authorize = authorize
        again = await session.submit(
            request_id="a", content="other", submitter=shared)
        self.assertIs(again, session._submissions["a"])
        self.assertEqual(self.accesses, ["read"])
        self.assert_private(session, "a", ALICE)

        broken = {"namespace": "people"}

        def authorize_broken(access):
            self.accesses.append(access["action"])
            if access["action"] == "read":
                broken["id"] = "owner-a"
            return True

        self.accesses.clear()
        session.authorize = authorize_broken
        await self.rejected(
            session, "invalid-submitter", 400, request_id="a", content="other",
            submitter=broken)
        self.assertEqual(self.accesses, ["read"])

    async def test_new_input_orders_shape_capability_then_submit(self):
        protocol = FakeProtocol()
        self.create(protocol)
        session = self.session()
        self.accesses.clear()
        await self.rejected(
            session, "invalid-request-id", 400, request_id="", content="ok",
            submitter={"namespace": "people"})
        await self.rejected(
            session, "invalid-input", 400, request_id="bad-content",
            content="", submitter=dict(ALICE))
        await self.rejected(
            session, "invalid-input", 400, request_id="bad-mode",
            content="ok", mode="replace", submitter="nope")
        for claim in (
                {}, {"namespace": "people"}, {"namespace": "", "id": "x"},
                {"namespace": "n", "id": "i", "extra": 1},
                {"namespace": 1, "id": "x"}, {"namespace": "n", "id": None},
                Bag(namespace="n", id="i"),
                {"namespace": Word("n"), "id": "i"}, [], "people", 5):
            await self.rejected(
                session, "invalid-submitter", 400, request_id="shaped",
                content="ok", submitter=claim)
        self.assertEqual(self.accesses, [])
        spaces = {"namespace": " ", "id": "x"}
        admitted = await session.submit(
            request_id="spaces", content="ok", submitter=spaces)
        self.assert_private(session, "spaces", spaces)
        self.assertIsNot(session._inputs["spaces"]["submitter"], spaces)
        await admitted.wait()

        for decision, code, status in (
                (False, "forbidden", 403),
                (None, "authorization-unavailable", 503)):
            self.decisions["submit"] = decision
            self.accesses.clear()
            await self.rejected(
                session, code, status, request_id="denied", content="ok",
                submitter=dict(ALICE))
            self.assertEqual(self.accesses, [{
                "action": "submit", "channel": "chat",
                "sessionId": session.session_id, "principal": PRINCIPAL,
                "submitter": ALICE}])
            self.assertIs(self.accesses[0]["principal"], session.principal)
        self.decisions.clear()

    async def test_other_modes_reject_submitter_without_auth_or_writes(self):
        running = PendingProtocol()
        self.create(running)
        chat = self.session()
        started = await chat.submit(request_id="owner", content="question")
        await asyncio.wait_for(running.started.wait(), 2)
        self.accesses.clear()
        await self.rejected(
            chat, "unsupported-capability", 400, request_id="steer",
            content="focus", mode="steer", submitter=dict(ALICE))
        await self.rejected(
            chat, "invalid-submitter", 400, request_id="steer-bad",
            content="focus", mode="steer", submitter={"id": "x"})
        self.assertEqual(self.accesses, [])
        self.assertEqual(running.calls, 1)
        running.release.set()
        await started.wait()
        await self.server.close()
        self.server = None

        protocol = FakeProtocol()
        self.create(protocol)
        for channel in ("gen", "flow", "tick"):
            session = self.session(channel)
            self.accesses.clear()
            await self.rejected(
                session, "unsupported-capability", 400, request_id="bound",
                content="input", submitter=dict(ALICE))
            await self.rejected(
                session, "unsupported-capability", 400, request_id="steer",
                content=None, mode="steer", submitter=dict(ALICE))
            self.assertEqual(self.accesses, [])
            self.assertEqual(session._inputs, {})
            plain = await session.submit(request_id="plain", content="input")
            self.assertNotIn("submitter", session._inputs["plain"])
            self.assertNotIn(
                "submitter",
                [item for item in self.accesses if item["action"] == "submit"][-1])
            await plain.wait()

    async def test_reentry_rechecks_the_first_binding(self):
        protocol = FakeProtocol()
        self.create(protocol)
        session = self.session()
        clock = ReentrantClock()
        time_util.use_clock(clock)
        cases = (
            ({"namespace": "people", "id": "inner"},
             {"namespace": "people", "id": "outer"}, "submitter-conflict"),
            ({"namespace": "people", "id": "same"},
             {"namespace": "people", "id": "same"}, None),
            (None, {"namespace": "people", "id": "outer"}, "submitter-conflict"),
            ({"namespace": "people", "id": "inner"}, None, None),
        )
        for index, (inner_id, outer_id, code) in enumerate(cases):
            request_id = f"same-{index}"
            nested = []
            committed = []

            def admit_inner(request_id=request_id, inner_id=inner_id,
                            nested=nested, committed=committed):
                parameters = {"request_id": request_id, "content": "inner"}
                if inner_id is not None:
                    parameters["submitter"] = dict(inner_id)
                nested.append(self.submit_sync(session, **parameters))
                committed.append(self.snapshot(session))

            clock.callback = admit_inner
            self.accesses.clear()
            parameters = {"request_id": request_id, "content": "outer"}
            if outer_id is not None:
                parameters["submitter"] = dict(outer_id)
            if code is None:
                result = await session.submit(**parameters)
                self.assertIs(result, nested[0])
            else:
                with self.assertRaises(ServiceError) as raised:
                    await session.submit(**parameters)
                self.assertEqual(
                    (raised.exception.code, raised.exception.status),
                    (code, 409))
            self.assertEqual(
                [item["action"] for item in self.accesses],
                ["submit", "submit", "read"])
            self.assertEqual(self.snapshot(session), committed[0])
            self.assertEqual(session._inputs[request_id]["content"], "inner")
            self.assertIs(session._submissions[request_id], nested[0])
            if inner_id is None:
                self.assertNotIn("submitter", session._inputs[request_id])
            else:
                self.assert_private(session, request_id, inner_id)

    async def test_last_queue_slot_reentry_replays_before_capacity(self):
        for outer, decision, code in (
                (BAKER, True, "submitter-conflict"),
                (ALICE, True, None),
                (BAKER, False, "forbidden")):
            if self.server is not None:
                await self.server.close()
                self.server = None
            protocol = PendingProtocol()
            self.create(protocol, limits={"maxQueuedInputs": 1})
            session = self.session()
            owner = await session.submit(request_id="owner", content="question")
            await asyncio.wait_for(protocol.started.wait(), 2)
            nested = []
            committed = []
            entered = False

            def authorize(access, nested=nested, committed=committed):
                nonlocal entered
                self.accesses.append(access["action"])
                if access["action"] == "submit" and not entered:
                    entered = True
                    nested.append(self.submit_sync(
                        session, request_id="last", content="inner",
                        submitter=dict(ALICE)))
                    committed.append(self.snapshot(session))
                if access["action"] == "read":
                    return decision
                return True

            self.accesses.clear()
            self.decisions.clear()
            session.authorize = authorize
            if code is None:
                result = await session.submit(
                    request_id="last", content="outer", submitter=dict(outer))
                self.assertIs(result, nested[0])
            else:
                with self.assertRaises(ServiceError) as raised:
                    await session.submit(
                        request_id="last", content="outer",
                        submitter=dict(outer))
                self.assertEqual(
                    (raised.exception.code, raised.exception.status),
                    (code, 409 if code == "submitter-conflict" else 403))
            self.assertEqual(self.accesses, ["submit", "submit", "read"])
            self.assertEqual(self.snapshot(session), committed[0])
            self.assertEqual(session._inputs["last"]["content"], "inner")
            self.assertEqual(session._inputs["last"]["status"], "queued")
            self.assert_private(session, "last", ALICE)
            self.assertIs(session._submissions["last"], nested[0])
            self.assertEqual(
                [record["requestId"] for record in session._inputs.values()
                 if record["status"] == "queued"],
                ["last"])
            protocol.release.set()
            await owner.wait()

    async def test_cold_open_keeps_the_private_binding(self):
        protocol = PendingProtocol()
        self.create(protocol)
        session = self.session()
        session_id = session.session_id
        await session.submit(request_id="running", content="first",
                             submitter=dict(ALICE))
        await asyncio.wait_for(protocol.started.wait(), 2)
        await session.submit(request_id="queued", content="second",
                             submitter=dict(BAKER))
        await self.server.close()
        self.server = None
        reopened = FakeProtocol(text="fresh")
        self.create(reopened)
        restored = self.server.open_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        self.assert_private(restored, "running", ALICE)
        self.assert_private(restored, "queued", BAKER)
        self.assertIs(restored.principal, PRINCIPAL)
        self.accesses.clear()
        await self.rejected(
            restored, "submitter-conflict", 409, request_id="running",
            content="other", submitter=dict(BAKER))
        self.assertEqual([item["action"] for item in self.accesses], ["read"])
        same = await restored.submit(
            request_id="queued", content="ignored", submitter=dict(BAKER))
        self.assertIs(same, restored._submissions["queued"])
        self.assertEqual(reopened.calls, 0)
        self.assertTrue(restored.recover())
        self.assertEqual(await restored._submissions["running"].wait(),
                         {"status": "failed", "code": "result-unknown"})
        self.assert_private(restored, "running", ALICE)
        self.assert_private(restored, "queued", BAKER)
        visible = self.public_text(restored, "running", reopened)
        self.assertNotIn("submitter", visible)
        self.assertNotIn("owner-a", visible)
        self.assertEqual(reopened.calls, 0)
