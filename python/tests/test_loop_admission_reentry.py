"""Public loop admission rechecks its fixed input after host callback reentry."""

import copy
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ServiceError, create_agent_server, define_loop_channel
from solaris_agent.util import time as time_util

from .fakes import PRINCIPAL, PROVIDER
from .test_loop import FakeClock, HOUR_MS, ScriptProtocol


class LoopAdmissionReentryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-loop-reentry-")
        self.servers = []
        self.clock = FakeClock()
        self.previous_clock = time_util.clock()
        time_util.use_clock(self.clock)

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await server.close()
        time_util.use_clock(self.previous_clock)
        self.temp.cleanup()

    def submit_sync(self, session, **arguments):
        coroutine = session.submit(**arguments)
        try:
            with self.assertRaises(StopIteration) as raised:
                coroutine.send(None)
            return raised.exception.value
        finally:
            coroutine.close()

    def snapshot(self, session):
        return (session._journal.seq, session._journal.path.read_bytes(),
                copy.deepcopy(session._journal.records),
                copy.deepcopy(session._inputs), dict(session._submissions),
                copy.deepcopy(session._workflow), copy.deepcopy(session._loop),
                session._active)

    def create(self, initial, advance, progress=None):
        channel = define_loop_channel(
            name="tick", version="1", interval_ms=HOUR_MS,
            execute={"configurations": {
                "ask": {"model": "prov/text", "instructions": "Ask."}}},
            initial=initial, advance=advance, progress=progress)
        server = create_agent_server(
            data_dir=Path(self.temp.name) / str(uuid4()), channels=[channel],
            providers=[PROVIDER], protocol=ScriptProtocol([]),
            authorize=lambda _: True,
            resolve_credential=lambda _principal, _ref: "secret")
        self.servers.append(server)
        return server.create_session(channel="tick", session_id=str(uuid4()),
                                     principal=PRINCIPAL)

    async def test_different_id_reentry_keeps_only_inner_fixed_input(self):
        for callback in ("initial", "progress"):
            with self.subTest(callback=callback):
                calls, advanced, inner, committed = [], [], [], []
                session = None

                def reenter(content):
                    calls.append(content)
                    if content == "outer":
                        inner.append(self.submit_sync(
                            session, request_id="inner", content="fixed"))
                        committed.append(self.snapshot(session))

                def initial(content):
                    if callback == "initial":
                        reenter(content)
                    return {"input": content}

                def progress(value):
                    reenter(value["state"]["input"])
                    return {"input": value["state"]["input"]}

                def advance(value, ctx):
                    advanced.append((value["round"], value["state"]["input"]))
                    ctx.finish(value["state"]["input"])

                session = self.create(initial, advance,
                                      progress if callback == "progress" else None)
                with self.assertRaises(ServiceError) as raised:
                    await session.submit(request_id="outer", content="outer")
                self.assertEqual((raised.exception.code, raised.exception.status),
                                 ("input-limit", 409))
                self.assertEqual(self.snapshot(session), committed[0])
                self.assertEqual(calls, ["outer", "fixed"])
                self.assertEqual(set(session._inputs), {"inner"})
                self.assertEqual(session._loop["first"], "inner")
                self.assertEqual(session._workflow["state"], {"input": "fixed"})
                self.assertEqual(advanced, [])
                self.assertEqual((await inner[0].wait())["output"], "fixed")
                self.assertEqual(advanced, [(1, "fixed")])
                self.clock.at("2026-01-01T11:00:00+00:00")
                self.assertEqual(self.clock.fire_due(), 1)
                scheduled = next(value for key, value in session._submissions.items()
                                 if key != "inner")
                self.assertEqual((await scheduled.wait())["output"], "fixed")
                self.assertEqual(advanced, [(1, "fixed"), (2, "fixed")])
                await self.servers[-1].close()
                self.clock.at("2026-01-01T10:00:00+00:00")

    async def test_same_id_reentry_returns_inner_only_with_current_read(self):
        for decision, code, status in ((True, None, None),
                                       (False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            with self.subTest(decision=decision):
                calls, inner, committed, reads = [], [], [], []
                session = None

                def initial(content):
                    calls.append(content)
                    if content == "outer":
                        inner.append(self.submit_sync(
                            session, request_id="same", content="fixed"))
                        committed.append(self.snapshot(session))
                    return {"input": content}

                def authorize(access):
                    if access["action"] == "read":
                        reads.append(access)
                        return decision
                    return True

                session = self.create(
                    initial, lambda value, ctx: ctx.finish(value["state"]))
                session.authorize = authorize
                if code is None:
                    result = await session.submit(request_id="same", content="outer")
                    self.assertIs(result, inner[0])
                else:
                    with self.assertRaises(ServiceError) as raised:
                        await session.submit(request_id="same", content="outer")
                    self.assertEqual((raised.exception.code, raised.exception.status),
                                     (code, status))
                self.assertEqual(len(reads), 1)
                self.assertEqual(self.snapshot(session), committed[0])
                self.assertEqual(calls, ["outer", "fixed"])
                self.assertIs(session._submissions["same"], inner[0])
                self.assertEqual(session._inputs["same"]["content"], "fixed")
                await inner[0].wait()
