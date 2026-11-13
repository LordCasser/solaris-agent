"""Real dispatch observations survive stop, close and rejected terminal writes."""

import asyncio
import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ModelError, ServiceError, create_agent_server,
                           define_interactive_channel, define_workflow_channel)
from solaris_agent.core.model import run_attempt, succeeded_attempt
from solaris_agent.session import session as session_module
from solaris_agent.storage import journal as journal_module

from .fakes import FakeProtocol, PRINCIPAL, PROVIDER, make_server
from .test_compaction_trigger import (PROVIDER as SMALL_PROVIDER, QUESTION,
                                      REPLY)
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, message_call,
                              tool_result)
from .test_workflow import END_SCHEMA


class ObservedPark:
    """Publish a confirmed input and provisional output before parking."""

    def __init__(self, *, ignore_cancel=False, input_tokens=7, result_first=False):
        self.ignore_cancel = ignore_cancel
        self.input_tokens = input_tokens
        self.result_first = result_first
        self.calls = 0
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.cancelled = asyncio.Event()

    def stream(self, _request):
        self.calls += 1
        return self.events()

    async def events(self):
        yield {"type": "usage", "usage": {"input": self.input_tokens, "cacheRead": 2},
               "finalFields": ["input", "cacheRead"]}
        yield {"type": "result" if self.result_first else "usage",
               "text": "early", "stop": "stop", "usage": {"output": 3}}
        self.started.set()
        while not self.release.is_set():
            try:
                await self.release.wait()
            except asyncio.CancelledError:
                self.cancelled.set()
                if not self.ignore_cancel:
                    raise
        yield {"type": "usage", "usage": {"input": 999, "output": 999},
               "finalFields": ["input", "output"]}
        yield {"type": "result", "text": "late", "stop": "stop"}


class StoppedAttemptUsageTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-stopped-usage-")
        self.servers = []
        self.gates = []
        self.bound = mock.patch.object(session_module, "STOP_WAIT_SECONDS", .01)
        self.bound.start()

    async def asyncTearDown(self):
        for gate in self.gates:
            gate.set()
        for server in self.servers:
            await server.close()
        self.bound.stop()
        self.temp.cleanup()

    def generation(self, protocol, *, data_dir=None, session_id=None, **options):
        directory = data_dir or Path(self.temp.name) / str(len(self.servers))
        server = make_server(directory, protocol, **options)
        self.servers.append(server)
        if isinstance(protocol, ObservedPark):
            self.gates.append(protocol.release)
        return server.create_session(channel="gen", principal=PRINCIPAL,
                                     session_id=session_id or str(uuid4()))

    def create(self, channel, protocol, *, providers=None):
        server = create_agent_server(
            data_dir=Path(self.temp.name) / str(len(self.servers)),
            channels=[channel], providers=providers or [PROVIDER], protocol=protocol,
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _reference: "secret")
        self.servers.append(server)
        return server.create_session(channel=channel.name, session_id=str(uuid4()),
                                     principal=PRINCIPAL)

    def attempts(self, session):
        return {key: value for key, value in session._journal.records.items()
                if key.startswith("attempt:")}

    def assert_observed(self, attempt, input_tokens=7):
        self.assertEqual(attempt["usage"],
                         {"input": input_tokens, "cacheRead": 2, "output": 3})
        self.assertEqual(set(attempt["finalFields"]), {"input", "cacheRead"})

    async def stop_and_reopen(self, *, close, ignore_cancel, result_first=False):
        protocol = ObservedPark(ignore_cancel=ignore_cancel,
                                result_first=result_first)
        session = self.generation(protocol)
        submission = await session.submit(request_id="original", content="input")
        await asyncio.wait_for(protocol.started.wait(), 1)
        [identity] = session._attempt_observations
        observation = session._attempt_observations[identity]
        self.assertTrue(observation.active)
        [pending] = self.attempts(session).values()
        self.assertNotIn("usage", pending)  # No per-event Journal writes.
        if close:
            await session.close()
        else:
            self.assertEqual(await session.cancel(), {"status": "cancelled"})
            self.assertEqual(await submission.wait(), {"status": "cancelled"})
        [terminal] = self.attempts(session).values()
        self.assertEqual(terminal["error"], {"code": "stop-unknown"})
        self.assert_observed(terminal)
        self.assertEqual(session._attempt_observations, {})
        self.assertFalse(observation.active)
        with self.assertRaises(asyncio.CancelledError):
            session._observe_attempt("original", *identity)
        frozen = copy.deepcopy(terminal)
        saved = session._journal.path.read_bytes()
        protocol.release.set()
        self.assertTrue(await submission._join(1))
        self.assertEqual(self.attempts(session), {next(iter(self.attempts(session))): frozen})
        self.assertEqual(session._journal.path.read_bytes(), saved)
        self.assertFalse(observation.active)
        if not close:
            totals = session.usage(request_id="original")["totals"]
            self.assertEqual(totals["tokens"]["input"], {
                "observed": 7, "reportedAttempts": 1, "finalAttempts": 1})
            self.assertEqual(totals["tokens"]["output"]["finalAttempts"], 0)
            self.assertIsNone(totals["tokens"]["total"])
        directory = session._journal.path.parent.parent
        await self.servers[-1].close()
        cold_protocol = FakeProtocol()
        cold = self.generation(cold_protocol, data_dir=directory,
                               session_id=session.session_id)
        cold_totals = cold.usage(request_id="original")["totals"]
        self.assertEqual(cold_totals["tokens"]["input"]["observed"], 7)
        self.assertEqual(cold_totals["tokens"]["output"]["observed"], 3)
        self.assertEqual(cold_totals["incompleteAttempts"], 1)
        self.assertIsNone(cold_totals["tokens"]["total"])
        self.assertEqual(cold_protocol.calls, 0)
        self.assertEqual(cold._attempt_observations, {})
        self.assertEqual(cold._journal.path.read_bytes(), saved)
        self.assertEqual(cold._journal.records["input:original"]["status"],
                         "accepted" if close else "cancelled")

    async def test_timely_cancel_keeps_usage_and_confirmations(self):
        await self.stop_and_reopen(close=False, ignore_cancel=False)

    async def test_timely_close_keeps_usage_and_confirmations(self):
        await self.stop_and_reopen(close=True, ignore_cancel=False)

    async def test_bounded_cancel_seals_before_late_provider_events(self):
        await self.stop_and_reopen(close=False, ignore_cancel=True)

    async def test_bounded_close_seals_before_late_provider_events(self):
        await self.stop_and_reopen(close=True, ignore_cancel=True)

    async def test_close_rejects_late_success_and_error_before_terminal_freeze(self):
        for kind in ("generation", "interactive"):
            for fail in (False, True):
                with self.subTest(kind=kind, fail=fail):
                    class Late(ObservedPark):
                        async def events(self):
                            yield {"type": "usage", "usage": {"input": 7},
                                   "finalFields": ["input"]}
                            self.started.set()
                            try:
                                await self.release.wait()
                            except asyncio.CancelledError:
                                self.cancelled.set()
                                await self.release.wait()
                            if fail:
                                raise ModelError("transport")
                            yield {"type": "result", "text": "late", "stop": "stop"}

                    protocol = Late()
                    if kind == "generation":
                        session = self.generation(protocol)
                    else:
                        channel = define_interactive_channel(
                            name="chat", version="1", model="prov/text",
                            instructions="Chat briefly.")
                        session = self.create(channel, protocol)
                        self.gates.append(protocol.release)
                    await session.submit(request_id="original", content="input")
                    await asyncio.wait_for(protocol.started.wait(), 1)
                    with mock.patch.object(session_module, "STOP_WAIT_SECONDS", .2):
                        closing = asyncio.create_task(session.close())
                        await asyncio.wait_for(protocol.cancelled.wait(), 1)
                        protocol.release.set()
                        await asyncio.wait_for(closing, 1)
                    [attempt] = self.attempts(session).values()
                    self.assertEqual(attempt["error"], {"code": "stop-unknown"})
                    self.assertEqual(attempt["usage"], {"input": 7})
                    self.assertEqual(attempt["finalFields"], ["input"])
                    self.assertEqual(session._journal.records["input:original"]["status"],
                                     "accepted")
                    self.assertNotIn("stop", session._journal.records)
                    self.assertEqual(session._attempt_observations, {})
                    if kind == "interactive":
                        self.assertEqual({turn["status"] for turn in session._turns.values()},
                                         {"running"})

    async def test_result_observed_before_stream_ends_survives_cancel(self):
        await self.stop_and_reopen(close=False, ignore_cancel=False,
                                   result_first=True)

    async def test_deadline_keeps_public_metrics_and_releases_handle(self):
        protocol = ObservedPark()
        session = self.generation(protocol, limits={"timeoutMs": 20})
        submission = await session.submit(request_id="original", content="input")
        self.assertEqual(await submission.wait(), {"status": "failed", "code": "deadline"})
        [terminal] = self.attempts(session).values()
        self.assert_observed(terminal)
        self.assertEqual(terminal["error"], {"code": "deadline"})
        self.assertEqual(session._attempt_observations, {})
        self.assertEqual(session.usage()["totals"]["tokens"]["input"]["observed"], 7)
        self.assertIsNone(session.usage()["totals"]["tokens"]["total"])

    async def test_error_keeps_public_metrics_and_releases_handle(self):
        class Failure(ObservedPark):
            async def events(self):
                yield {"type": "usage", "usage": {"input": 7, "output": 3},
                       "finalFields": ["input"]}
                raise ModelError("transport")

        session = self.generation(Failure())
        submission = await session.submit(request_id="original", content="input")
        self.assertEqual(await submission.wait(), {"status": "failed", "code": "transport", "retryable": True})
        self.assertEqual(session._attempt_observations, {})
        totals = session.usage()["totals"]
        self.assertEqual(totals["tokens"]["input"]["finalAttempts"], 1)
        self.assertEqual(totals["tokens"]["output"]["observed"], 3)
        self.assertIsNone(totals["tokens"]["total"])

    async def test_real_record_too_large_preserves_observation_for_retry(self):
        for port in ("_record_attempt", "_commit_sample", "_record_stop_unknown"):
            with self.subTest(port=port):
                protocol = ObservedPark()
                if port == "commit_sample":
                    async def advance(_state, ctx):
                        await ctx.request("sample", "probe", "input")

                    channel = define_workflow_channel(
                        name="flow", version="1", initial=lambda _content: {},
                        advance=advance, execute={"configurations": {"probe": {
                            "model": "prov/text", "instructions": "Sample."}}})
                    session = self.create(channel, protocol)
                    self.gates.append(protocol.release)
                else:
                    session = self.generation(protocol)
                submission = await session.submit(request_id="original", content="input")
                await asyncio.wait_for(protocol.started.wait(), 1)
                [(reference, number)] = session._attempt_observations
                observation = session._attempt_observations[(reference, number)]
                before = session._journal.path.read_bytes()
                seq = session._journal.seq
                terminal = succeeded_attempt({"text": "ok", "stop": "stop"})
                workflow = copy.deepcopy(session._workflow)
                if workflow is not None:
                    workflow["requests"]["sample"] = {"status": "completed", "text": "ok"}

                def commit():
                    if port == "_record_stop_unknown":
                        session._record_stop_unknown("original")
                    elif port == "_commit_sample":
                        session._commit_sample("original", reference, terminal, workflow)
                    else:
                        session._record_attempt("original", reference, terminal)

                with mock.patch.object(journal_module, "MAX_RECORD_BYTES", 1):
                    with self.assertRaises(ServiceError) as caught:
                        commit()
                self.assertEqual(caught.exception.code, "record-too-large")
                self.assertEqual(session._journal.seq, seq)
                self.assertEqual(session._journal.path.read_bytes(), before)
                [pending] = self.attempts(session).values()
                self.assertEqual(pending["status"], "pending")
                self.assertIs(session._attempt_observations[(reference, number)], observation)
                self.assertTrue(observation.active)
                # A rejected candidate did not seal or discard the live fold.
                observation.observe({"usage": {"output": 4}})
                commit()
                [settled] = self.attempts(session).values()
                self.assertEqual(settled["usage"], {"input": 7, "cacheRead": 2, "output": 4})
                self.assertEqual(set(settled["finalFields"]), {"input", "cacheRead"})
                self.assertEqual(session._attempt_observations, {})
                saved = session._journal.path.read_bytes()
                observation.observe({"usage": {"input": 999}})
                self.assertFalse(session._record_attempt("original", reference, terminal))
                session._record_stop_unknown("original")
                self.assertEqual(session._journal.path.read_bytes(), saved)
                self.assertEqual(session.usage()["totals"]["tokens"]["input"]["observed"], 7)
                submission._cancel()
                self.assertTrue(await submission._join(1))

    async def test_inactive_handle_cannot_dispatch_the_pending_identity_again(self):
        protocol = ObservedPark()
        session = self.generation(protocol)
        submission = await session.submit(request_id="original", content="input")
        await asyncio.wait_for(protocol.started.wait(), 1)
        [(reference, number)] = session._attempt_observations
        handle = session._attempt_observations[(reference, number)]
        submission._cancel()
        self.assertTrue(await submission._join(1))
        self.assertFalse(handle.active)
        self.assertIs(session._observe_attempt("original", reference, number), handle)
        other_protocol = FakeProtocol()
        request = session._journal.records["request:" + reference]
        with self.assertRaises(asyncio.CancelledError):
            await run_attempt(other_protocol, PROVIDER, request, "secret",
                              observation=handle)
        self.assertEqual(other_protocol.calls, 0)
        session._record_stop_unknown("original")
        [terminal] = self.attempts(session).values()
        self.assert_observed(terminal)

    async def test_stop_clock_reentry_cannot_replace_an_already_saved_terminal(self):
        protocol = ObservedPark()
        session = self.generation(protocol)
        submission = await session.submit(request_id="original", content="input")
        await asyncio.wait_for(protocol.started.wait(), 1)
        [(reference, _number)] = session._attempt_observations
        terminal = succeeded_attempt({"text": "already committed", "stop": "stop"})

        def clock():
            self.assertTrue(session._record_attempt("original", reference, terminal))
            return "2026-11-04T00:00:00.000Z"

        with mock.patch("solaris_agent.core.model.attempt.now", side_effect=clock):
            session._record_stop_unknown("original")
        [stored] = self.attempts(session).values()
        self.assertEqual(stored["status"], "succeeded")
        self.assert_observed(stored)
        self.assertEqual(session._attempt_observations, {})
        submission._cancel()
        self.assertTrue(await submission._join(1))

    async def test_concurrent_siblings_keep_their_own_observations(self):
        parks = {key: ObservedPark(input_tokens=count)
                 for key, count in (("K1", 11), ("K2", 22))}
        self.gates.extend(park.release for park in parks.values())

        class Protocol:
            def stream(self, request):
                key = request["payload"]["messages"][1]["content"]
                return parks[key].stream(request)

        async def advance(_state, ctx):
            ctx.finish(await asyncio.gather(
                *(ctx.investigate(key, "probe", key) for key in parks)))

        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda _content: {}, advance=advance,
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": "Probe.", "end": END_SCHEMA}}})
        session = self.create(channel, Protocol())
        submission = await session.submit(request_id="original", content="input")
        await asyncio.wait_for(asyncio.gather(*(p.started.wait() for p in parks.values())), 1)
        before = session._journal.seq
        await session.cancel()
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        attempts = self.attempts(session)
        self.assertEqual(len(attempts), 2)
        for key, attempt in attempts.items():
            reference = key[len("attempt:"):].rsplit(":", 1)[0]
            request = session._journal.records["request:" + reference]
            lane = request["messages"][1]["content"]
            self.assertEqual(request["owner"]["submissionId"], "original")
            self.assert_observed(attempt, parks[lane].input_tokens)
        self.assertEqual(session._attempt_observations, {})
        totals = session.usage(request_id="original")["totals"]
        self.assertEqual(totals["attempts"], 2)
        self.assertEqual(totals["tokens"]["input"]["observed"], 33)
        settlements = [row for row in map(json.loads, session._journal.path.read_text().splitlines())
                       if row["seq"] > before and sum(
                           change["id"] in attempts for change in row["changes"]) == 2]
        self.assertEqual(len(settlements), 1)

    async def test_real_summary_second_attempt_keeps_its_number(self):
        parked = ObservedPark(input_tokens=17)
        self.gates.append(parked.release)

        class Protocol:
            def __init__(self):
                self.calls = 0

            def stream(self, request):
                self.calls += 1
                if self.calls == 3:
                    return parked.stream(request)
                return self.events(self.calls)

            async def events(self, number):
                if number == 1:
                    yield {"type": "result", "text": REPLY, "stop": "stop"}
                else:
                    yield {"type": "usage", "usage": {"input": 5}, "finalFields": ["input"]}
                    raise ModelError("transport")

        protocol = Protocol()
        channel = define_interactive_channel(name="chat", version="1", model="prov/text",
                                             instructions="Chat briefly.")
        session = self.create(channel, protocol, providers=[SMALL_PROVIDER])
        first = await session.submit(request_id="first", content="q")
        self.assertEqual((await first.wait())["status"], "completed")
        submission = await session.submit(request_id="original", content=QUESTION)
        await asyncio.wait_for(parked.started.wait(), 1)
        await session.cancel()
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        [summary_ref] = [key[len("request:"):] for key, value in session._journal.records.items()
                         if key.startswith("request:") and value["purpose"] == "summary"]
        first_attempt = session._journal.records[f"attempt:{summary_ref}:1"]
        second_attempt = session._journal.records[f"attempt:{summary_ref}:2"]
        self.assertEqual(first_attempt["usage"], {"input": 5})
        self.assert_observed(second_attempt, 17)
        self.assertEqual(second_attempt["number"], 2)
        self.assertEqual(second_attempt["error"], {"code": "stop-unknown"})
        totals = session.usage(request_id="original")["totals"]
        self.assertEqual(totals["attempts"], 2)
        self.assertEqual(totals["tokens"]["input"]["observed"], 22)
        self.assertEqual(protocol.calls, 3)
        self.assertEqual(session._attempt_observations, {})

    async def test_real_ask_uses_sender_identity_and_child_keeps_its_own(self):
        parked = ObservedPark(input_tokens=19)
        self.gates.append(parked.release)
        parent = Lane([create_call("child"), message_call("ask", "what is known")])
        child = Lane([tool_result(("end", '{"answer":"child done"}'))])
        router = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})

        class Protocol:
            def stream(self, request):
                if any("Answer this inquiry only" in message.get("content", "")
                       for message in request["payload"]["messages"]):
                    return parked.stream(request)
                return router.stream(request)

        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=PARENT_MARKER,
            delegation=DELEGATION)
        session = self.create(channel, Protocol())
        submission = await session.submit(request_id="original", content="input")
        await asyncio.wait_for(parked.started.wait(), 1)
        await session.cancel()
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        [(reference, request)] = [(key[len("request:"):], value)
                                  for key, value in session._journal.records.items()
                                  if key.startswith("request:") and value["purpose"] == "ask"]
        self.assertEqual(request["owner"]["conversationKey"], "conversation:main")
        self.assertEqual(request["owner"]["submissionId"], "original")
        attempt = session._journal.records[f"attempt:{reference}:1"]
        self.assert_observed(attempt, 19)
        self.assertEqual(attempt["number"], 1)
        self.assertEqual(attempt["error"], {"code": "stop-unknown"})
        self.assertEqual(session.usage()["byPurpose"][-1]["purpose"], "ask")
        self.assertEqual(session._attempt_observations, {})
