"""Session adopts original responses atomically and accounts storage failure."""

import asyncio
import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ModelError, ServiceError, create_agent_server,
                           define_generation_channel, define_interactive_channel,
                           define_loop_channel, define_workflow_channel)
from solaris_agent.core.model import succeeded_attempt
from solaris_agent.storage import journal as journal_module
from solaris_agent.storage import response

from . import test_compaction_trigger as compact
from .fakes import PRINCIPAL, PROVIDER, PendingProtocol
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, message_call,
                              observe_child)
from .test_workflow import END_SCHEMA, ScriptProtocol, text_result, tool_result


def content(text="你🙂\n\"\\ é", stop="stop", **fields):
    return {"type": "result", "text": text, "stop": stop,
            "blocks": [{"type": "reasoning", "text": "想🙂"},
                       {"type": "text", "text": text[:2]},
                       {"type": "reasoning", "text": "继续"},
                       {"type": "text", "text": text[2:]}], **fields}


class Metered:
    """Wrap actual protocol dispatches with cumulative observation events."""

    def __init__(self, protocol):
        self.protocol = protocol
        self.before_result = None
        self.calls = 0

    def stream(self, request):
        self.calls += 1
        return self.events(request)

    async def events(self, request):
        yield {"type": "usage", "usage": {"input": 7}, "finalFields": ["input"]}
        async for event in self.protocol.stream(request):
            if self.before_result is not None:
                self.before_result()
            if isinstance(event, dict) and event.get("type") == "result":
                event = {**event, "usage": {"output": 2},
                         "finalFields": ["output"]}
            yield event


class ResponseAdoptionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-response-adoption-")
        self.servers = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await server.close()
        self.temp.cleanup()

    def create(self, channel, protocol, *, provider=PROVIDER, directory=None,
               session_id=None):
        server = create_agent_server(
            data_dir=directory or Path(self.temp.name) / str(uuid4()),
            channels=[channel], providers=[provider], protocol=protocol,
            authorize=lambda _: True,
            resolve_credential=lambda *_: "secret")
        self.servers.append(server)
        return server.create_session(channel=channel.name, principal=PRINCIPAL,
                                     session_id=session_id or str(uuid4()))

    def channel(self, kind, *, read_output=None, direct=False):
        if kind == "generation":
            return define_generation_channel(
                name="flow", version="1", model="prov/text", instructions="Host.",
                read_output=read_output)
        if kind == "interactive":
            return define_interactive_channel(
                name="flow", version="1", model="prov/text", instructions="Main.")

        async def advance(_state, ctx):
            if direct:
                value = await ctx.request("stable", "probe", "host material")
                self.assertEqual(await ctx.request("stable", "probe"), value)
            else:
                value = await ctx.investigate("scan", "probe", "material")
            ctx.finish(value)

        define = define_loop_channel if kind == "loop" else define_workflow_channel
        options = {"interval_ms": 3600000} if kind == "loop" else {}
        return define(name="flow", version="1", initial=lambda _: {},
                      advance=advance, execute={"configurations": {"probe": {
                          "model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA}}}, **options)

    def requests(self, session):
        return {key: value for key, value in session._journal.records.items()
                if key.startswith("request:")}

    def attempts(self, session):
        return {key: value for key, value in session._journal.records.items()
                if key.startswith("attempt:")}

    def rows(self, session):
        return [json.loads(line) for line in
                session._journal.path.read_text(encoding="utf-8").splitlines()]

    def assert_adopted(self, session, *, count, direct=False):
        """Validate exact logical values, original metadata and physical batch."""
        succeeded = {key: value for key, value in self.attempts(session).items()
                     if value["status"] == "succeeded"}
        self.assertEqual(len(succeeded), count)
        rows = self.rows(session)
        for key, attempt in succeeded.items():
            reference = attempt["responseRef"]
            request_key = "request:" + reference
            request = session._journal.records[request_key]
            result = {field: attempt[field] for field in ("text", "blocks", "stop")}
            self.assertEqual(request["result"], result)
            self.assertEqual(set(request["result"]), {"text", "blocks", "stop"})
            self.assertIsNot(request["result"]["blocks"], attempt["blocks"])
            self.assertEqual(attempt["usage"], {"input": 7, "output": 2})
            self.assertEqual(set(attempt["finalFields"]), {"input", "output"})
            [(pending_seq, pending), (success_seq, saved)] = session._journal.versions(key)
            self.assertEqual(pending["status"], "pending")
            self.assertLess(pending_seq, success_seq)
            self.assertEqual(saved, attempt)
            self.assertEqual(attempt["number"], pending["number"])
            self.assertEqual(attempt["startedAt"], pending["startedAt"])
            versions = session._journal.versions(request_key)
            [(result_seq, adopted)] = [(seq, value) for seq, value in versions
                                       if "result" in value]
            self.assertEqual(result_seq, success_seq)
            before = [value for seq, value in versions if seq < result_seq][-1]
            self.assertEqual({k: v for k, v in adopted.items() if k != "result"}, before)
            physical = next(row for row in rows if row["seq"] == success_seq)
            changes = {change["id"]: change["value"] for change in physical["changes"]}
            self.assertIn(request_key, changes)
            self.assertEqual(changes[key]["responseRef"], reference)
            self.assertNotIn("text", changes[key])
            self.assertNotIn("blocks", changes[key])
            if direct:
                self.assertEqual(request["owner"], {"submissionId": "original"})
                self.assertEqual(session._workflow["requests"]["stable"],
                                 {"status": "completed", "text": result["text"],
                                  "responseRef": reference})
                self.assertEqual(changes["workflow"]["requests"]["stable"],
                                 {"status": "completed", "responseRef": reference})
        self.assertEqual(session._attempt_observations, {})
        totals = session.usage()["totals"]
        self.assertEqual(totals["attempts"], count)
        self.assertEqual(totals["tokens"]["total"], count * 9)
        return succeeded

    async def test_generation_main_direct_investigation_and_loop_cold_results(self):
        for kind, direct in (("generation", False), ("interactive", False),
                             ("workflow", True), ("workflow", False),
                             ("loop", False), ("loop", True)):
            with self.subTest(kind=kind, direct=direct):
                event = (content() if kind in ("generation", "interactive") or direct
                         else content("", "tools", toolCalls=tool_result(
                             ("end", '{"answer":"found"}'))["toolCalls"]))
                protocol = Metered(ScriptProtocol([event]))
                channel = self.channel(kind, direct=direct)
                session = self.create(channel, protocol)
                result = await (await session.submit(request_id="original", content="go")).wait()
                self.assertEqual(result["status"], "completed")
                self.assert_adopted(session, count=1, direct=direct)
                [request] = self.requests(session).values()
                self.assertEqual(request["result"], {
                    field: event[field] for field in ("text", "blocks", "stop")})
                saved = copy.deepcopy(session._journal.records)
                before = session._journal.path.read_bytes()
                directory = session._journal.path.parent.parent
                await self.servers[-1].close()
                cold_protocol = Metered(ScriptProtocol([]))
                cold = self.create(channel, cold_protocol, directory=directory,
                                   session_id=session.session_id)
                self.assertEqual(cold._journal.records, saved)
                self.assertEqual(await (await cold.submit(
                    request_id="original", content="different")).wait(), result)
                self.assertEqual(cold_protocol.calls, 0)
                self.assertEqual(cold._journal.path.read_bytes(), before)
                self.assert_adopted(cold, count=1, direct=direct)

    async def test_child_and_internal_ask_adopt_their_original_requests(self):
        parent = Lane([create_call("a"), observe_child(),
                       message_call("ask", "status?"), content("done")])
        child = Lane([content("", "tools", toolCalls=tool_result(
            ("end", '{"answer":"found"}'))["toolCalls"]), content("child reply")])
        protocol = Metered(RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child}))
        channel = define_interactive_channel(
            name="flow", version="1", model="prov/text", instructions=PARENT_MARKER,
            delegation=DELEGATION)
        session = self.create(channel, protocol)
        self.assertEqual(await (await session.submit(request_id="original", content="go")).wait(),
                         {"status": "completed", "output": "done"})
        self.assert_adopted(session, count=6)
        requests = self.requests(session).values()
        self.assertTrue(any(value["origin"] == "child-interactive" for value in requests))
        self.assertEqual(sum(value["purpose"] == "ask" for value in requests), 1)

    async def test_summary_and_replacement_keep_original_private_metadata(self):
        protocol = Metered(compact.ScriptedProtocol([compact.REPLY, compact.SUMMARY, "done"]))
        session = self.create(self.channel("interactive"), protocol, provider=compact.PROVIDER)
        self.assertEqual((await (await session.submit(request_id="first", content="q")).wait())
                         ["status"], "completed")
        self.assertEqual(await (await session.submit(request_id="second", content=compact.QUESTION)).wait(),
                         {"status": "completed", "output": "done"})
        self.assert_adopted(session, count=3)
        requests = self.requests(session).values()
        self.assertEqual(sum(value["purpose"] == "summary" for value in requests), 1)
        self.assertTrue(any("replaces" in value for value in requests))
        self.assertTrue(all("historySource" in value for value in requests))

    async def test_business_rejections_preserve_adopted_protocol_results(self):
        for event, code in ((content("short", "length"), "truncated-output"),
                            (content("", "tools", toolCalls=tool_result(
                                ("fetch", "{}"))["toolCalls"]), "unexpected-tool-call")):
            with self.subTest(code=code):
                protocol = Metered(ScriptProtocol([event]))
                session = self.create(self.channel("workflow", direct=True), protocol)
                self.assertEqual(await (await session.submit(request_id="original", content="go")).wait(),
                                 {"status": "failed", "code": code})
                self.assert_adopted(session, count=1)
                self.assertEqual(session._workflow["requests"], {})
                self.assertEqual(protocol.calls, 1)

        def reject(*_):
            raise ValueError("business output rejected")

        session = self.create(self.channel("generation", read_output=reject),
                              Metered(ScriptProtocol([content()])))
        self.assertEqual(await (await session.submit(request_id="original", content="go")).wait(),
                         {"status": "failed", "code": "invalid-output"})
        self.assert_adopted(session, count=1)

    async def test_escaped_large_generation_body_adoption_fits_original_limit(self):
        event = content('"' * 300000)
        naive = {"result": {field: event[field] for field in ("text", "blocks", "stop")},
                 "attempt": succeeded_attempt(event)}
        self.assertGreater(len(json.dumps(naive).encode()), journal_module.MAX_RECORD_BYTES)
        protocol = Metered(ScriptProtocol([event]))
        channel = self.channel("generation", read_output=lambda text, _: {"bytes": len(text)})
        session = self.create(channel, protocol)
        self.assertEqual(await (await session.submit(request_id="original", content="go")).wait(),
                         {"status": "completed", "output": {"bytes": 300000}})
        self.assert_adopted(session, count=1)
        self.assertTrue(all(len(line) <= journal_module.MAX_RECORD_BYTES
                            for line in session._journal.path.read_bytes().splitlines(keepends=True)))
        self.assertEqual(len(list(session._journal.path.with_suffix(".artifacts").glob("*.json"))), 1)

    def assert_storage_failed(self, session, *, expected_count=1):
        attempts = list(self.attempts(session).values())
        self.assertEqual(len(attempts), expected_count)
        [failed] = [value for value in attempts if value["status"] == "failed"]
        self.assertEqual(failed["error"], {"code": "storage-failed"})
        self.assertEqual(failed["usage"], {"input": 7, "output": 2})
        self.assertEqual(set(failed["finalFields"]), {"input", "output"})
        for field in ("text", "blocks", "toolCalls", "responseRef", "stop"):
            self.assertNotIn(field, failed)
        key = next(key for key, value in self.attempts(session).items() if value is failed)
        [(_, pending), (_, saved)] = session._journal.versions(key)
        self.assertEqual(saved, failed)
        self.assertEqual(failed["number"], pending["number"])
        self.assertEqual(failed["startedAt"], pending["startedAt"])
        ref = key[len("attempt:"):].rsplit(":", 1)[0]
        self.assertNotIn("result", session._journal.records["request:" + ref])
        self.assertEqual(session._attempt_observations, {})
        return failed

    async def test_body_failure_closes_original_input_without_resampling(self):
        for kind, direct in (("generation", False), ("interactive", False),
                             ("workflow", True), ("workflow", False),
                             ("loop", False)):
            with self.subTest(kind=kind, direct=direct):
                protocol = Metered(ScriptProtocol([content("x" * 10000)]))
                session = self.create(self.channel(kind, direct=direct), protocol)
                candidates = []
                original_append = session._append

                def append(changes, **kwargs):
                    for change in changes:
                        if change["id"].startswith("attempt:") and change["value"]["status"] == "succeeded":
                            candidates.append(copy.deepcopy(change["value"]))
                    return original_append(changes, **kwargs)

                error = ServiceError("storage-failed", 503)
                with mock.patch.object(response, "_write_body", side_effect=error) as write, \
                        mock.patch.object(session, "_append", side_effect=append):
                    result = await (await session.submit(request_id="original", content="go")).wait()
                self.assertEqual(result, {"status": "failed", "code": "storage-failed"})
                failed = self.assert_storage_failed(session)
                self.assertEqual(failed["finishedAt"], candidates[0]["finishedAt"])
                self.assertEqual(protocol.calls, 1)
                self.assertEqual(write.call_count, 1)
                if session._workflow is not None:
                    self.assertEqual(session._workflow["requests"], {})

    async def test_summary_body_failure_is_storage_failure_without_second_attempt(self):
        summary = content(compact.SUMMARY + "\n" + "x" * 10000)
        protocol = Metered(compact.ScriptedProtocol([compact.REPLY, summary, "must not run"]))
        session = self.create(self.channel("interactive"), protocol, provider=compact.PROVIDER)
        await (await session.submit(request_id="first", content="q")).wait()
        with mock.patch.object(response, "_write_body", side_effect=ServiceError("storage-failed", 503)):
            result = await (await session.submit(request_id="second", content=compact.QUESTION)).wait()
        self.assertEqual(result, {"status": "failed", "code": "storage-failed"})
        self.assert_storage_failed(session, expected_count=2)
        self.assertEqual(protocol.calls, 2)
        [summary_request] = [value for value in self.requests(session).values()
                             if value["purpose"] == "summary"]
        self.assertNotIn("result", summary_request)

    async def test_child_body_failure_closes_original_child(self):
        parent = Lane([create_call("a"), observe_child(), text_result("done")])
        child = Lane([content("x" * 10000)])
        protocol = Metered(RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child}))
        channel = define_interactive_channel(
            name="flow", version="1", model="prov/text", instructions=PARENT_MARKER,
            delegation=DELEGATION)
        session = self.create(channel, protocol)
        with mock.patch.object(response, "_write_body", side_effect=ServiceError("storage-failed", 503)):
            result = await (await session.submit(request_id="original", content="go")).wait()
        self.assertEqual(result, {"status": "completed", "output": "done"})
        self.assert_storage_failed(session, expected_count=4)
        [record] = [value for key, value in session._journal.records.items()
                    if key.startswith("conversation:child:")]
        self.assertEqual(record["status"], "failed")
        self.assertEqual(record["code"], "storage-failed")
        self.assertEqual(protocol.calls, 4)

    async def test_journal_io_failure_leaves_pending_observation_and_sequence(self):
        for mode in ("write", "fsync"):
            with self.subTest(mode=mode):
                protocol = Metered(ScriptProtocol([content()]))
                session = self.create(self.channel("generation"), protocol)
                captured = {}
                original_fsync = journal_module.os.fsync

                def fsync(fd):
                    if captured:
                        raise OSError("fsync refused")
                    return original_fsync(fd)

                def arm():
                    captured["seq"] = session._journal.seq
                    captured["bytes"] = session._journal.path.read_bytes()
                    captured["observations"] = dict(session._attempt_observations)
                    if mode == "write":
                        rejected = mock.Mock(wraps=session._journal._handle)
                        rejected.write.side_effect = OSError("write refused")
                        session._journal._handle = rejected

                protocol.before_result = arm
                with mock.patch.object(journal_module.os, "fsync", side_effect=fsync) if mode == "fsync" else mock.patch.object(protocol, "before_result", arm):
                    result = await (await session.submit(request_id="original", content="go")).wait()
                self.assertEqual(result, {"status": "failed", "code": "storage-failed"})
                self.assertEqual(session._journal.seq, captured["seq"])
                self.assertEqual(session._attempt_observations, captured["observations"])
                self.assertEqual([value["status"] for value in self.attempts(session).values()], ["pending"])
                self.assertTrue(all("result" not in value for value in self.requests(session).values()))
                if mode == "write":
                    self.assertEqual(session._journal.path.read_bytes(), captured["bytes"])
                self.assertTrue(session._journal._faulted)
                self.assertEqual(protocol.calls, 1)
                server = self.servers.pop()
                with self.assertRaises(ServiceError) as caught:
                    await server.close()
                self.assertEqual(caught.exception.code, "storage-failed")

    async def test_original_owner_and_request_ref_are_checked_without_guessing(self):
        for invalid in ("missing", "other-owner", "different-ref"):
            with self.subTest(invalid=invalid):
                protocol = PendingProtocol()
                session = self.create(self.channel("generation"), protocol)
                submission = await session.submit(request_id="original", content="go")
                await asyncio.wait_for(protocol.started.wait(), 1)
                [key] = self.requests(session)
                reference = key[len("request:"):]
                request = session._journal.records[key]
                changed = copy.deepcopy(request)
                if invalid == "missing":
                    session._journal.records.pop(key)
                elif invalid == "other-owner":
                    changed["owner"]["submissionId"] = "someone-else"
                    session._journal.records[key] = changed
                else:
                    changed["requestRef"] = "another-ref"
                    session._journal.records[key] = changed
                before = session._journal.path.read_bytes()
                try:
                    with self.assertRaises(ServiceError) as caught:
                        session._record_attempt("original", reference, succeeded_attempt(content()))
                    self.assertEqual(caught.exception.code, "corrupt-session")
                    self.assertEqual(session._journal.path.read_bytes(), before)
                    self.assertEqual(next(iter(self.attempts(session).values()))["status"], "pending")
                finally:
                    session._journal.records[key] = request
                    submission._cancel()
                    self.assertTrue(await submission._join(1))

    async def test_pending_failure_stop_close_and_queue_drop_never_adopt_late_result(self):
        for mode in ("pending", "failed", "stop", "close", "drop"):
            with self.subTest(mode=mode):
                if mode == "failed":
                    protocol = Metered(compact.ScriptedProtocol([ModelError("transport")]))
                else:
                    protocol = Metered(PendingProtocol(swallow_cancel=mode != "pending"))
                kind = "interactive" if mode == "drop" else "generation"
                session = self.create(self.channel(kind), protocol)
                submission = await session.submit(request_id="original", content="go")
                if mode == "failed":
                    self.assertEqual(await submission.wait(),
                                     {"status": "failed", "code": "transport", "retryable": True})
                else:
                    await asyncio.wait_for(protocol.protocol.started.wait(), 1)
                    self.assertTrue(all("result" not in request
                                        for request in self.requests(session).values()))
                    if mode == "pending":
                        submission._cancel()
                        self.assertTrue(await submission._join(1))
                    elif mode == "close":
                        await self.servers[-1].close()
                    else:
                        if mode == "drop":
                            queued = await session.submit(request_id="queued", content="queued")
                        await session.cancel()
                        self.assertEqual((await submission.wait())["status"], "cancelled")
                        if mode == "drop":
                            self.assertEqual((await queued.wait())["status"], "discarded")
                            self.assertFalse(any(request["owner"]["submissionId"] == "queued"
                                                 for request in self.requests(session).values()))
                self.assertTrue(all("result" not in request
                                    for request in self.requests(session).values()))
                self.assertTrue(all("responseRef" not in attempt
                                    for attempt in self.attempts(session).values()))
                self.assertEqual(protocol.calls, 1)

    async def test_revoked_direct_invocation_cannot_adopt_protocol_result(self):
        contexts = []

        async def advance(_state, ctx):
            contexts.append(ctx)
            await ctx.request("stable", "probe", "material")

        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda _: {}, advance=advance,
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": "Probe."}}})
        protocol = Metered(ScriptProtocol([content()]))
        protocol.before_result = lambda: contexts[0]._revoke()
        session = self.create(channel, protocol)
        submission = await session.submit(request_id="original", content="go")
        self.assertTrue(await submission._join(1))
        self.assertTrue(all("result" not in request
                            for request in self.requests(session).values()))
        self.assertTrue(all(attempt["status"] != "succeeded"
                            for attempt in self.attempts(session).values()))
        self.assertEqual(session._workflow["requests"], {})
        self.assertEqual(protocol.calls, 1)

    async def test_storage_failure_reuses_terminal_clock_and_raises_original_error(self):
        protocol = Metered(PendingProtocol())
        session = self.create(self.channel("generation"), protocol)
        submission = await session.submit(request_id="original", content="go")
        await asyncio.wait_for(protocol.protocol.started.wait(), 1)
        [(reference, _number)] = session._attempt_observations
        terminal = succeeded_attempt(content("x" * 10000))
        terminal["number"] = 1
        error = ServiceError("storage-failed", 503)
        with mock.patch.object(response, "_write_body", side_effect=error), \
                mock.patch("solaris_agent.session.session.now", side_effect=AssertionError("new clock")), \
                mock.patch("solaris_agent.core.model.attempt.now", side_effect=AssertionError("new clock")):
            with self.assertRaises(ServiceError) as caught:
                session._record_attempt("original", reference, terminal)
        self.assertIs(caught.exception, error)
        failed = next(iter(self.attempts(session).values()))
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed["finishedAt"], terminal["finishedAt"])
        self.assertEqual(failed["usage"], {"input": 7})
        self.assertEqual(session._attempt_observations, {})
        self.assertNotIn("result", session._journal.records["request:" + reference])
        submission._cancel()
        self.assertTrue(await submission._join(1))

    async def test_real_oversize_rejects_all_adoption_then_retries_original_guard(self):
        for port in ("_record_attempt", "_commit_sample"):
            with self.subTest(port=port):
                protocol = Metered(PendingProtocol())
                session = self.create(self.channel("generation") if port == "_record_attempt"
                                      else self.channel("workflow", direct=True), protocol)
                submission = await session.submit(request_id="original", content="go")
                await asyncio.wait_for(protocol.protocol.started.wait(), 1)
                [(reference, number)] = session._attempt_observations
                observation = session._attempt_observations[(reference, number)]
                key = "request:" + reference
                original = session._journal.records[key]
                before_request = copy.deepcopy(original)
                before = session._journal.path.read_bytes()
                seq = session._journal.seq
                oversized = succeeded_attempt(content("ok", toolCalls=[{
                    "id": "call", "name": "x" * journal_module.MAX_RECORD_BYTES,
                    "arguments": "{}"}]))
                good = succeeded_attempt(content("ok"))
                workflow = copy.deepcopy(session._workflow)
                if workflow is not None:
                    workflow["requests"]["stable"] = {"status": "completed", "text": "ok"}

                def commit(attempt):
                    if port == "_record_attempt":
                        return session._record_attempt("original", reference, attempt)
                    session._commit_sample("original", reference, attempt, workflow)

                with self.assertRaises(ServiceError) as caught:
                    commit(oversized)
                self.assertEqual(caught.exception.code, "record-too-large")
                self.assertEqual(session._journal.seq, seq)
                self.assertEqual(session._journal.path.read_bytes(), before)
                self.assertIs(session._journal.records[key], original)
                self.assertEqual(original, before_request)
                self.assertEqual(next(iter(self.attempts(session).values()))["status"], "pending")
                self.assertIs(session._attempt_observations[(reference, number)], observation)
                self.assertFalse(session._journal._faulted)
                observation.observe({"type": "usage", "usage": {"output": 4}, "finalFields": ["output"]})
                commit(good)
                adopted = session._journal.records[key]
                self.assertEqual(adopted["result"]["text"], "ok")
                self.assertIsNot(adopted, original)
                self.assertEqual(original, before_request)
                saved = next(iter(self.attempts(session).values()))
                self.assertEqual(saved["usage"], {"input": 7, "output": 4})
                self.assertIsNot(adopted["result"]["blocks"], saved["blocks"])
                self.assertEqual(session._attempt_observations, {})
                saved_bytes = session._journal.path.read_bytes()
                commit(good)
                self.assertEqual(session._journal.path.read_bytes(), saved_bytes)
                submission._cancel()
                self.assertTrue(await submission._join(1))
