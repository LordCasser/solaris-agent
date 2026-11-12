"""Public request-ID limits stay independent of Journal record namespaces."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel,
                           define_interactive_channel, define_loop_channel,
                           define_workflow_channel)
from solaris_agent.records import checkpoint
from solaris_agent.storage.journal import MAX_RECORD_BYTES, Journal

from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER
from .test_workflow import END_SCHEMA, ScriptProtocol, tool_result


class RequestIdLengthTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-id-length-")
        self.data_dir = Path(self.temp.name)
        self.server = None
        self.parsed = []
        self.actions = []
        self.read_decision = True

    async def asyncTearDown(self):
        if self.server is not None:
            await asyncio.wait_for(self.server.close(), 3)
        self.temp.cleanup()

    def create(self, protocol, *, advance=None):
        def initial(content):
            self.parsed.append(content)
            return {"input": content}

        async def sample(state, ctx):
            if not state["saved"]:
                ctx.save(await ctx.request("sample", "ask", "question"))
            else:
                ctx.finish(state["saved"]["1"])

        def authorize(access):
            self.actions.append(access["action"])
            if access["action"] == "read":
                return self.read_decision
            return True

        execute = {"configurations": {
            "ask": {"model": "prov/text", "instructions": "Answer."},
            "probe": {"model": "prov/text", "instructions": "Investigate.",
                      "end": END_SCHEMA}}}
        channels = [
            define_generation_channel(
                name="gen", version="1", model="prov/text",
                instructions="Answer."),
            define_interactive_channel(
                name="chat", version="1", model="prov/text",
                instructions="Chat."),
            define_workflow_channel(
                name="flow", version="1", execute=execute, initial=initial,
                advance=advance or sample),
            define_loop_channel(
                name="tick", version="1", interval_ms=3600000,
                execute=execute, initial=initial, advance=advance or sample),
        ]
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=channels, providers=[PROVIDER],
            protocol=protocol, authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret")

    def session(self, channel, session_id=None):
        return self.server.create_session(
            channel=channel, session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    def unchanged(self, session, protocol):
        return (session._journal.seq, session._journal.path.read_bytes(),
                session._journal.snapshot(), dict(session._submissions),
                session._active, list(self.parsed), protocol.calls)

    def rows(self, session):
        return [json.loads(line) for line in
                session._journal.path.read_text(encoding="utf-8").splitlines()]

    async def rejected(self, operation, code, status=400, **parameters):
        with self.assertRaises(ServiceError) as raised:
            await asyncio.wait_for(operation(**parameters), 2)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         (code, status))

    async def test_submit_lengths_preserve_original_identity(self):
        protocol = FakeProtocol(text="saved answer")
        self.create(protocol)
        for channel in ("gen", "chat", "flow", "tick"):
            for length in (128, 122, 123, 129):
                with self.subTest(channel=channel, length=length):
                    session = self.session(channel)
                    request_id = "R" + "x" * (length - 1)
                    before = self.unchanged(session, protocol)
                    if length == 129:
                        await self.rejected(
                            session.submit, "invalid-request-id",
                            request_id=request_id, content="input")
                        self.assertEqual(self.unchanged(session, protocol),
                                         before)
                        continue
                    submission = await session.submit(
                        request_id=request_id, content="input")
                    self.assertEqual(
                        await asyncio.wait_for(submission.wait(), 2),
                        {"status": "completed", "output": "saved answer"})
                    inputs = [change for row in self.rows(session)
                              for change in row["changes"]
                              if change["id"].startswith("input:")]
                    self.assertTrue(inputs)
                    self.assertTrue(all(
                        change["id"] == "input:" + request_id
                        and change["value"]["requestId"] == request_id
                        for change in inputs))
                    self.assertEqual(set(session._submissions), {request_id})

    async def test_cold_long_id_retries_keep_result_and_current_read_authority(self):
        first = FakeProtocol(text="saved answer")
        self.create(first)
        request_id = "R" * 128
        originals = []
        for channel in ("gen", "chat", "flow", "tick"):
            session = self.session(channel)
            submission = await session.submit(
                request_id=request_id, content="original")
            result = await asyncio.wait_for(submission.wait(), 2)
            originals.append((channel, session.session_id, result))
        parsed = list(self.parsed)
        await asyncio.wait_for(self.server.close(), 3)
        self.server = None
        cold = FakeProtocol(text="must not run")
        self.create(cold)
        for channel, session_id, result in originals:
            restored = self.session(channel, session_id)
            original = restored._submissions[request_id]
            before = self.unchanged(restored, cold)
            for entry in ("submit", "interrupt_and_send", "continue_workflow"):
                parameters = {"request_id": request_id, "branch_id": []}
                if entry != "continue_workflow":
                    parameters["content"] = None
                if entry == "interrupt_and_send":
                    parameters.update(turn_id=[], scope="invalid",
                                      queue="invalid")
                for decision, code, status in (
                        (False, "forbidden", 403),
                        (None, "authorization-unavailable", 503),
                        (True, None, None)):
                    with self.subTest(channel=channel, entry=entry,
                                      read=decision):
                        self.read_decision = decision
                        self.actions.clear()
                        operation = getattr(restored, entry)
                        if code is None:
                            repeated = await operation(**parameters)
                            self.assertIs(repeated, original)
                            self.assertEqual(await repeated.wait(), result)
                        else:
                            await self.rejected(operation, code, status,
                                                **parameters)
                        self.assertEqual(
                            self.actions, ["cancel", "read"]
                            if entry == "interrupt_and_send" else ["read"])
                        self.assertEqual(self.unchanged(restored, cold),
                                         before)
        self.assertEqual(self.parsed, parsed)
        self.assertEqual(first.calls, 4)
        self.assertEqual(cold.calls, 0)

    async def test_busy_interrupt_long_id_is_atomic_and_129_never_stops(self):
        protocol = PendingProtocol(text="replacement answer")
        self.create(protocol)
        session = self.session("chat")
        original = await session.submit(request_id="original", content="input")
        await asyncio.wait_for(protocol.started.wait(), 2)
        turn_id = session._journal.records["input:original"]["turnId"]
        branch_id = session._journal.records["current"]["branchId"]
        before = self.unchanged(session, protocol)
        try:
            await self.rejected(
                session.interrupt_and_send, "invalid-request-id",
                request_id="R" * 129, content="replacement",
                turn_id=turn_id, branch_id=branch_id)
            self.assertEqual(self.unchanged(session, protocol), before)
            self.assertNotIn("stop", session._journal.records)
            self.assertFalse(protocol.cancelled)
            self.assertEqual(session._journal.records[
                "turn:" + turn_id]["status"], "running")
            request_id = "R" * 128
            replacement = await asyncio.wait_for(
                session.interrupt_and_send(
                    request_id=request_id, content="replacement",
                    turn_id=turn_id, branch_id=branch_id), 2)
            stop_rows = [row for row in self.rows(session) if any(
                change["id"] == "stop" for change in row["changes"])]
            self.assertEqual(len(stop_rows), 1)
            combined = {change["id"]: change["value"]
                        for change in stop_rows[0]["changes"]}
            self.assertEqual(combined["input:" + request_id]["requestId"],
                             request_id)
            self.assertEqual(combined["input:" + request_id]["branchId"],
                             branch_id)
            self.assertEqual(combined["turn:" + turn_id]["status"], "cancelled")
            self.assertEqual(await original.wait(), {"status": "cancelled"})
            protocol.release.set()
            self.assertEqual(await asyncio.wait_for(replacement.wait(), 2),
                             {"status": "completed",
                              "output": "replacement answer"})
        finally:
            protocol.release.set()

    async def test_rewind_continuation_long_id_keeps_new_investigation_scope(self):
        long_key = "k" * 64

        async def advance(state, ctx):
            if not state["saved"]:
                ctx.save("checkpoint")
            elif "continuation" not in ctx._record:
                ctx.finish("original")
            else:
                ctx.finish(await ctx.investigate(long_key, "probe", "new"))

        protocol = ScriptProtocol([
            tool_result(("end", '{"answer":"continued"}'))])
        self.create(protocol, advance=advance)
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
        await self.rejected(
            session.continue_workflow, "invalid-request-id",
            request_id="R" * 129, branch_id=branch["branchId"])
        self.assertEqual(self.unchanged(session, protocol), before)
        request_id = "R" * 128
        continued = await session.continue_workflow(
            request_id=request_id, branch_id=branch["branchId"])
        scope = session._workflow["scope"]
        admission = self.rows(session)[-1]
        self.assertIn("input:" + request_id,
                      {change["id"] for change in admission["changes"]})
        self.assertEqual(await asyncio.wait_for(continued.wait(), 2),
                         {"status": "completed",
                          "output": {"answer": "continued"}})
        investigation_key = checkpoint.investigation_key(long_key, scope)
        self.assertEqual(len(scope), 36)
        self.assertNotEqual(scope, request_id)
        self.assertIn(investigation_key, session._journal.records)
        self.assertEqual(session._journal.records["input:" + request_id][
            "continuation"], {"requestId": "original", "head": branch["head"]})
        self.assertEqual(self.parsed, ["input"])
        self.assertEqual(protocol.calls, 1)

    async def test_journal_long_keys_keep_shape_size_and_snapshot_rules(self):
        path = self.data_dir / "journal.jsonl"
        key = "namespace:" + "Part_1.2-3:" * 40 + "leaf"
        journal = Journal(path)
        try:
            journal.append([{"id": key, "value": {"revision": 1}}])
            journal.append([{"id": key, "value": {"revision": 2}},
                            {"id": "second:" + key, "value": None}])
            expected = journal.snapshot()
            self.assertEqual(journal.snapshot(until_seq=1),
                             {key: {"revision": 1}})
            before = (journal.seq, path.read_bytes(), journal.snapshot())
            invalid = [None, [], {}, {"id": key},
                       {"id": key, "value": 1}]
            batches = [None, [], [invalid[0]], [invalid[1]], [invalid[2]],
                       [invalid[3]], [invalid[4], invalid[4]]]
            batches.extend([{"id": identifier, "value": 0}]
                           for identifier in (None, [], {}, False, 7, "",
                                              ".", "..", "_start", ":start",
                                              "bad/key", "bad key", "é", "x\n"))
            for batch in batches:
                with self.subTest(batch=batch):
                    with self.assertRaises(ServiceError) as raised:
                        journal.append(batch)
                    self.assertEqual(raised.exception.code, "invalid-change")
                    self.assertEqual(
                        (journal.seq, path.read_bytes(), journal.snapshot()),
                        before)
            with self.assertRaises(ServiceError) as raised:
                journal.append([{"id": key + "x" * MAX_RECORD_BYTES,
                                 "value": 0}])
            self.assertEqual((raised.exception.code, raised.exception.status),
                             ("record-too-large", 413))
            self.assertEqual(
                (journal.seq, path.read_bytes(), journal.snapshot()), before)
        finally:
            journal.close()
        cold = Journal(path)
        try:
            self.assertEqual(cold.seq, 2)
            self.assertEqual(cold.records, expected)
            self.assertEqual(cold.snapshot(), expected)
            self.assertEqual(cold.snapshot(seqs={1}),
                             {key: {"revision": 1}})
        finally:
            cold.close()
