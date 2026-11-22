"""Idle manual compaction: admission, adoption, cancel, and recovery."""

import asyncio
import inspect
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ModelError, ServiceError, create_agent_server,
                           define_interactive_channel, define_tool)
from solaris_agent.core.context.compaction import HEADINGS
from solaris_agent.core.execution.tree_quota import (
    logical_model_calls, remaining_shared_model_calls)
from solaris_agent.session import history
from solaris_agent.session.recall import execute_recall

from .fakes import PRINCIPAL, PROVIDER, make_interactive_server, make_server
from .test_compaction_trigger import ScriptedProtocol
from .test_session_configuration import _rich_provider


def _surface(*models) -> dict:
    """A main-conversation model choice. No delegation or skill directory."""
    return {"conversations": {"main": {
        "model": list(models),
        "maxOutputTokens": {"min": 1, "max": 512},
    }}}


def _summary() -> str:
    return "\n\n".join(f"{heading}\nkept" for heading in HEADINGS)


class Script:
    """Answers are long enough to compact; a summary is detected by its header."""

    def __init__(self):
        self.requests = []
        self.hold = False
        self.hold_answer = False
        self.summary_errors = 0
        self.summary_tools = False
        self.answer = "original" * 1000
        self.summary = _summary()
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    def stream(self, request):
        self.requests.append(request)
        return self._stream(request)

    async def _stream(self, request):
        content = request["payload"]["messages"][-1]["content"]
        if content.startswith("Historical source only;"):
            self.started.set()
            if self.hold:
                await self.release.wait()
            if self.summary_errors:
                self.summary_errors -= 1
                raise ModelError("transport", True)
            text = self.summary
        else:
            if self.hold_answer:
                self.started.set()
                await self.release.wait()
            text = self.answer
        yield {"type": "usage", "usage": {"input": 31, "output": 7},
               "finalFields": ["input", "output"]}
        result = {"type": "result", "text": text, "stop": "stop"}
        if self.summary_tools and content.startswith("Historical source only;"):
            result["stop"] = "tools"
            result["toolCalls"] = [{"id": "bad", "name": "lookup",
                                    "arguments": "{}"}]
        yield result


class ManualIdleCompactionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-manual-")
        self.servers = []
        self.copies = []
        self.protocols = []

    async def asyncTearDown(self):
        for protocol in self.protocols:
            protocol.release.set()
        for server in reversed(self.servers):
            await server.close()
        for path in self.copies:
            shutil.rmtree(path, ignore_errors=True)
        self.temp.cleanup()

    def server(self, protocol, authorize=None, *, providers=None, configuration=None):
        self.protocols.append(protocol)
        if providers is None and configuration is None:
            server = make_interactive_server(
                Path(self.temp.name) / str(uuid4()), protocol, authorize=authorize)
        else:
            channel = define_interactive_channel(
                name="chat", version="1", model="prov/text",
                instructions="Chat briefly.",
                sampling={"maxOutputTokens": 512},
                configuration=configuration)
            server = create_agent_server(
                data_dir=Path(self.temp.name) / str(uuid4()), channels=[channel],
                providers=providers or [_rich_provider()], protocol=protocol,
                authorize=authorize if authorize is not None else (lambda _access: True),
                resolve_credential=lambda _principal, _ref: "secret")
        self.servers.append(server)
        return server

    def session(self, protocol=None, authorize=None, **kwargs):
        protocol = protocol if protocol is not None else Script()
        server = self.server(protocol, authorize, **kwargs)
        return server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)

    def reopen(self, session, protocol, authorize=None):
        self.protocols.append(protocol)
        directory = Path(tempfile.mkdtemp(prefix="solaris-manual-cold-"))
        self.copies.append(directory)
        source = (Path(self.temp.name).rglob(session.session_id + ".jsonl")
                  if False else self._journal(session))
        target = directory / session.channel.name / source.name
        target.parent.mkdir(parents=True)
        target.write_bytes(source.read_bytes())
        artifacts = source.with_name(source.stem + ".artifacts")
        if artifacts.is_dir():
            shutil.copytree(artifacts, target.with_name(target.stem + ".artifacts"))
        server = make_interactive_server(directory, protocol, authorize=authorize)
        self.servers.append(server)
        return server.create_session(
            channel="chat", session_id=session.session_id, principal=PRINCIPAL)

    def _journal(self, session) -> Path:
        for server in self.servers:
            path = Path(server._data_dir) / session.channel.name / (
                session.session_id + ".jsonl")
            if path.is_file():
                return path
        raise AssertionError("journal not found")

    def start(self, coro):
        """Run the synchronous prefix, then finish the coroutine as a task."""
        loop = asyncio.get_running_loop()
        try:
            yielded = coro.send(None)
        except StopIteration as done:
            future = loop.create_future()
            future.set_result(done.value)
            return future

        async def finish(pending):
            try:
                value = pending
                while True:
                    if inspect.isawaitable(value):
                        value = await value
                    value = coro.send(value)
            except StopIteration as done:
                return done.value

        return loop.create_task(finish(yielded))

    async def turn(self, session, request_id, content="question"):
        submission = await session.submit(request_id=request_id, content=content)
        self.assertEqual((await submission.wait())["status"], "completed")
        return submission

    def head(self, session):
        return dict(session.safe_points()["branch"])

    async def assert_code(self, code, status, call, *args, **kwargs):
        with self.assertRaises(ServiceError) as raised:
            result = call(*args, **kwargs)
            if inspect.isawaitable(result):
                await result
        self.assertEqual(raised.exception.code, code)
        self.assertEqual(raised.exception.status, status)

    async def test_noop_and_rejected_shapes_write_nothing_new(self):
        protocol = Script()
        session = self.session(protocol)
        self.assertTrue(session.view()["capabilities"]["manualCompact"])
        generation = make_server(Path(self.temp.name) / str(uuid4()), protocol)
        self.servers.append(generation)
        generated = generation.create_session(
            channel="gen", session_id=str(uuid4()), principal=PRINCIPAL)
        before = generated._journal.seq
        await self.assert_code(
            "unsupported-capability", 400, generated.compact, {"extra": True})
        self.assertEqual(generated._journal.seq, before)
        self.assertFalse(generated.view()["capabilities"]["manualCompact"])
        seq = session._journal.seq
        await self.assert_code(
            "invalid-input", 400, session.compact, {"operationId": "op", "extra": 1})
        await self.assert_code(
            "invalid-request-id", 400, session.compact,
            {"operationId": "bad/id", "expectedHead": self.head(session)})
        await self.assert_code(
            "invalid-head", 400, session.compact,
            {"operationId": "op", "expectedHead": {"branchId": "b", "head": ""}})
        stale = self.head(session)
        stale["head"] = "stale"
        await self.assert_code("stale-branch", 409, session.compact, {
            "operationId": "op", "expectedHead": stale})
        self.assertEqual(session._journal.seq, seq)
        short = Script()
        short.answer = "tiny"
        quiet = self.session(short)
        await self.turn(quiet, "one")
        receipt = await quiet.compact({
            "operationId": "empty", "expectedHead": self.head(quiet)})
        self.assertEqual(receipt["status"], "noop")
        self.assertTrue(receipt["created"])
        self.assertEqual(receipt["reason"], "nothing-to-compact")
        self.assertEqual(len(short.requests), 1)
        again = await quiet.compact({
            "operationId": "empty", "expectedHead": self.head(quiet)})
        self.assertFalse(again["created"])
        self.assertEqual(again["status"], "noop")

    async def test_adoption_counts_the_operation_not_the_input(self):
        protocol = Script()
        session = self.session(protocol)
        await self.turn(session, "same", "question")
        await self.turn(session, "second", "question")
        before = session.messages()["messages"]
        receipt = await session.compact({
            "operationId": "same", "expectedHead": self.head(session)})
        self.assertEqual(receipt["status"], "adopted", receipt)
        self.assertTrue(receipt["created"])
        self.assertEqual(session.safe_points()["branch"], receipt["branch"])
        self.assertEqual(session.messages()["messages"], before)
        fact = session._journal.records["compaction:manual:same"]
        self.assertNotIn("replacement", fact)
        self.assertEqual(fact["adoptedOp"], "same")
        usage = session.usage()
        self.assertEqual(usage["totals"]["attempts"], 3)
        origin = next(row for row in usage["byOrigin"]
                      if row["origin"] == "manual-compaction")
        self.assertEqual(origin["usage"]["attempts"], 1)
        purpose = next(row for row in usage["byPurpose"] if row["purpose"] == "summary")
        self.assertEqual(purpose["usage"]["tokens"]["input"]["observed"], 31)
        own = session.usage(request_id="same")
        self.assertEqual(own["totals"]["attempts"], 1)
        self.assertEqual(logical_model_calls(session._journal.records, "same"), 1)
        self.assertEqual(remaining_shared_model_calls(
            session._journal.records,
            {"selection": {"limits": {"maxModelCalls": 2}}}, "same"), 1)
        activity = session.activity()["requests"]
        summary = next(row for row in activity if row["origin"] == "manual-compaction")
        conversation = session._journal.records["conversation:main"]["conversationId"]
        self.assertEqual(summary["conversationId"], conversation)
        self.assertEqual(summary["purpose"], "summary")
        session.response(summary["requestRef"])
        session.context(summary["requestRef"])
        await self.turn(session, "after", "next")
        answer = protocol.requests[-1]["payload"]
        self.assertIn("此摘要仅描述被替换历史", answer["messages"][1]["content"])
        self.assertIn("kept", answer["messages"][1]["content"])
        names = [tool["name"] for tool in answer["tools"]]
        self.assertIn("recall", names)
        self.assertIn("read_artifact", names)
        ref, request = self._answer(session)
        recalled = json.loads(execute_recall(
            session, {"query": "original"}, ref, request))
        self.assertTrue(recalled["evidence"])
        old = recalled["evidence"][0]["ref"]
        self.assertIn("original", recalled["evidence"][0]["text"])
        rolled = await session.compact({
            "operationId": "roll", "expectedHead": self.head(session)})
        self.assertEqual(rolled["status"], "adopted")
        self.assertEqual(rolled["coveredRange"]["from"], receipt["coveredRange"]["from"])
        self.assertGreater(rolled["coveredRange"]["to"], receipt["coveredRange"]["to"])
        self.assertEqual(
            session._journal.records["compaction:manual:roll"]["previous"],
            "manual:same")
        await self.turn(session, "fifth", "later")
        ref, request = self._answer(session)
        with self.assertRaises(ServiceError) as raised:
            execute_recall(session, {"ref": old}, ref, request)
        self.assertEqual(raised.exception.code, "recall-not-found")
        self.assertEqual(raised.exception.status, 404)
        inherited = self._rewind(session, after=receipt["commitSeq"])
        self.assertIsNotNone(history.context(inherited).compaction)
        fresh = self._rewind(session, before=receipt["commitSeq"])
        self.assertIsNone(history.context(fresh).compaction)

    async def test_material_read_at_dispatch_and_adoption(self):
        protocol = ScriptedProtocol([
            {"type": "result", "text": "", "stop": "tools", "toolCalls": [
                {"id": "one", "name": "lookup", "arguments": '{"resource":" private "}'}]},
            "a" * 7000, "b" * 7000, _summary(),
        ])
        tool = define_tool(name="lookup", description="Read", sources=["records"],
                           parameters={"type": "object"}, execute=lambda _ctx: "material",
                           parse=lambda arg: {"resource": arg["resource"].strip()})
        gate = "open"
        decisions = []

        def authorize(access):
            if access["action"] == "read" and "records" in access.get("sources", []):
                prepared = (access.get("tool") or {}).get("arguments")
                if gate == "source" or (gate == "resource" and prepared == {"resource": "private"}):
                    decisions.append((gate, prepared))
                    return False
                if gate == "adoption" and len(protocol.requests) == 4 and prepared == {"resource": "private"}:
                    decisions.append((gate, prepared))
                    return None
            return True

        server = make_interactive_server(self.temp.name, protocol, tools=["lookup"],
                                         registered=[tool], authorize=authorize)
        self.servers.append(server)
        session = server.create_session(channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        for turn_id in ("first", "second"):
            await self.turn(session, turn_id)
        head = self.head(session)
        for gate in ("source", "resource"):
            receipt = await session.compact({"operationId": gate, "expectedHead": head})
            self.assertEqual((receipt["status"], receipt["reason"]), ("failed", "forbidden"))
            self.assertEqual(len(protocol.requests), 3)
            self.assertEqual(decisions[-1][0], gate)
        gate = "adoption"
        op = {"operationId": "after-dispatch", "expectedHead": head}
        blocked = await session.compact(op)
        self.assertEqual((blocked["status"], blocked["reason"]), ("blocked", "authorization-unavailable"))
        self.assertEqual(decisions[-1], (gate, {"resource": "private"}))
        self.assertEqual(await session.compact(op), {**blocked, "created": False})
        gate = "resource"
        self.assertTrue(session.recover())
        await session.when_idle()
        terminal = await session.compact(op)
        self.assertEqual((terminal["status"], terminal["reason"]), ("failed", "forbidden"))
        self.assertEqual(len(protocol.requests), 4)
        self.assertEqual(self.head(session), head)
        self.assertNotIn("compactionRef", terminal)

    async def test_inflight_configure_does_not_change_the_frozen_model(self):
        protocol = Script()
        protocol.hold = True
        session = self.session(
            protocol, providers=[_rich_provider()],
            configuration=_surface("prov/text", "prov/other"))
        await self.turn(session, "one")
        await self.turn(session, "two")
        running = asyncio.create_task(session.compact({
            "operationId": "held", "expectedHead": self.head(session)}))
        await protocol.started.wait()
        frozen = next(record for record in session._journal.records.values()
                      if isinstance(record, dict)
                      and record.get("origin") == "manual-compaction")
        self.assertEqual(frozen["model"], "prov/text")
        session.configure(
            {"conversations": {"main": {"model": "prov/other",
                                        "maxOutputTokens": 32}}},
            branch_id=session.configuration()["branchId"])
        protocol.release.set()
        receipt = await running
        self.assertEqual(receipt["status"], "adopted")
        self.assertEqual(frozen["model"], "prov/text")
        protocol.hold = False
        await self.turn(session, "three")
        await self.turn(session, "four")
        await session.compact({
            "operationId": "next", "expectedHead": self.head(session)})
        later = session._journal.records["compaction-op:next"]
        self.assertEqual(later["model"], "prov/other")

    async def test_oversize_source_fails_without_a_send(self):
        protocol = Script()
        provider = {**PROVIDER, "models": [
            *PROVIDER["models"],
            {"id": "small", "contextTokens": 1800, "maxOutputTokens": 512}]}
        session = self.session(
            protocol, providers=[provider],
            configuration=_surface("prov/text", "prov/small"))
        await self.turn(session, "one")
        await self.turn(session, "two")
        sent = len(protocol.requests)
        session.configure(
            {"conversations": {"main": {"model": "prov/small"}}},
            branch_id=session.configuration()["branchId"])
        failed = await session.compact({
            "operationId": "wide", "expectedHead": self.head(session)})
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed["reason"], "context-budget")
        self.assertEqual(len(protocol.requests), sent)
        session.configure({}, branch_id=session.configuration()["branchId"])
        for text in ("not a summary", "x" * 20000, _summary()):
            protocol.summary = text if text != _summary() else "not-five"
            if text == "x" * 20000:
                protocol.summary = "\n\n".join(
                    f"{heading}\n" + ("x" * 4000) for heading in HEADINGS)
            elif text == "not a summary":
                protocol.summary = "not a summary"
            else:
                protocol.summary = _summary() + "\n[ref:missing]"
            before = len(protocol.requests)
            rejected = await session.compact({
                "operationId": "bad-" + str(before),
                "expectedHead": self.head(session)})
            self.assertEqual(rejected["status"], "failed")
            self.assertEqual(rejected["reason"], "compaction-rejected")
            self.assertEqual(len(protocol.requests), before + 1)
        self.assertIsNone(history.context(session).compaction)

    async def test_pending_operation_blocks_other_work_until_cancel(self):
        protocol = Script()
        protocol.hold = True
        session = self.session(protocol)
        await self.turn(session, "one")
        await self.turn(session, "two")
        running = asyncio.create_task(session.compact({
            "operationId": "held", "expectedHead": self.head(session)}))
        await protocol.started.wait()
        seq = session._journal.seq
        replay = await session.compact({
            "operationId": "held", "expectedHead": self.head(session)})
        self.assertFalse(replay["created"])
        self.assertEqual(replay["status"], "pending")
        other = self.head(session)
        other["head"] = "elsewhere"
        await self.assert_code("compaction-id-conflict", 409, session.compact, {
            "operationId": "held", "expectedHead": other})
        await self.assert_code("compaction-busy", 409, session.compact, {
            "operationId": "other", "expectedHead": self.head(session)})
        await self.assert_code(
            "compaction-busy", 409, session.submit, request_id="follow", content="x")
        await self.assert_code(
            "compaction-busy", 409, session.submit,
            request_id="steer", content="x", mode="steer")
        await self.assert_code("invalid-input", 400, session.submit,
                               request_id="bare", content="x", mode="interrupt")
        for decision, code, status in [(False, "forbidden", 403), (None, "authorization-unavailable", 503)]:
            authorize = session.authorize
            try:
                session.authorize = lambda access: decision if access["action"] == "submit" else authorize(access)
                await self.assert_code(code, status, session.submit, request_id="denied", content="x",
                                       mode="interrupt", turn_id="unknown")
            finally:
                session.authorize = authorize
        await self.assert_code("compaction-busy", 409, session.submit, request_id="fix", content="x",
                               mode="interrupt", turn_id="unknown", branch_id="stale")
        await self.assert_code(
            "compaction-busy", 409, session.interrupt_and_send,
            request_id="break", content="x")
        point = session.safe_points()["items"][-1]
        await self.assert_code(
            "rewind-busy", 409, session.rewind, operation_id="rw",
            point_id=point["pointId"], expected_head=self.head(session))
        await self.assert_code(
            "session-busy", 409, session.rebind, expected_head=self.head(session),
            implementation_hash=session.available_hash)
        await self.assert_code(
            "nothing-to-cancel", 409, session.cancel, turn_id="unknown-turn")
        self.assertEqual(session._journal.seq, seq)
        idle = asyncio.create_task(session.when_idle())
        await asyncio.sleep(0)
        self.assertFalse(idle.done())
        stopped = await session.cancel()
        self.assertEqual(stopped["status"], "stopped")
        protocol.release.set()
        self.assertEqual((await running)["status"], "cancelled")
        await idle
        self.assertIsNone(history.context(session).compaction)
        protocol.hold = False
        protocol.answer = "after"
        await self.turn(session, "later")

    async def test_active_or_queued_input_refuses_before_append(self):
        protocol = Script()
        protocol.hold_answer = True
        session = self.session(protocol)
        first = asyncio.create_task(self.turn(session, "running"))
        await protocol.started.wait()
        queued = asyncio.create_task(self.turn(session, "queued"))
        await asyncio.sleep(0)
        seq = session._journal.seq
        await self.assert_code("compaction-busy", 409, session.compact, {
            "operationId": "busy", "expectedHead": self.head(session)})
        self.assertEqual(session._journal.seq, seq)
        self.assertNotIn("compaction-op:busy", session._journal.records)
        protocol.hold_answer = False
        protocol.release.set()
        await first
        await queued

    async def test_authorization_reentry_stays_serialized(self):
        holder = {}

        def allow(_access):
            return True

        state = {"decide": allow}
        session = self.session(authorize=lambda access: state["decide"](access))
        op = {"operationId": "winner", "expectedHead": self.head(session)}

        def during_configure(access):
            if access["action"] == "configure":
                state["decide"] = allow
                holder["entered"] = self.start(session.compact(op))
            return True

        state["decide"] = during_configure
        replay = await session.compact(op)
        await holder["entered"]
        self.assertFalse(replay["created"])
        self.assertEqual(
            len(session._journal.versions("compaction-op:winner")), 1)

        def during_execute(access):
            if access["action"] == "execute":
                state["decide"] = allow
                holder["entered"] = self.start(session.submit(
                    request_id="input", content="q"))
            return True

        state["decide"] = during_execute
        await self.assert_code("stale-branch", 409, session.compact, {
            "operationId": "loser", "expectedHead": self.head(session)})
        await holder["entered"]
        self.assertNotIn("compaction-op:loser", session._journal.records)
        await session.when_idle()
        await self.turn(session, "two")

        def during_submit(access):
            if access["action"] == "submit":
                state["decide"] = allow
                holder["entered"] = self.start(session.compact({
                    "operationId": "inner", "expectedHead": self.head(session)}))
            return True

        state["decide"] = during_submit
        await self.assert_code(
            "compaction-busy", 409, session.submit, request_id="outer", content="q")
        await holder["entered"]
        self.assertNotIn("input:outer", session._journal.records)

    async def test_recovery_breakpoints_do_not_resample(self):
        protocol = Script()
        gate = {"block": False}

        def authorize(access):
            if gate["block"] and access["action"] in ("read", "execute"):
                return None
            return True

        session = self.session(protocol, authorize=authorize)
        await self.turn(session, "one")
        await self.turn(session, "two")
        protocol.hold = True
        running = asyncio.create_task(session.compact({
            "operationId": "cut", "expectedHead": self.head(session)}))
        await protocol.started.wait()
        pending = self.reopen(session, Script())
        self.assertEqual(
            pending._journal.records["compaction-op:cut"]["status"], "pending")
        self.assertTrue(any(
            key.startswith("attempt:") and value.get("status") == "pending"
            for key, value in pending._journal.records.items()
            if isinstance(value, dict)))
        protocol.release.set()
        await running
        adopted = self.reopen(session, Script())
        self.assertFalse(adopted.recover())
        self.assertEqual(len(adopted.protocol.requests), 0)
        replay = await adopted.compact({
            "operationId": "cut", "expectedHead": self.head(adopted)})
        self.assertFalse(replay["created"])
        self.assertEqual(replay["status"], "adopted")
        self.assertEqual(len(adopted.protocol.requests), 0)

        protocol = Script()
        gate = {"block": False}
        session = self.session(protocol, authorize=lambda access: (
            None if gate["block"] and access["action"] == "execute" else True))
        await self.turn(session, "one")
        await self.turn(session, "two")
        seen = {"execute": 0}

        def count(access):
            if access["action"] == "execute":
                seen["execute"] += 1
                if seen["execute"] > 1:
                    return None
            return True

        session.authorize = count
        blocked = await session.compact({
            "operationId": "frozen", "expectedHead": self.head(session)})
        self.assertEqual(blocked["status"], "blocked")
        self.assertEqual(blocked["reason"], "authorization-unavailable")
        self.assertFalse(any(
            isinstance(value, dict) and value.get("origin") == "manual-compaction"
            for value in session._journal.records.values()))
        resumed = self.reopen(session, Script())
        self.assertTrue(resumed.recover())
        await resumed.when_idle()
        self.assertEqual(resumed._journal.records["compaction-op:frozen"]["status"],
                         "adopted")
        self.assertEqual(len(resumed.protocol.requests), 1)

        journal = self._journal(adopted)
        original = journal.read_bytes()
        journal.write_bytes(original + b'{"id":')
        truncated = self.reopen(adopted, Script())
        self.assertEqual(
            truncated._journal.records["compaction-op:cut"]["status"], "adopted")

    def open_through(self, session, protocol, through, authorize=None):
        """Cold session whose journal stops at one committed seq."""
        self.protocols.append(protocol)
        directory = Path(tempfile.mkdtemp(prefix="solaris-manual-cut-"))
        self.copies.append(directory)
        source = self._journal(session)
        target = directory / session.channel.name / source.name
        target.parent.mkdir(parents=True)
        kept = []
        for line in source.read_bytes().splitlines(keepends=True):
            if not line.strip():
                continue
            if json.loads(line)["seq"] <= through:
                kept.append(line if line.endswith(b"\n") else line + b"\n")
        target.write_bytes(b"".join(kept))
        artifacts = source.with_name(source.stem + ".artifacts")
        if artifacts.is_dir():
            shutil.copytree(artifacts, target.with_name(target.stem + ".artifacts"))
        server = make_interactive_server(directory, protocol, authorize=authorize)
        self.servers.append(server)
        return server.create_session(
            channel="chat", session_id=session.session_id, principal=PRINCIPAL)

    async def test_recovery_matrix_keeps_one_attempt_family(self):
        protocol = Script()
        session = self.session(protocol)
        await self.turn(session, "old")
        await self.turn(session, "recent")
        idle = session._journal.seq
        op = {"operationId": "maintenance", "expectedHead": self.head(session)}
        adopted = await session.compact(op)
        self.assertEqual(adopted["status"], "adopted")
        span = session._journal.records["compaction:manual:maintenance"]
        summary = span["summary"]
        admission = session._journal.versions("compaction-op:maintenance")[0][0]
        frozen = session._journal.versions("request:" + summary)[0][0]
        saved = session._journal.versions("request:" + summary)[-1][0]
        pending = session._journal.versions(f"attempt:{summary}:1")[0][0]
        receipt = session._journal.versions("compaction-op:maintenance")[-1][0]
        cuts = (
            ("op", admission, 1, 1),
            ("frozen", frozen, 1, 1),
            ("attempt", pending, 1, 2),
            ("candidate", saved, 0, 1),
            ("receipt", receipt, 0, 1),
        )
        for name, cut, sends, expected in cuts:
            cold_protocol = Script()
            cold = self.open_through(session, cold_protocol, cut)
            self.assertEqual(cold._journal.seq, cut, name)
            replay = await cold.compact(op)
            self.assertFalse(replay["created"], name)
            self.assertEqual(replay["status"],
                             "adopted" if name == "receipt" else "pending", name)
            other = dict(op["expectedHead"])
            other["head"] = "other"
            await self.assert_code(
                "compaction-id-conflict", 409, cold.compact,
                {"operationId": "maintenance", "expectedHead": other})
            self.assertEqual(len(cold_protocol.requests), 0, name)
            self.assertEqual(cold._journal.seq, cut, name)
            if name != "receipt":
                self.assertTrue(cold.recover(), name)
                self.assertFalse(cold.recover(), name)
                await cold.when_idle()
            self.assertEqual((await cold.compact(op))["status"], "adopted", name)
            self.assertEqual(len(cold_protocol.requests), sends, name)
            actual = cold._journal.records["compaction:manual:maintenance"]["summary"]
            if name != "op":
                self.assertEqual(actual, summary, name)
            attempts = [cold._journal.records.get(f"attempt:{actual}:{number}")
                        for number in (1, 2, 3)]
            self.assertEqual(attempts[0]["status"],
                             "failed" if name == "attempt" else "succeeded", name)
            if name == "attempt":
                self.assertEqual(attempts[0]["error"], {"code": "stop-unknown"})
            self.assertEqual(attempts[1] is not None, expected == 2, name)
            self.assertIsNone(attempts[2], name)

        for stage, cut in (("frozen", frozen), ("candidate", saved)):
            decision = {"allow": False}

            def authorize(access, decision=decision):
                if access["action"] == "execute" and not decision["allow"]:
                    return None
                return True

            cold_protocol = Script()
            cold = self.open_through(session, cold_protocol, cut, authorize=authorize)
            for _retry in range(2):
                self.assertTrue(cold.recover(), stage)
                await cold.when_idle()
                seq = cold._journal.seq
                blocked = await cold.compact(op)
                self.assertEqual(blocked["status"], "blocked", stage)
                self.assertEqual(len(cold_protocol.requests), 0, stage)
                self.assertEqual(cold._journal.seq, seq, stage)
            decision["allow"] = True
            self.assertTrue(cold.recover(), stage)
            await cold.when_idle()
            self.assertEqual((await cold.compact(op))["status"], "adopted", stage)
            self.assertEqual(len(cold_protocol.requests), 0 if stage == "candidate" else 1)
            present = [number for number in (1, 2, 3)
                       if f"attempt:{summary}:{number}" in cold._journal.records]
            self.assertEqual(present, [1], stage)

        denied = self.open_through(
            session, Script(), frozen,
            authorize=lambda access: access["action"] != "execute")
        self.assertTrue(denied.recover())
        await denied.when_idle()
        self.assertEqual((await denied.compact(op))["reason"], "forbidden")
        self.assertFalse(any(key.startswith("attempt:" + summary)
                             for key in denied._journal.records))

    async def test_saved_tool_call_and_second_attempt_do_not_send_again(self):
        protocol = Script()
        protocol.summary_tools = True
        session = self.session(protocol)
        await self.turn(session, "old")
        await self.turn(session, "recent")
        op = {"operationId": "invalid-candidate", "expectedHead": self.head(session)}
        live = await session.compact(op)
        self.assertEqual(live["reason"], "compaction-rejected")
        summary = session._journal.records["compaction:manual:invalid-candidate"]["summary"]
        saved = session._journal.versions("request:" + summary)[-1][0]
        cold = self.open_through(session, Script(), saved)
        self.assertTrue(cold.recover())
        await cold.when_idle()
        replay = await cold.compact(op)
        self.assertEqual(replay["status"], "failed")
        self.assertEqual(replay["reason"], "compaction-rejected")
        self.assertEqual(len(cold.protocol.requests), 0)
        self.assertNotIn(f"attempt:{summary}:2", cold._journal.records)

        protocol = Script()
        protocol.summary_errors = 1
        session = self.session(protocol)
        await self.turn(session, "old")
        await self.turn(session, "recent")
        before = session._journal.seq
        op = {"operationId": "retry", "expectedHead": self.head(session)}
        self.assertEqual((await session.compact(op))["status"], "adopted")
        summary = session._journal.records["compaction:manual:retry"]["summary"]
        pending = session._journal.versions(f"attempt:{summary}:2")[0][0]
        idle = self.open_through(session, Script(), before)
        self.assertNotIn("compaction-op:retry", idle._journal.records)
        await idle.when_idle()
        self.assertEqual(len(idle.protocol.requests), 0)
        spent = self.open_through(session, Script(), pending)
        self.assertTrue(spent.recover())
        await spent.when_idle()
        failed = await spent.compact(op)
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed["reason"], "compaction-rejected")
        self.assertEqual(spent._journal.records[f"attempt:{summary}:2"]["error"],
                         {"code": "stop-unknown"})
        self.assertNotIn(f"attempt:{summary}:3", spent._journal.records)
        self.assertEqual(len(spent.protocol.requests), 0)

    def _answer(self, session):
        found = None
        for key, value in session._journal.records.items():
            if (key.startswith("request:") and isinstance(value, dict)
                    and value.get("purpose") == "answer"
                    and value.get("origin") == "interactive-turn"):
                found = key[len("request:"):], value
        return found

    def _rewind(self, session, *, before=None, after=None):
        items = session.safe_points()["items"]
        if after is not None:
            point = next(item for item in items if item["commitSeq"] > after)
        else:
            point = next(item for item in reversed(items)
                         if item["commitSeq"] < before)
        server = self.servers[-1]
        forked = server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        # Rewind the original session; the new head is what the assertion reads.
        session.rewind(operation_id="rw-" + point["pointId"], point_id=point["pointId"],
                       expected_head=self.head(session))
        return session
