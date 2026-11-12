"""Conversation requests retain the History snapshot they actually consumed."""

import asyncio
import copy
import json
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ModelError, create_agent_server,
                           define_generation_channel,
                           define_interactive_channel, define_loop_channel,
                           define_tool, define_workflow_channel)
from solaris_agent.core.context.compaction import source_messages
from solaris_agent.core.execution import round as model_round
from solaris_agent.llm import estimate_input_tokens
from solaris_agent.session import history
from solaris_agent.storage.journal import MAX_RECORD_BYTES

from . import test_compaction_trigger as compact
from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, message_call,
                              observe_child)
from .test_parallel_investigations import inline
from .test_workflow import END_SCHEMA, ScriptProtocol, text_result, tool_result


class RequestMaterialSnapshotTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-request-material-")
        self.servers = []
        self.credentials = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await server.close()
        self.temp.cleanup()

    def create(self, channel, protocol, *, tools=(), authorize=None,
               provider=None, directory=None, session_id=None):
        def credential(*args):
            self.credentials.append(args)
            return "secret"

        server = create_agent_server(
            data_dir=directory or Path(self.temp.name) / str(uuid4()),
            channels=[channel], providers=[copy.deepcopy(provider or PROVIDER)],
            registered_tools=list(tools), protocol=protocol,
            authorize=authorize or (lambda _: True),
            resolve_credential=credential)
        self.servers.append(server)
        return server.create_session(channel=channel.name,
                                     session_id=session_id or str(uuid4()),
                                     principal=PRINCIPAL)

    def channel(self, kind, *, advance=None, **options):
        if kind == "generation":
            return define_generation_channel(name="flow", version="1",
                                             model="prov/text",
                                             instructions="Host materials.")
        if kind == "interactive":
            return define_interactive_channel(name="flow", version="1",
                                              model="prov/text",
                                              instructions="Main.", **options)

        async def investigate(_checkpoint, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "original material"))

        define = (define_loop_channel if kind == "loop"
                  else define_workflow_channel)
        if kind == "loop":
            options["interval_ms"] = 3600000
        return define(name="flow", version="1", initial=lambda _: {},
                      advance=advance or investigate,
                      execute={"configurations": {"probe": {
                          "model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA}}}, **options)

    @contextmanager
    def captured(self):
        """Observe the real provider's capture, before it calls authorize."""
        views = []
        capture = history.snapshot

        def snapshot(*args, **kwargs):
            view = capture(*args, **kwargs)
            views.append(view)
            return view

        with mock.patch.object(history, "snapshot", side_effect=snapshot):
            yield views

    def rows(self, session):
        return [json.loads(line) for line in
                session._journal.path.read_text(encoding="utf-8").splitlines()]

    def requests(self, session):
        return {key: value for key, value in session._journal.records.items()
                if key.startswith("request:")}

    def matching_view(self, views, until_commit, *keys):
        """The views captured at one upper bound, which must agree.

        One bound can be captured more than once: an internal send freezes
        its own material snapshot. Every capture must describe the same
        branch, head and records, so the first one stands for all of them.
        """
        matching = [view for view in views
                    if view.until_commit == until_commit
                    and all(key in view.records for key in keys)]
        self.assertTrue(matching)
        view = matching[0]
        for other in matching:
            differing = sorted(key for key in view.records.keys() | other.records.keys()
                               if view.records.get(key) != other.records.get(key))
            self.assertEqual(
                (other.branch_id, other.head, other.until_commit, differing),
                (view.branch_id, view.head, view.until_commit, []),
                "one upper bound must be the same facts")
        return view

    def assert_answer(self, session, key, views):
        request = session._journal.records[key]
        source = request["historySource"]
        self.assertEqual(set(source), {"branchId", "head", "untilCommit",
                                      "conversationKey", "conversationId"})
        conversation_key = request["owner"]["conversationKey"]
        view = self.matching_view(views, source["untilCommit"], conversation_key)
        self.assertEqual(source, {
            "branchId": view.branch_id, "head": view.head,
            "untilCommit": view.until_commit,
            "conversationKey": conversation_key,
            "conversationId": view.records[conversation_key]["conversationId"]})
        seq, original = session._journal.versions(key)[0]
        self.assertEqual(original["historySource"], source)
        self.assertLess(source["untilCommit"], seq)
        row = next(row for row in self.rows(session) if row["seq"] == seq)
        physical = next(change["value"] for change in row["changes"]
                        if change["id"] == key)
        referenced = [message for message in original["messages"]
                      if "responseRef" in message]
        if not referenced:
            self.assertEqual(physical, original)
        else:
            self.assertEqual({name: value for name, value in physical.items()
                              if name != "messages"},
                             {name: value for name, value in original.items()
                              if name != "messages"})
            self.assertEqual(len(physical["messages"]), len(original["messages"]))
            candidate = session._journal.snapshot(until_seq=seq)
            for raw_message, message in zip(physical["messages"],
                                            original["messages"]):
                if "responseRef" not in message:
                    self.assertEqual(raw_message, message)
                    continue
                self.assertEqual(message["role"], "assistant")
                self.assertNotIn("content", raw_message)
                self.assertNotIn("blocks", raw_message)
                self.assertEqual(raw_message, {
                    name: value for name, value in message.items()
                    if name not in ("content", "blocks")})
                producer = candidate["request:" + message["responseRef"]]
                result = producer["result"]
                self.assertEqual(message["content"], result["text"])
                self.assertEqual(message["blocks"], result["blocks"])
                cid = original["historySource"]["conversationId"]
                self.assertEqual(message, candidate[
                    f"message:{cid}:{message['index']}"])
        originals = history.conversation_messages(session, view, conversation_key)
        selected = source_messages(view.records, originals, request["messages"],
                                   source["conversationId"])
        self.assertEqual(selected, originals)
        self.assertEqual(request["contextBudget"]["estimatedInputTokens"],
                         estimate_input_tokens(request))
        self.assertLess(len(json.dumps(source)), 400)
        return view, original

    def assert_wire(self, protocol, requests):
        for wire in protocol.requests:
            payload = wire["payload"]
            self.assertNotIn("historySource", payload)
            self.assertNotIn("contextBudget", payload)
            matches = [request for request in requests.values()
                       if request["messages"] == payload["messages"]]
            self.assertTrue(matches)
            request = matches[-1]
            expected = {"model": request["wireModel"],
                        "messages": request["messages"],
                        "maxOutputTokens": request["maxOutputTokens"]}
            if request.get("tools") is not None:
                expected["tools"] = request["tools"]
            self.assertEqual(payload, expected)

    async def test_main_workflow_and_loop_first_batch_use_actual_snapshot(self):
        for kind in ("interactive", "workflow", "loop"):
            with self.subTest(kind=kind):
                reads = []
                protocol = ScriptProtocol([
                    text_result("done") if kind == "interactive" else
                    tool_result(("end", '{"answer":"done"}'))])
                session = self.create(
                    self.channel(kind), protocol,
                    authorize=lambda access: reads.append(copy.deepcopy(access)) or True)
                credential_count = len(self.credentials)
                # Every callback between build_request and its first append
                # would be new work caused by the metadata staging.
                build = model_round.build_request
                append = session._append
                staged = []

                def freeze(*args, **kwargs):
                    frozen = build(*args, **kwargs)
                    staged.append((len(reads), len(self.credentials), len(protocol.requests)))
                    return frozen

                def persist(batch, **kwargs):
                    for change in batch:
                        if not change["id"].startswith("request:"):
                            continue
                        previous = session._journal.records.get(change["id"])
                        if previous is None:
                            self.assertEqual((len(reads), len(self.credentials),
                                              len(protocol.requests)), staged[-1])
                        else:
                            revised = change["value"]
                            self.assertEqual(revised["historySource"], previous["historySource"])
                            self.assertEqual({key: value for key, value in revised.items()
                                              if key != "result"}, previous)
                    return append(batch, **kwargs)

                with self.captured() as views, \
                        mock.patch.object(model_round, "build_request", side_effect=freeze), \
                        mock.patch.object(session, "_append", side_effect=persist):
                    result = await (await session.submit(
                        request_id="first", content="question")).wait()
                self.assertEqual(result["status"], "completed")
                [(key, request)] = self.requests(session).items()
                self.assert_answer(session, key, views)
                self.assertEqual(len(protocol.requests), 1)
                self.assertEqual(len(self.credentials) - credential_count, 1)
                # D4 派发前窗口:轮首授权之外,派发前对同一冻结 History 再复核一次
                self.assertEqual(sum(access["action"] == "read" for access in reads), 2)
                if kind == "loop":
                    self.assertIsNone(request["historySource"]["branchId"])
                    self.assertIsNone(request["historySource"]["head"])
                self.assert_wire(protocol, self.requests(session))

    async def test_child_uses_own_snapshot_and_ask_keeps_existing_upper_bound(self):
        parent = Lane([create_call("a"), observe_child(),
                       message_call("ask", "status?"), text_result("done")])
        child = Lane([tool_result(("end", '{"answer":"found"}')),
                      text_result("child reply")])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        channel = define_interactive_channel(
            name="flow", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION)
        session = self.create(channel, protocol)
        with self.captured() as views:
            result = await (await session.submit(request_id="first", content="go")).wait()
        self.assertEqual(result["status"], "completed")
        requests = self.requests(session)
        answers = {key: request for key, request in requests.items()
                   if request["purpose"] == "answer"}
        self.assertEqual(len(answers), 5)
        child_request = next(request for request in answers.values()
                             if request["origin"] == "child-interactive")
        self.assertTrue(child_request["historySource"]["conversationKey"]
                        .startswith("conversation:child:"))
        for key in answers:
            self.assert_answer(session, key, views)
        [ask] = [request for request in requests.values() if request["purpose"] == "ask"]
        source = ask["historySource"]
        target_key = child_request["owner"]["conversationKey"]
        view = self.matching_view(views, ask["historyUntilCommit"])
        self.assertEqual(source, {
            "branchId": view.branch_id, "head": view.head,
            "untilCommit": ask["historyUntilCommit"],
            "conversationKey": target_key,
            "conversationId": view.records[target_key]["conversationId"]})
        self.assertNotEqual(target_key, ask["owner"]["conversationKey"])
        self.assertNotEqual(
            source["conversationId"],
            view.records[ask["owner"]["conversationKey"]]["conversationId"])
        self.assertIs(type(ask["historyUntilCommit"]), int)
        self.assertLessEqual(ask["historyUntilCommit"], session._journal.seq)
        self.assertEqual(ask["messages"][-1], {"role": "user", "content": "status?"})
        self.assertEqual(len(protocol.requests), 6)
        self.assertEqual(len(self.credentials), 6)
        self.assert_wire(protocol, requests)

    async def test_generation_and_direct_host_material_have_no_history_source(self):
        async def direct(_checkpoint, ctx):
            ctx.finish(await ctx.request("direct", "probe", "host text"))

        for kind in ("generation", "workflow", "loop"):
            with self.subTest(kind=kind):
                protocol = ScriptProtocol([text_result("done")])
                session = self.create(self.channel(kind, advance=direct), protocol)
                result = await (await session.submit(request_id="first", content="go")).wait()
                self.assertEqual(result["status"], "completed")
                [(key, request)] = self.requests(session).items()
                self.assertNotIn("historySource", request)
                self.assertNotIn("historySource", session._journal.versions(key)[0][1])
                self.assert_wire(protocol, self.requests(session))

    async def test_read_reentry_append_keeps_pre_callback_bound_and_record_identity(self):
        protocol = ScriptProtocol([text_result("first"), text_result("later")])
        session = self.create(self.channel("interactive"), protocol)
        key = "message:" + session.conversation["conversationId"] + ":0"
        prefix = copy.deepcopy(session._journal.records[key])
        prefix["metadata"] = {"nested": [False, {"original": "🌞"}]}
        session._append([{"id": key, "value": prefix}])
        session._apply_batch([{"id": key, "value": prefix}])
        admitted, observed = [], []

        def authorize(access):
            if access["action"] == "read" and not observed:
                observed.append(session._journal.seq)
                admitted.append(inline(session.submit(
                    request_id="later", content="later material must not slide in")))
            return True

        session.authorize = authorize
        with self.captured() as views:
            submitted = await session.submit(request_id="first", content="original")
            self.assertEqual((await submitted.wait())["status"], "completed")
            self.assertEqual((await admitted[0].wait())["status"], "completed")
        [(request_key, request)] = [(key, request) for key, request in
                                   self.requests(session).items()
                                   if request["owner"]["submissionId"] == "first"]
        view, original = self.assert_answer(session, request_key, views)
        birth = session._journal.versions(request_key)[0][0]
        self.assertGreater(birth, request["historySource"]["untilCommit"] + 1)
        self.assertEqual(request["historySource"]["untilCommit"], observed[0])
        self.assertNotIn("input:later", view.records)
        self.assertFalse(any(message.get("content") == "later material must not slide in"
                             for message in request["messages"]))
        self.assertEqual(request["messages"][0], prefix)
        self.assertIsNot(request["messages"][0], view.records[key])
        self.assertIsNot(request["messages"][0]["metadata"], view.records[key]["metadata"])
        view.records[key]["metadata"]["nested"][1]["original"] = "changed"
        self.assertEqual(session._journal.versions(request_key)[0][1], original)
        self.assertEqual(request["messages"][0]["metadata"], prefix["metadata"])

    async def test_read_callback_mirror_change_cannot_replace_snapshot_identity(self):
        protocol = ScriptProtocol([text_result("done")])
        session = self.create(self.channel("interactive"), protocol)
        original = session.conversation
        changed_id = str(uuid4())
        observed, mirrors = [], []
        append = session._append

        def authorize(access):
            if access["action"] == "read" and not observed:
                observed.append(session._journal.seq)
                mirrors.append(session.conversation)
                # Controlled callback fault injection: the carrier mirror is
                # mutable, while the provider's selected snapshot stays fixed.
                # No new lifecycle is published or accepted by this fixture.
                session.conversation = {**mirrors[0], "conversationId": changed_id}
            return True

        def persist(batch, **kwargs):
            for change in batch:
                if not change["id"].startswith("request:"):
                    continue
                request = change["value"]
                self.assertEqual(request["historySource"]["conversationId"],
                                 original["conversationId"])
                previous = session._journal.records.get(change["id"])
                if previous is None:
                    self.assertEqual(session.conversation["conversationId"], changed_id)
                    # Restore only after the original freeze; the result
                    # revision must retain that same frozen source later.
                    session.conversation = mirrors[0]
                else:
                    self.assertEqual(request["historySource"], previous["historySource"])
                    self.assertEqual({key: value for key, value in request.items()
                                      if key != "result"}, previous)
            return append(batch, **kwargs)

        session.authorize = authorize
        with self.captured() as views, \
                mock.patch.object(session, "_append", side_effect=persist):
            result = await (await session.submit(request_id="first", content="original")).wait()
        self.assertEqual(result["status"], "completed")
        [(key, request)] = self.requests(session).items()
        self.assert_answer(session, key, views)
        self.assertEqual(request["historySource"]["untilCommit"], observed[0])
        self.assertEqual(len(protocol.requests), 1)

    async def test_rewind_sibling_and_new_deployment_do_not_move_old_source(self):
        directory = Path(self.temp.name) / "cold"
        channel = self.channel("interactive")
        protocol = ScriptProtocol([text_result("A"), text_result("sibling")])
        session = self.create(channel, protocol, directory=directory)
        with self.captured() as views:
            await (await session.submit(request_id="A", content="original")).wait()
        [(key, request)] = self.requests(session).items()
        self.assert_answer(session, key, views)
        original = copy.deepcopy(request)
        start = session.safe_points()["items"][0]
        session.rewind(operation_id="fork", point_id=start["pointId"],
                       expected_head=dict(session._journal.records["current"]))
        await (await session.submit(request_id="B", content="sibling material")).wait()
        self.assertNotEqual(session._journal.records["current"]["branchId"],
                            original["historySource"]["branchId"])
        self.assertEqual(session._journal.records[key], original)
        await self.servers[-1].close()
        before = session._journal.path.read_bytes()
        replacement = define_interactive_channel(
            name="flow", version="2", model="prov/text", instructions="New deployment.")
        cold_protocol = ScriptProtocol([])
        restored = self.create(replacement, cold_protocol, directory=directory,
                               session_id=session.session_id)
        self.assertEqual(restored._journal.records[key], original)
        self.assertEqual(restored._journal.path.read_bytes(), before)
        self.assertEqual(cold_protocol.requests, [])
        versions = restored._journal.versions(key)
        self.assertEqual(len(versions), 2)
        self.assertEqual(versions[1][1], original)
        self.assertEqual({name: value for name, value in versions[1][1].items()
                          if name != "result"}, versions[0][1])

    async def test_cold_recovery_reuses_root_key_without_rewriting_original_lifecycle(self):
        class HeldProtocol:
            def __init__(self):
                self.started = asyncio.Event()
                self.requests = []

            def stream(self, request):
                self.requests.append(request)
                return self.events()

            async def events(self):
                self.started.set()
                await asyncio.Event().wait()
                yield text_result("unreachable")

        directory = Path(self.temp.name) / "recovery"
        channel = self.channel("workflow")
        protocol = HeldProtocol()
        session = self.create(channel, protocol, directory=directory)
        with self.captured() as views:
            await session.submit(request_id="first", content="original")
            await asyncio.wait_for(protocol.started.wait(), 2)
        [(key, request)] = self.requests(session).items()
        self.assert_answer(session, key, views)
        original = copy.deepcopy(request)
        root = original["historySource"]["conversationKey"]
        await self.servers[-1].close()
        cold_protocol = ScriptProtocol([tool_result(("end", '{"answer":"resumed"}'))])
        restored = self.create(channel, cold_protocol, directory=directory,
                               session_id=session.session_id)
        before = restored._journal.path.read_bytes()
        self.assertEqual(restored._journal.records[key], original)
        self.assertEqual(cold_protocol.requests, [])
        self.assertEqual(restored._journal.path.read_bytes(), before)
        with self.captured() as recovered_views:
            self.assertTrue(restored.recover())
            resumed = await restored.submit(request_id="first", content="ignored")
            self.assertEqual(await asyncio.wait_for(resumed.wait(), 2), {
                "status": "completed", "output": {"answer": "resumed"}})
        self.assertEqual(restored._journal.records[key], original)
        self.assertEqual(len(restored._journal.versions(key)), 1)
        [new_key] = [request_key for request_key in self.requests(restored)
                     if request_key != key]
        self.assert_answer(restored, new_key, recovered_views)
        new_source = restored._journal.records[new_key]["historySource"]
        self.assertEqual(new_source["conversationKey"], root)
        self.assertNotEqual(new_source["conversationId"], original["historySource"]["conversationId"])
        self.assertEqual(new_source["conversationId"], restored._journal.records[root]["conversationId"])
        # Even the public numeric metadata path keeps the old owner identity;
        # it neither consumes nor repairs the new private material source.
        old_basis = copy.deepcopy(restored._journal.records[key]["historySource"])
        restored.context(key[len("request:"):])
        self.assertEqual(restored._journal.records[key]["historySource"], old_basis)
        self.assertEqual(len(cold_protocol.requests), 1)

    async def test_cold_legacy_request_is_not_backfilled(self):
        directory = Path(self.temp.name) / "legacy"
        channel = self.channel("interactive")
        session = self.create(channel, ScriptProtocol([text_result("done")]),
                              directory=directory)
        await (await session.submit(request_id="first", content="old")).wait()
        [(key, request)] = self.requests(session).items()
        legacy = {name: value for name, value in request.items() if name != "historySource"}
        session._append([{"id": key, "value": legacy}])
        await self.servers[-1].close()
        before = session._journal.path.read_bytes()
        protocol = ScriptProtocol([])
        restored = self.create(channel, protocol, directory=directory,
                               session_id=session.session_id)
        self.assertEqual(restored._journal.records[key], legacy)
        self.assertNotIn("historySource", restored._journal.records[key])
        self.assertEqual(restored._journal.path.read_bytes(), before)
        self.assertEqual(protocol.requests, [])

    async def test_real_oversized_request_batch_is_atomic_and_same_ref_small_retry_works(self):
        tool = define_tool(name="large", description="large schema",
                           parameters={"type": "object", "description": "x" * MAX_RECORD_BYTES},
                           execute=lambda _: self.fail("must not execute"))
        protocol = ScriptProtocol([text_result("small retry")])
        session = self.create(self.channel("interactive", tools=["large"]), protocol,
                              tools=[tool])
        build = model_round.build_request
        attempted = []
        stable_ref = str(uuid4())

        def freeze(*args, **kwargs):
            _ref, request = build(*args, **kwargs)
            attempted.append(request)
            return stable_ref, request

        with mock.patch.object(model_round, "build_request", side_effect=freeze):
            failed = await session.submit(request_id="large", content="input")
            self.assertEqual(await failed.wait(), {"status": "failed", "code": "record-too-large"})
            self.assertEqual(self.requests(session), {})
            self.assertFalse(any(key.startswith("attempt:") for key in session._journal.records))
            self.assertFalse(any(change["id"].startswith("request:")
                                 for row in self.rows(session) for change in row["changes"]))
            self.assertEqual(protocol.requests, [])
            self.assertEqual(self.credentials, [])
            self.assertEqual(len(attempted), 1)
            self.assertGreater(len(json.dumps(attempted[0]).encode()), MAX_RECORD_BYTES)
            self.assertIn("historySource", attempted[0])
            # No request was published under this identity. Journal is still
            # usable; a subsequent real round may insert a small value there.
            session.tools[0].parameters["description"] = "small"
            same_input = await session.submit(request_id="large", content="small retry")
            self.assertIs(same_input, failed)
            self.assertEqual(await same_input.wait(), {
                "status": "failed", "code": "record-too-large"})
            self.assertEqual(self.requests(session), {})
            retry = await session.submit(request_id="small", content="retry")
            self.assertEqual(await retry.wait(), {"status": "completed", "output": "small retry"})
        self.assertEqual(list(self.requests(session)), ["request:" + stable_ref])
        versions = session._journal.versions("request:" + stable_ref)
        self.assertEqual(len(versions), 2)
        self.assertEqual(versions[0][1], attempted[1])
        self.assertEqual({name: value for name, value in versions[1][1].items()
                          if name != "result"}, attempted[1])
        self.assertEqual(versions[1][1]["result"], {
            "text": "small retry", "stop": "stop",
            "blocks": [{"type": "text", "text": "small retry"}]})
        self.assertEqual(len(protocol.requests), 1)
        self.assertTrue(all(len(line) <= MAX_RECORD_BYTES for line in
                            session._journal.path.read_bytes().splitlines(keepends=True)))


class CompactionMaterialSnapshotTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = compact.CompactionTriggerTests.asyncSetUp
    asyncTearDown = compact.CompactionTriggerTests.asyncTearDown
    _session = compact.CompactionTriggerTests._session
    _lines = compact.CompactionTriggerTests._lines

    async def test_summary_retry_rolling_and_replacement_keep_source_boundary(self):
        protocol = compact.ScriptedProtocol([
            compact.REPLY, ModelError("transport"), compact.SHORT_SUMMARY,
            "b" * 7000, compact.SHORT_SUMMARY, "done"])
        session = self._session(protocol)
        staged = []
        append = session._append

        def persist(batch, **kwargs):
            requests = [change["value"] for change in batch
                        if change["id"].startswith("request:")]
            if requests:
                staged.extend(requests)
            return append(batch, **kwargs)

        with mock.patch.object(session, "_append", side_effect=persist):
            for number, content in enumerate(("q1", compact.QUESTION, compact.QUESTION)):
                result = await (await session.submit(
                    request_id="r" + str(number), content=content)).wait()
                self.assertEqual(result["status"], "completed",
                                 (number, result, len(protocol.requests)))
        spans = [value for key, value in session._journal.records.items()
                 if key.startswith("compaction:")]
        self.assertEqual(len(spans), 2)
        self.assertEqual(spans[1]["previous"], spans[0]["source"])
        self.assertEqual(spans[1]["from"], spans[0]["from"])
        self.assertGreater(spans[1]["to"], spans[0]["to"])
        for span in spans:
            source_key = "request:" + span["source"]
            source = session._journal.records[source_key]
            summary = session._journal.records["request:" + span["summary"]]
            replacement = session._journal.records["request:" + span["replacement"]]
            basis = source["historySource"]
            self.assertEqual(summary["historySource"], {
                **basis, "range": {"from": span["from"], "to": span["to"]}})
            self.assertEqual(replacement["historySource"], basis)
            self.assertNotIn("range", replacement["historySource"])
            versions = session._journal.versions(source_key)
            self.assertEqual(len(versions), 2)
            self.assertEqual(versions[0][1]["historySource"], basis)
            self.assertEqual(versions[1][1]["historySource"], basis)
            self.assertEqual(versions[1][1], {**versions[0][1], "compactionAttempted": True})
            start = next(row for row in self._lines(session)
                         if any(change["id"] == "request:" + span["summary"]
                                for change in row["changes"]))
            self.assertEqual([change["id"] for change in start["changes"][:3]],
                             [source_key, "compaction:" + span["source"],
                              "request:" + span["summary"]])
            summary_versions = session._journal.versions("request:" + span["summary"])
            self.assertEqual(len(summary_versions), 2)
            self.assertEqual(summary_versions[1][1], summary)
            self.assertEqual({name: value for name, value in summary.items()
                              if name != "result"}, summary_versions[0][1])
            self.assertEqual(summary_versions[0][1]["historySource"], {
                **basis, "range": {"from": span["from"], "to": span["to"]}})
            local_source = next(request for request in staged
                                if request.get("compactionAttempted")
                                and request.get("replaces") is None
                                and request["purpose"] == "answer"
                                and request["historySource"] == basis)
            local_summary = next(request for request in staged
                                 if request.get("summaryFor") == span["source"])
            local_replacement = next(request for request in staged
                                     if request.get("replaces") == span["source"])
            self.assertIsNot(local_summary["historySource"], local_source["historySource"])
            self.assertIsNot(local_replacement["historySource"], local_source["historySource"])
            for request in (source, summary, replacement):
                self.assertEqual(request["contextBudget"]["estimatedInputTokens"],
                                 estimate_input_tokens(request))
        first_summary = spans[0]["summary"]
        attempts = [value for key, value in session._journal.records.items()
                    if key.startswith("attempt:" + first_summary + ":")]
        self.assertEqual([attempt["number"] for attempt in attempts], [1, 2])
        self.assertEqual([attempt["status"] for attempt in attempts], ["failed", "succeeded"])
        self.assertEqual(protocol.requests[1]["payload"], protocol.requests[2]["payload"])
        rolling = protocol.requests[4]["payload"]["messages"][1]["content"]
        body = json.loads(rolling.split("\n", 1)[1])
        self.assertTrue(any(message["content"].startswith(compact.compaction.NOTE)
                            for message in body["messages"]))
        self.assertEqual(len(protocol.requests), 6)
        self.assertTrue(all("historySource" not in wire["payload"] for wire in protocol.requests))
