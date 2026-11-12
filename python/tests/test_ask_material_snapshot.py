"""Ask freezes target material identity before its own receipt exists."""

import asyncio
import copy
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (define_interactive_channel, define_loop_channel,
                           define_workflow_channel)
from solaris_agent.core.context.compaction import source_messages
from solaris_agent.core.conversation import append_messages
from solaris_agent.core.conversation.delegation import message
from solaris_agent.llm import estimate_input_tokens
from solaris_agent.session import history

from . import test_ask_compaction_sources as rolling
from . import test_request_material_snapshot as materials
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, message_call,
                              observe_child, text_result, tool_result)
from .test_workflow import END_SCHEMA, ScriptProtocol


class HeldAskProtocol(RouterProtocol):
    def __init__(self, lanes):
        super().__init__(lanes)
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    def stream(self, request):
        if request["payload"]["messages"][-2:] == [
                {"role": "system", "content": message.ASK_INSTRUCTION},
                {"role": "user", "content": "status?"}]:
            self.calls += 1
            self.requests.append(request)
            self.started.set()
            return self.answer()
        return super().stream(request)

    async def answer(self):
        await self.release.wait()
        yield text_result("frozen answer")


class AskMaterialSnapshotTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = materials.RequestMaterialSnapshotTests.asyncSetUp
    asyncTearDown = materials.RequestMaterialSnapshotTests.asyncTearDown
    create = materials.RequestMaterialSnapshotTests.create
    requests = materials.RequestMaterialSnapshotTests.requests
    assert_wire = materials.RequestMaterialSnapshotTests.assert_wire

    def channel(self, kind, version="1"):
        if kind == "interactive":
            return define_interactive_channel(
                name="flow", version=version, model="prov/text",
                instructions=PARENT_MARKER, delegation=DELEGATION)

        async def advance(_checkpoint, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "original"))

        define = (define_loop_channel if kind == "loop"
                  else define_workflow_channel)
        options = {"interval_ms": 3600000} if kind == "loop" else {}
        return define(
            name="flow", version=version, initial=lambda _: {},
            advance=advance, delegation=DELEGATION,
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": PARENT_MARKER,
                "end": END_SCHEMA}}}, **options)

    def protocol(self, kind):
        terminal = (text_result("done") if kind == "interactive" else
                    tool_result(("end", '{"answer":"done"}')))
        return HeldAskProtocol({
            PARENT_MARKER: Lane([create_call("a"), observe_child(),
                                 message_call("ask", "status?"), terminal]),
            CHILD_MARKER: Lane([tool_result(("end", '{"answer":"found"}'))]),
        })

    def assert_source(self, session, key, request, context):
        source = request["historySource"]
        view = context.snapshot
        target_key = source["conversationKey"]
        self.assertEqual(source, {
            "branchId": view.branch_id, "head": view.head,
            "untilCommit": view.until_commit,
            "conversationKey": target_key,
            "conversationId": view.records[target_key]["conversationId"]})
        self.assertTrue(target_key.startswith("conversation:child:"))
        self.assertNotEqual(target_key, request["owner"]["conversationKey"])
        self.assertNotEqual(
            source["conversationId"],
            view.records[request["owner"]["conversationKey"]]["conversationId"])
        self.assertEqual(request["historyUntilCommit"], source["untilCommit"])
        self.assertEqual(request["messages"], [
            *context.messages,
            {"role": "system", "content": message.ASK_INSTRUCTION},
            {"role": "user", "content": "status?"}])
        selected = source_messages(view.records, context.original,
                                   request["messages"][:-2],
                                   source["conversationId"])
        self.assertEqual(selected, context.original)
        born, original = session._journal.versions(key)[0]
        self.assertGreater(born, view.until_commit)
        self.assertEqual(original, request)
        self.assertNotIn("tools", request)
        self.assertEqual(request["contextBudget"]["estimatedInputTokens"],
                         estimate_input_tokens(request))
        return born

    async def test_main_workflow_and_loop_hold_ask_before_receipt_first_batch(self):
        for kind in ("interactive", "workflow", "loop"):
            with self.subTest(kind=kind):
                protocol = self.protocol(kind)
                reads, contexts, staged = [], [], []
                session = self.create(
                    self.channel(kind), protocol,
                    authorize=lambda access: reads.append(copy.deepcopy(access)) or True)
                prepare, append, build = (session._history_context,
                                           session._append, message.build_request)

                def context(*args, **kwargs):
                    result = prepare(*args, **kwargs)
                    contexts.append(result)
                    return result

                def freeze(*args, **kwargs):
                    frozen = build(*args, **kwargs)
                    staged.append((len(reads), len(self.credentials), protocol.calls))
                    return frozen

                def persist(batch, **kwargs):
                    for change in batch:
                        value = change["value"]
                        if (change["id"].startswith("request:")
                                and value.get("purpose") == "ask"
                                and change["id"] not in session._journal.records):
                            self.assertEqual(
                                (len(reads), len(self.credentials), protocol.calls),
                                staged[-1])
                            self.assertEqual(
                                value["historySource"]["untilCommit"],
                                contexts[-1].snapshot.until_commit)
                    return append(batch, **kwargs)

                credentials = len(self.credentials)
                with mock.patch.object(session, "_history_context", side_effect=context), \
                        mock.patch.object(message, "build_request", side_effect=freeze), \
                        mock.patch.object(session, "_append", side_effect=persist):
                    submission = await session.submit(request_id="first", content="go")
                    await asyncio.wait_for(protocol.started.wait(), 2)
                    [(key, request)] = [(key, copy.deepcopy(request))
                                        for key, request in self.requests(session).items()
                                        if request["purpose"] == "ask"]
                    self.assert_source(session, key, request, contexts[-1])
                    [call] = [call for value in session._journal.records.values()
                              if value.get("role") == "assistant"
                              for call in value.get("toolCalls", ())
                              if call["name"] == "conversation_message"]
                    self.assertNotIn("call:" + call["callRef"], session._journal.records)
                    self.assertFalse(any(value.get("role") == "tool"
                                         and value.get("callRef") == call["callRef"]
                                         for value in session._journal.records.values()))
                    self.assertNotIn(key, contexts[-1].snapshot.records)
                    self.assertEqual(request["owner"]["submissionId"], "first")
                    self.assertEqual(request["origin"],
                                     "interactive-turn" if kind == "interactive"
                                     else "investigation" if kind == "workflow"
                                     else "loop-round")
                    if kind == "loop":
                        self.assertIsNone(request["historySource"]["branchId"])
                        self.assertIsNone(request["historySource"]["head"])
                    protocol.release.set()
                    result = await asyncio.wait_for(submission.wait(), 2)
                self.assertEqual(result["status"], "completed")
                self.assertEqual(len(staged), 1)
                self.assertEqual(protocol.calls, 6)
                self.assertEqual(len(self.credentials) - credentials, 6)
                revised = session._journal.records[key]
                self.assertEqual({name: value for name, value in revised.items()
                                  if name != "result"}, request)
                self.assert_wire(protocol, self.requests(session))

    async def test_read_reentry_keeps_target_snapshot_and_ignores_saved_mirrors(self):
        protocol = self.protocol("interactive")
        session = self.create(self.channel("interactive"), protocol)
        prepare, resolve, append = (session._history_context,
                                    message.state.require_same_tree, session._append)
        targets, contexts, mirrors, armed = [], [], [], []

        def locate(*args, **kwargs):
            target = resolve(*args, **kwargs)
            targets.append(target)
            return target

        def context(*args, **kwargs):
            if kwargs.get("view") is not None:
                armed.append(True)
            result = prepare(*args, **kwargs)
            contexts.append(result)
            return result

        def authorize(access):
            if access["action"] == "read" and armed and not mirrors:
                target = targets[-1]
                carrier = target["carrier"]
                batch = []
                append_messages(batch, carrier.conversation, [
                    {"role": "user", "content": "later material must not slide in"}])
                session._append(batch)
                session._apply_batch(batch)
                mirrors.append((carrier, carrier.conversation))
                # Deliberate local mirror faults, never published lifecycles.
                # The saved target entry and carrier are not source authority.
                target["conversationId"] = str(uuid4())
                carrier.conversation = {**carrier.conversation,
                                        "conversationId": str(uuid4())}
            return True

        def persist(batch, **kwargs):
            for change in batch:
                if (change["id"].startswith("request:")
                        and change["value"].get("purpose") == "ask"):
                    self.assertEqual(change["value"]["historySource"]["conversationId"],
                                     contexts[-1].snapshot.records[targets[-1]["key"]]
                                     ["conversationId"])
                    self.assertNotEqual(change["value"]["historySource"]["conversationId"],
                                        targets[-1]["conversationId"])
                    carrier, original = mirrors[0]
                    carrier.conversation = original
            return append(batch, **kwargs)

        session.authorize = authorize
        with mock.patch.object(message.state, "require_same_tree", side_effect=locate), \
                mock.patch.object(session, "_history_context", side_effect=context), \
                mock.patch.object(session, "_append", side_effect=persist):
            submission = await session.submit(request_id="first", content="go")
            await asyncio.wait_for(protocol.started.wait(), 2)
            [(key, request)] = [(key, copy.deepcopy(request))
                                for key, request in self.requests(session).items()
                                if request["purpose"] == "ask"]
            born = self.assert_source(session, key, request, contexts[-1])
            self.assertGreater(born, request["historySource"]["untilCommit"] + 1)
            self.assertFalse(any(item.get("content") == "later material must not slide in"
                                 for item in request["messages"]))
            protocol.release.set()
            self.assertEqual((await submission.wait())["status"], "completed")
        self.assertEqual(protocol.calls, 6)

    async def test_cold_new_deployment_and_recovery_root_do_not_rewrite_ask(self):
        protocol = self.protocol("workflow")
        directory = Path(self.temp.name) / "cold-ask"
        channel = self.channel("workflow")
        session = self.create(channel, protocol, directory=directory)
        await session.submit(request_id="first", content="go")
        await asyncio.wait_for(protocol.started.wait(), 2)
        [(key, original)] = [(key, copy.deepcopy(request))
                             for key, request in self.requests(session).items()
                             if request["purpose"] == "ask"]
        source = original["historySource"]
        old_root = original["owner"]["conversationKey"]
        old_cid = session._journal.records[old_root]["conversationId"]
        await self.servers[-1].close()
        before = session._journal.path.read_bytes()
        cold_protocol = ScriptProtocol([tool_result(("end", '{"answer":"resumed"}'))])
        restored = self.create(self.channel("workflow", "2"), cold_protocol,
                               directory=directory, session_id=session.session_id)
        self.assertEqual(restored._journal.records[key], original)
        self.assertEqual(restored._journal.path.read_bytes(), before)
        self.assertEqual(cold_protocol.calls, 0)
        self.assertTrue(restored.recover())
        resumed = await restored.submit(request_id="first", content="ignored")
        self.assertEqual((await asyncio.wait_for(resumed.wait(), 2))["status"], "completed")
        self.assertEqual(restored._journal.records[key], original)
        self.assertEqual(len(restored._journal.versions(key)), 1)
        self.assertNotEqual(restored._journal.records[old_root]["conversationId"], old_cid)
        view = history.snapshot(restored, branch_id=source["branchId"],
                                head=source["head"], until_commit=source["untilCommit"])
        self.assertEqual(view.records[source["conversationKey"]]["conversationId"],
                         source["conversationId"])
        self.assertEqual(cold_protocol.calls, 1)

    async def test_old_ask_is_not_backfilled_on_cold_open(self):
        protocol = self.protocol("interactive")
        protocol.release.set()
        directory = Path(self.temp.name) / "legacy-ask"
        session = self.create(self.channel("interactive"), protocol,
                              directory=directory)
        self.assertEqual((await (await session.submit(
            request_id="first", content="go")).wait())["status"], "completed")
        [(key, request)] = [(key, value) for key, value in self.requests(session).items()
                            if value["purpose"] == "ask"]
        original = copy.deepcopy(request)
        committed_messages = {
            name: copy.deepcopy(value)
            for name, value in session._journal.records.items()
            if value.get("role") is not None}
        # This predates both historySource and nested responseRef; retain the
        # complete old message bodies, blocks, identities and tool pairing.
        legacy = copy.deepcopy(request)
        del legacy["historySource"]
        for item in legacy["messages"]:
            item.pop("responseRef", None)
        self.assertTrue(any("responseRef" in item
                            for item in original["messages"]))
        self.assertTrue(all("responseRef" not in item
                            for item in legacy["messages"]))
        self.assertEqual(legacy["messages"], [
            {name: value for name, value in item.items()
             if name != "responseRef"}
            for item in original["messages"]])
        self.assertEqual(
            {name: value for name, value in legacy.items()
             if name != "messages"},
            {name: value for name, value in original.items()
             if name not in ("historySource", "messages")})
        self.assertEqual(request, original)
        self.assertEqual({name: session._journal.records[name]
                          for name in committed_messages}, committed_messages)
        session._append([{"id": key, "value": legacy}])
        await self.servers[-1].close()
        before = session._journal.path.read_bytes()
        cold_protocol = ScriptProtocol([])
        restored = self.create(self.channel("interactive", "2"), cold_protocol,
                               directory=directory, session_id=session.session_id)
        self.assertEqual(restored._journal.records[key], legacy)
        self.assertNotIn("historySource", restored._journal.records[key])
        self.assertEqual(restored._journal.path.read_bytes(), before)
        self.assertEqual(cold_protocol.calls, 0)


class RollingAskMaterialSnapshotTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = rolling.AskCompactionSourcesTests.asyncSetUp
    asyncTearDown = rolling.AskCompactionSourcesTests.asyncTearDown
    channel = rolling.AskCompactionSourcesTests.channel
    adopt = rolling.AskCompactionSourcesTests.adopt

    def open(self, *args, **kwargs):
        session = rolling.AskCompactionSourcesTests.open(self, *args, **kwargs)
        self.latest_session = session
        return session

    async def verify_rolling(self, kind):
        contexts = []
        prepare = history.context

        def context(*args, **kwargs):
            result = prepare(*args, **kwargs)
            contexts.append(result)
            return result

        # Reuse real target execution plus the established controlled adoption
        # fixture. That scenario also checks old historyUntilCommit deny/Unknown
        # and cold replay, while these assertions consume the new source field.
        with mock.patch.object(history, "context", side_effect=context):
            await rolling.AskCompactionSourcesTests.rolling(self, kind)
        session = self.latest_session
        [(key, request)] = [(key, value) for key, value in session._journal.records.items()
                            if key.startswith("request:") and value.get("purpose") == "ask"]
        source = request["historySource"]
        [context] = [context for context in contexts
                     if context.snapshot.until_commit == source["untilCommit"]
                     and context.messages == request["messages"][:-2]]
        self.assertEqual(source, {
            "branchId": context.snapshot.branch_id, "head": context.snapshot.head,
            "untilCommit": context.snapshot.until_commit,
            "conversationKey": source["conversationKey"],
            "conversationId": context.snapshot.records[source["conversationKey"]]
                              ["conversationId"]})
        self.assertEqual(source["untilCommit"], request["historyUntilCommit"])
        self.assertEqual(session._journal.versions(key)[0][1]["historySource"], source)
        view = history.snapshot(session, branch_id=source["branchId"],
                                head=source["head"], until_commit=source["untilCommit"])
        original = history.conversation_messages(session, view, source["conversationKey"])
        selected = source_messages(view.records, original, request["messages"][:-2],
                                   source["conversationId"])
        self.assertEqual(selected, context.original)
        producers = [view.records["call:" + item["callRef"]] for item in selected
                     if item.get("role") == "tool"]
        self.assertEqual([call["prepared"]["resource"] for call in producers
                          if call["name"] == "fetch"], ["prefix"])
        self.assertTrue(any(value.get("name") == "fetch"
                            and value.get("prepared", {}).get("resource") == "future"
                            for value in session._journal.records.values()))
        self.assertEqual(session._journal.records[key]["historySource"], source)
        self.assertEqual(session.protocol.calls, 0)

    async def test_branch_rolling_and_cold_keep_exact_original_producers(self):
        await self.verify_rolling("workflow")

    async def test_loop_rolling_and_cold_keep_exact_original_producers(self):
        await self.verify_rolling("loop")
