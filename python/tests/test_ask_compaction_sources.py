"""Frozen ask sources keep their original adoption and current read authority."""

import asyncio
from copy import deepcopy
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server, define_loop_channel,
                           define_tool, define_workflow_channel)
from solaris_agent.core.context import compaction
from solaris_agent.core.conversation import message_key
from solaris_agent.session import history
from solaris_agent.storage.journal import Journal

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_ID, Lane,
                              RouterProtocol, create_call, text_result,
                              tool_result)

PARENT_MARKER = "Investigate the frozen sources."
SUMMARY = "\n".join(heading + "\nOriginal evidence"
                    for heading in compaction.HEADINGS)


class AskCompactionSourcesTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-ask-sources-")
        self.server = None
        self.reads = []
        self.denied = set()
        self.unavailable = set()

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self.temp.cleanup()

    def open(self, channel, protocol, session_id=None):
        def authorize(access):
            if (access["action"] == "read"
                    and access.get("tool", {}).get("name") == "fetch"):
                self.reads.append(access)
                resource = access["tool"]["arguments"]["resource"]
                if resource in self.unavailable:
                    return None
                return resource not in self.denied
            return True

        tool = define_tool(name="fetch", description="Read original material.",
                           parameters={"type": "object"}, sources=["notes"],
                           execute=lambda context: context["arguments"])
        self.server = create_agent_server(
            data_dir=Path(self.temp.name), channels=[channel],
            providers=[PROVIDER], registered_tools=[tool], protocol=protocol,
            authorize=authorize,
            resolve_credential=lambda _principal, _reference: "secret")
        return self.server.create_session(
            channel="probe", session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    def channel(self, kind):
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("k", "probe", "original question"))

        options = {
            "name": "probe", "version": "1",
            "execute": {"configurations": {
                "probe": {"model": "prov/text", "instructions": PARENT_MARKER,
                          "tools": ["fetch"],
                          "end": DELEGATION["targets"]["probe"]["end"]},
            }},
            "initial": lambda content: {"question": content},
            "advance": advance, "delegation": DELEGATION,
        }
        if kind == "loop":
            return define_loop_channel(interval_ms=3600000, **options)
        return define_workflow_channel(**options)

    def adopt(self, session, target, end, label, previous=None):
        """Commit real compaction/request facts through the Session writer."""
        view = history.snapshot(session)
        original = history.conversation_messages(
            session, view, target.conversation["key"])
        conversation_id = target.conversation["conversationId"]
        span = {"historyId": conversation_id, "from": 1, "to": end,
                "fromMessage": message_key(conversation_id, 1),
                "toMessage": message_key(conversation_id, end - 1)}
        source_key, source = next(
            (key, value) for key, value in reversed(list(view.records.items()))
            if key.startswith("request:") and value.get("purpose") == "answer"
            and value["owner"]["conversationKey"] == target.conversation["key"])
        source_ref = source_key[len("request:"):]
        summary_ref, replacement_ref = label + "-summary", label + "-replacement"
        summary = {**source, "purpose": "summary", "summaryFor": source_ref,
                   "messages": compaction.summary_input(
                       original, conversation_id, span)["messages"]}
        replacement = {**source, "replaces": source_ref,
                       "messages": compaction.replacement_messages(
                           original, span, SUMMARY + "\n" + label)}
        adopted = compaction.adopted(compaction.new_compaction(
            source_ref, summary_ref, span, previous=previous), replacement_ref)
        batch = [
            {"id": source_key, "value": {**source, "compactionAttempted": True}},
            {"id": "request:" + summary_ref, "value": summary},
            {"id": "request:" + replacement_ref, "value": replacement},
            {"id": compaction.compaction_key(source_ref), "value": adopted},
        ]
        session._append(batch)
        session._apply_batch(batch)
        return adopted

    async def rolling(self, kind):
        parent_ready, child_ready = asyncio.Event(), asyncio.Event()
        ask_done, expanded_ready = asyncio.Event(), asyncio.Event()
        parent_release, ask_release = asyncio.Event(), asyncio.Event()
        parent_finish, child_finish = asyncio.Event(), asyncio.Event()

        def parent_future(_request):
            parent_ready.set()
            return tool_result(("fetch", '{"resource":"future"}'))

        def ask_parent(request):
            child_ready.set()
            parent_id = PARENT_ID.search(
                request["payload"]["messages"][0]["content"]).group(1)
            return tool_result(("conversation_message", json.dumps({
                "mode": "ask", "conversationId": parent_id,
                "content": "What was already established?"})))

        def after_ask(_request):
            ask_done.set()
            return tool_result(("end", '{"answer":"child done"}'))

        def after_future(_request):
            expanded_ready.set()
            return tool_result(("end", '{"answer":"parent done"}'))

        parent = Lane([
            tool_result(("fetch", '{"resource":"prefix"}')),
            create_call("reader"),
            (parent_release, parent_future),
            text_result("frozen answer"),
            (parent_finish, after_future),
        ])
        child = Lane([(ask_release, ask_parent), (child_finish, after_ask)])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        channel = self.channel(kind)
        session = self.open(channel, protocol)
        await session.submit(request_id="r1", content="investigate")
        await asyncio.wait_for(parent_ready.wait(), 2)
        await asyncio.wait_for(child_ready.wait(), 2)
        [target] = session._investigations.values()
        [reader] = session._children.values()
        first = self.adopt(session, target, 4, "first")

        ask_release.set()
        await asyncio.wait_for(ask_done.wait(), 2)
        ask_key, ask = next(
            (key, deepcopy(value)) for key, value in session._journal.records.items()
            if key.startswith("request:") and value.get("purpose") == "ask")
        self.assertIn("first", ask["messages"][1]["content"])
        self.assertNotIn("tools", ask)
        reader_key = reader.conversation["key"]
        self.reads.clear()
        before = history.context(session, reader_key)
        self.assertEqual(len(self.reads), 1)
        prepared_state = deepcopy((before.snapshot, before.original,
                                   before.messages, before.compaction))
        frozen_originals = {
            key: deepcopy(value) for key, value in session._journal.records.items()
            if key.startswith("message:")}
        parent_release.set()
        await asyncio.wait_for(expanded_ready.wait(), 2)
        second = self.adopt(session, target, 8, "second", first["source"])
        self.assertGreater(second["to"], first["to"])
        self.assertIn("second", history.context(
            session, target.conversation["key"]).messages[1]["content"])
        original = {key: deepcopy(value)
                    for key, value in session._journal.records.items()
                    if key.startswith("message:")}
        for key, value in frozen_originals.items():
            self.assertEqual(original[key], value)
        path = session._journal.path
        bytes_before = path.read_bytes()
        calls_before = protocol.calls

        self.denied.add("future")
        self.reads.clear()
        self.assertIsNone(before.recheck())
        self.assertEqual([read["tool"]["arguments"]["resource"]
                          for read in self.reads], ["prefix"])
        self.reads.clear()
        current = history.context(session, reader_key)
        self.assertEqual(current.messages, before.messages)
        self.assertEqual({read["tool"]["arguments"]["resource"]
                          for read in self.reads}, {"prefix"})
        self.assertTrue(all(read["sources"] == ["notes"] for read in self.reads))
        self.denied.add("prefix")
        with self.assertRaises(ServiceError) as raised:
            before.recheck()
        self.assertEqual(raised.exception.code, "forbidden")
        with self.assertRaises(ServiceError) as raised:
            history.context(session, reader_key)
        self.assertEqual(raised.exception.code, "forbidden")
        self.denied.remove("prefix")
        self.unavailable.add("prefix")
        with self.assertRaises(ServiceError) as raised:
            before.recheck()
        self.assertEqual(raised.exception.code, "authorization-unavailable")
        with self.assertRaises(ServiceError) as raised:
            history.context(session, reader_key)
        self.assertEqual(raised.exception.code, "authorization-unavailable")
        self.unavailable.clear()
        self.assertEqual((before.snapshot, before.original, before.messages,
                          before.compaction), prepared_state)
        self.assertEqual(path.read_bytes(), bytes_before)
        self.assertEqual(protocol.calls, calls_before)
        self.assertEqual(session._journal.records[ask_key], ask)
        self.assertEqual({key: value for key, value in session._journal.records.items()
                          if key.startswith("message:")}, original)
        ask_commit = next(
            row["seq"] for row in map(json.loads, path.read_text().splitlines())
            if any(change["id"] == ask_key for change in row["changes"]))
        self.assertEqual(ask["historyUntilCommit"], ask_commit - 1)
        prepared = history._ask_snapshot(session, current.snapshot, ask)
        self.assertEqual(prepared.until_commit, ask["historyUntilCommit"])
        self.assertNotIn(ask_key, prepared.records)
        self.assertNotIn(compaction.compaction_key(second["source"]),
                         prepared.records)

        await self.server.close()
        self.server = None
        cold_protocol = RouterProtocol({})
        cold = self.open(channel, cold_protocol, session.session_id)
        cold_bytes = path.read_bytes()
        self.assertEqual(history.context(cold, reader_key).messages, before.messages)
        self.assertEqual(cold._journal.records[ask_key], ask)
        self.assertEqual({key: value for key, value in cold._journal.records.items()
                          if key.startswith("message:")}, original)
        self.denied.add("prefix")
        with self.assertRaises(ServiceError) as raised:
            history.context(cold, reader_key)
        self.assertEqual(raised.exception.code, "forbidden")
        self.assertEqual(path.read_bytes(), cold_bytes)
        self.assertEqual(cold_protocol.calls, 0)

    def test_invalid_or_later_ask_bound_is_corrupt_session(self):
        journal = Journal(Path(self.temp.name) / "bounds.jsonl")
        try:
            journal.append([{"id": "source", "value": "original"}])
            session = SimpleNamespace(_journal=journal)
            view = history.snapshot(session)
            journal.append([{"id": "source", "value": "later"}])
            for request in ({}, *({"historyUntilCommit": value} for value in
                                  (None, True, "1", 1.0, 0, -1, 2))):
                with self.subTest(request=request):
                    with self.assertRaises(ServiceError) as raised:
                        history._ask_snapshot(session, view, request)
                    self.assertEqual(
                        (raised.exception.code, raised.exception.status),
                        ("corrupt-session", 503))
        finally:
            journal.close()

    async def test_loop_rolling_adoption_keeps_the_old_ask_sources(self):
        await self.rolling("loop")

    async def test_branch_rolling_adoption_keeps_the_old_ask_sources(self):
        await self.rolling("workflow")
