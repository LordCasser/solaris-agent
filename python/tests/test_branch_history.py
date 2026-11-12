"""S3 fixed branch history through the real Session API (six bounded cases)."""

import asyncio
import base64
import copy
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel, define_tool)
from solaris_agent.core.context import compaction
from solaris_agent.core.conversation import message_key
from solaris_agent.core.conversation.delegation import state
from solaris_agent.session import history

from .fakes import PRINCIPAL, PROVIDER, FakeProtocol
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, message_call,
                              observe_child)
from .test_workflow import ScriptProtocol, text_result, tool_result

SUMMARY = "\n".join(heading + "\n无记录" for heading in compaction.HEADINGS)


class BranchHistoryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-branch-history-")
        self.data_dir = Path(self.temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self.temp.cleanup()

    def create(self, protocol, *, channel=None, tools=(), authorize=None,
               provider=PROVIDER, session_id=None):
        channel = channel or define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.")
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[provider],
            registered_tools=tools, protocol=protocol,
            authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server.create_session(
            channel="chat", session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    async def finish(self, session, request_id, content=None):
        result = await (await session.submit(
            request_id=request_id, content=content or request_id)).wait()
        self.assertEqual(result["status"], "completed", result)
        return session.safe_points()["items"][-1]

    def assert_code(self, code, call):
        with self.assertRaises(ServiceError) as raised:
            call()
        self.assertEqual(raised.exception.code, code)

    async def test_real_branch_requests_physical_indexes_and_fixed_cold_cursor(self):
        protocol = FakeProtocol(texts=["a1", "a2", "a3", "a4", "b4", "b5"])
        session = self.create(protocol)
        for request in ("A1", "A2", "A3"):
            point = await self.finish(session, request)
        forking = point["pointId"]
        await self.finish(session, "A4")
        before = session.messages(limit=2)
        self.assertEqual(set(before), {"messages", "nextCursor", "branchId",
                                       "head", "untilCommit"})
        self.assertIsInstance(before["nextCursor"], str)
        all_a = session.messages()
        a4_index = all_a["messages"][-1]["index"]
        session.rewind(operation_id="fork", point_id=forking,
                       expected_head={"branchId": before["branchId"],
                                      "head": before["head"]})
        await self.finish(session, "B4")
        current = session.messages(limit=200)
        self.assertEqual([message["content"] for message in current["messages"]],
                         ["A1", "a1", "A2", "a2", "A3", "a3", "B4", "b4"])
        self.assertGreater(current["messages"][-2]["index"], a4_index)
        self.assertEqual(len(session._messages), session.conversation["messageCount"])
        payload = protocol.requests[-1]["payload"]["messages"]
        self.assertEqual([message["content"] for message in payload[1:]],
                         ["A1", "a1", "A2", "a2", "A3", "a3", "B4"])
        self.assertEqual(sum(message["index"] == 0 for message in payload), 1)
        self.assertEqual(session.messages(branch_id=before["branchId"])["messages"],
                         all_a["messages"])
        await self.finish(session, "B5")
        remaining = session.messages(cursor=before["nextCursor"], limit=200)
        self.assertEqual(remaining["messages"], all_a["messages"][2:])
        self.assertEqual((remaining["branchId"], remaining["head"],
                          remaining["untilCommit"]),
                         (before["branchId"], before["head"], before["untilCommit"]))
        await self.server.close()
        self.server = None
        cold_protocol = FakeProtocol()
        restored = self.create(cold_protocol, session_id=session.session_id)
        self.assertEqual(restored.messages(cursor=before["nextCursor"], limit=200),
                         remaining)
        self.assertEqual(cold_protocol.calls, 0)

    async def test_branch_head_upper_bound_and_cursor_binding_errors(self):
        session = self.create(FakeProtocol())
        root = session._journal.records["current"]["head"]
        await self.finish(session, "A1")
        old = session.messages()
        point = session.safe_points()["items"][-1]
        await self.finish(session, "A2")
        page = session.messages(limit=1)
        self.assertEqual(session.messages(until_commit=old["untilCommit"]), old)
        self.assert_code("invalid-branch-id", lambda: session.messages(branch_id="missing"))
        self.assert_code("invalid-head", lambda: session.messages(head="missing"))
        for options in ({"until_commit": -1}, {"until_commit": True},
                        {"until_commit": session._journal.seq + 1},
                        {"head": page["head"], "until_commit": 1},
                        {"limit": 0}, {"limit": 201}, {"limit": None}):
            self.assert_code("invalid-input", lambda o=options: session.messages(**o))
        for code, options in (
                ("invalid-input", {"until_commit": -1}),
                ("invalid-input", {"until_commit": True}),
                ("invalid-input", {"until_commit": "1"}),
                ("invalid-input", {"until_commit": session._journal.seq + 1}),
                ("invalid-branch-id", {"branch_id": ""}),
                ("invalid-branch-id", {"branch_id": 1}),
                ("invalid-head", {"head": ""}),
                ("invalid-head", {"head": 1})):
            self.assert_code(code, lambda o=options: session.messages(
                cursor=page["nextCursor"], **o))
        for options in ({"branch_id": "missing"}, {"head": root},
                        {"until_commit": 1}):
            self.assert_code("invalid-cursor", lambda o=options: session.messages(
                cursor=page["nextCursor"], **o))
        for cursor in (1, -1, "", "broken!", "e30", "_w"):
            self.assert_code("invalid-cursor", lambda c=cursor: session.messages(cursor=c))
        binding = json.loads(base64.urlsafe_b64decode(
            page["nextCursor"] + "=" * (-len(page["nextCursor"]) % 4)))
        for field, value in (("kind", "safe-points"), ("sessionId", "other"),
                             ("channel", "other"), ("conversationId", "other"),
                             ("head", None), ("nextPhysicalIndex", -1),
                             ("untilCommit", session._journal.seq + 1)):
            cursor = base64.urlsafe_b64encode(json.dumps(
                {**binding, field: value}).encode()).rstrip(b"=").decode()
            self.assert_code("invalid-cursor", lambda c=cursor: session.messages(cursor=c))
        exhausted = base64.urlsafe_b64encode(json.dumps(
            {**binding, "nextPhysicalIndex": 999}).encode()).rstrip(b"=").decode()
        empty = session.messages(cursor=exhausted)
        self.assertEqual((empty["messages"], empty["nextCursor"]), ([], None))
        other = self.server.create_session(channel="chat", session_id=str(uuid4()),
                                           principal=PRINCIPAL)
        self.assert_code("invalid-cursor", lambda: other.messages(cursor=page["nextCursor"]))
        fork = session.rewind(operation_id="fork", point_id=point["pointId"],
                              expected_head={"branchId": page["branchId"],
                                             "head": page["head"]})
        self.assert_code("invalid-input", lambda: session.messages(
            branch_id=fork["branch"]["branchId"], until_commit=old["untilCommit"]))

    async def test_resource_reads_follow_prefix_not_sibling_and_block_original_driver(self):
        denied, decisions = set(), []
        unavailable = set()

        def authorize(access):
            if access["action"] == "read" and "tool" in access:
                decisions.append(access)
                resource = (access["tool"].get("arguments") or {}).get("resource")
                if resource in unavailable:
                    return None
                return resource not in denied
            return True

        tool = define_tool(name="fetch", description="Fetch.",
                           parameters={"type": "object"}, sources=["notes"],
                           parse=lambda value: {"resource": value["raw"].upper()},
                           execute=lambda context: context["arguments"])
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["fetch"])
        protocol = ScriptProtocol([
            tool_result(("fetch", '{"raw":"prefix"}')), text_result("a1"),
            text_result("a2"), text_result("a3"),
            tool_result(("fetch", '{"raw":"sibling"}')), text_result("a4"),
            text_result("b4")])
        session = self.create(protocol, channel=channel, tools=[tool], authorize=authorize)
        for request in ("A1", "A2", "A3"):
            point = await self.finish(session, request)
        await self.finish(session, "A4")
        frozen = session.messages(limit=1)
        session.rewind(operation_id="fork", point_id=point["pointId"],
                       expected_head={"branchId": frozen["branchId"],
                                      "head": frozen["head"]})
        denied.add("SIBLING")
        decisions.clear()
        await self.finish(session, "B4")
        page = session.messages(limit=1)
        session.messages(cursor=page["nextCursor"])
        self.assertEqual({call["tool"]["arguments"]["resource"] for call in decisions},
                         {"PREFIX"})
        self.assertTrue(all(call["sources"] == ["notes"] for call in decisions))
        self.assert_code("forbidden", lambda: session.messages(branch_id=frozen["branchId"]))
        denied.add("PREFIX")
        self.assert_code("forbidden", lambda: session.messages(cursor=page["nextCursor"]))
        denied.remove("PREFIX")
        unavailable.add("PREFIX")
        calls = protocol.calls
        result = await (await session.submit(request_id="B5", content="blocked")).wait()
        self.assertEqual(result, {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(protocol.calls, calls)

    async def test_adopted_summary_uses_exact_snapshot_and_rolls_once(self):
        provider = {**PROVIDER, "models": [{"id": "text", "contextTokens": 6000,
                                           "maxOutputTokens": 200}]}
        reply = "a" * 12000
        protocol = ScriptProtocol([text_result(reply), text_result(SUMMARY),
                                   text_result("b" * 9000), text_result(SUMMARY + "\nS2"),
                                   text_result("done")])
        session = self.create(protocol, provider=provider)
        await self.finish(session, "A1", "first constraint")
        before = history.snapshot(session)
        original_request = copy.deepcopy(protocol.requests[0]["payload"])
        await self.finish(session, "A2", "u" * 6000)
        first_adoption = history.snapshot(session)
        first_context = history.context(session, view=first_adoption).messages
        frozen_requests = {key: copy.deepcopy(value) for key, value in
                           session._journal.records.items() if key.startswith("request:")}
        self.assertEqual(history.context(session, view=before).messages,
                         session._messages[:3])
        self.assertEqual(sum(compaction.NOTE in message["content"]
                             for message in first_context), 1)
        await self.finish(session, "A3", "v" * 6000)
        spans = list(compaction.checked_compactions(session._journal.records).values())
        self.assertEqual(len(spans), 2)
        self.assertEqual(spans[-1]["previous"], spans[0]["source"])
        self.assertGreater(spans[-1]["to"], spans[0]["to"])
        current = session._history()
        self.assertEqual(sum(compaction.NOTE in message["content"] for message in current), 1)
        self.assertEqual(current[1]["content"].count("first constraint"), 1)
        self.assertIn("S2", current[1]["content"])
        self.assertEqual(history.context(session, view=first_adoption).messages, first_context)
        self.assertEqual(protocol.requests[0]["payload"], original_request)
        for key, value in frozen_requests.items():
            self.assertEqual(session._journal.records[key], value)
        public = session.messages(limit=200)["messages"]
        self.assertEqual(public[1]["content"], reply)
        self.assertFalse(any(compaction.NOTE in message["content"] for message in public))

    async def test_sparse_compaction_refs_and_missing_original_still_corrupt(self):
        provider = {**PROVIDER, "models": [{"id": "text", "contextTokens": 6000,
                                           "maxOutputTokens": 200}]}
        protocol = ScriptProtocol([text_result("a1"), text_result("a2"),
                                   text_result("a3"), text_result("sibling A4"),
                                   text_result("x" * 12000), text_result(SUMMARY),
                                   text_result("done")])
        session = self.create(protocol, provider=provider)
        for request in ("A1", "A2", "A3"):
            point = await self.finish(session, request)
        await self.finish(session, "A4")
        old = session.messages()
        omitted = {message["index"] for message in old["messages"][-2:]}
        session.rewind(operation_id="fork", point_id=point["pointId"],
                       expected_head={"branchId": old["branchId"], "head": old["head"]})
        await self.finish(session, "B4")
        b4_index = session._messages[-2]["index"]
        await self.finish(session, "B5", "u" * 6000)
        span = next(iter(compaction.checked_compactions(session._journal.records).values()))
        conversation_id = session.conversation["conversationId"]
        self.assertEqual(span["toMessage"], message_key(conversation_id, b4_index + 1))
        self.assertEqual(span["to"], b4_index + 2)
        summary_body = protocol.requests[-2]["payload"]["messages"][1]["content"]
        self.assertNotIn("sibling A4", summary_body)
        for index in omitted:
            self.assertNotIn("[ref:" + message_key(conversation_id, index) + "]", summary_body)
        block = session._history()[1]["content"]
        self.assertIn("[ref:" + message_key(conversation_id, b4_index) + "]", block)
        self.assertNotIn("sibling A4", block)
        missing_key = message_key(conversation_id, 2)
        saved = session._journal.records.pop(missing_key)
        self.assert_code("corrupt-session", session._history)
        self.assert_code("corrupt-session", session.messages)
        session._journal.records[missing_key] = saved

    async def test_child_material_keeps_selected_path_and_frozen_identity(self):
        child_ready, child_release = asyncio.Event(), asyncio.Event()
        parent_parked, parent_release = asyncio.Event(), asyncio.Event()

        async def fetch(context):
            if context["arguments"]["resource"] == "future":
                child_ready.set()
                await child_release.wait()
            return context["arguments"]

        tool = define_tool(name="fetch", description="Fetch child source.",
                           parameters={"type": "object"}, sources=["child-notes"],
                           execute=fetch)
        delegation = copy.deepcopy(DELEGATION)
        delegation["targets"]["probe"]["tools"] = ["fetch"]
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=PARENT_MARKER,
            tools=["fetch"], delegation=delegation)
        def second_ask(request):
            parent_parked.set()
            return message_call("ask", "same question")(request)

        parent = Lane([
            create_call("prefix"), (child_ready, observe_child(wait=False)),
            message_call("ask", "same question"),
            (parent_release, second_ask), text_result("a1"),
            create_call("sibling"), observe_child(wait=True),
            message_call("ask", "same question"), text_result("a4"),
            text_result("b4")])
        child = Lane([
            tool_result(("fetch", '{"resource":"prefix"}')),
            tool_result(("fetch", '{"resource":"future"}')),
            text_result("old answer"),
            tool_result(("end", '{"answer":"prefix"}')),
            text_result("new answer"),
            tool_result(("fetch", '{"resource":"sibling"}')),
            tool_result(("end", '{"answer":"sibling"}')),
            text_result("sibling answer")])
        denied, decisions = {"future"}, []

        def authorize(access):
            if access["action"] == "read" and access.get("tool", {}).get("name") == "fetch":
                decisions.append(access)
                return access["tool"]["arguments"]["resource"] not in denied
            return True

        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self.create(protocol, channel=channel, tools=[tool], authorize=authorize)
        submission = await session.submit(request_id="A1", content="A1")
        await asyncio.wait_for(parent_parked.wait(), 1)
        first_read = history.snapshot(session)
        # The pending child tool already has prepared arguments. Closed ask
        # history and the old observe exclude it; later completion cannot
        # retroactively add it to those original source dependencies.
        denied.clear()
        child_release.set()
        children = list(session._children.values())
        await asyncio.wait_for(children[0].task, 1)
        denied.add("future")
        decisions.clear()
        session._history()
        self.assertEqual({access["tool"]["arguments"]["resource"] for access in decisions},
                         {"prefix"})
        history.context(session, view=first_read)
        denied.clear()
        parent_release.set()
        self.assertEqual((await submission.wait())["status"], "completed")
        # Both same-turn, same-question asks remain readable, each tied to its
        # own request. The second actually depends on the later child source.
        self.assertTrue(session.messages()["messages"])
        point = session.safe_points()["items"][-1]
        await self.finish(session, "A4")
        children = list(session._children.values())
        old = session.messages()
        session.rewind(operation_id="fork", point_id=point["pointId"],
                       expected_head={"branchId": old["branchId"], "head": old["head"]})
        inherited = state.require_same_tree(session, session,
                                            children[0].conversation["conversationId"])
        self.assertEqual(inherited["conversationId"], children[0].conversation["conversationId"])
        self.assert_code("conversation-forbidden", lambda: state.require_same_tree(
            session, session, children[1].conversation["conversationId"]))
        denied.add("sibling")
        decisions.clear()
        await self.finish(session, "B4")
        session.messages()
        self.assertTrue(decisions)
        self.assertTrue(all(access["sources"] == ["child-notes"] for access in decisions))
        self.assert_code("forbidden", lambda: session.messages(branch_id=old["branchId"]))
