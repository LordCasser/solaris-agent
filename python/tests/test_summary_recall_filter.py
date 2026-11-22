"""Versioned summary filtering and recall-closure redelivery.

New summaries and request-material restoration share one filter: a mixed
batch loses only the system recall call and its receipt. An old summary
with no version replays the unfiltered body. Revoking one candidate blocks
history, tool facts, cold open, and relay closure together. Skill bodies
still expand only from the input's own preselection.
"""

import copy
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel, define_tool)
from solaris_agent.core.context.compaction import (
    HEADINGS, SUMMARY_MATERIAL_VERSION, project_messages, summary_input,
    summary_material)
from solaris_agent.core.conversation.delegation.message import _material_sources
from solaris_agent.core.model.skill_text import outbound
from solaris_agent.core.recall.recall import RECALL_SPEC, recall_units
from solaris_agent.session.history import conversation_messages
from solaris_agent.session.history import snapshot as history_snapshot

from .fakes import PRINCIPAL, PROVIDER

SHORT = "\n".join(f"{heading}\n无记录" for heading in HEADINGS)
REPLY = "a" * 12000
QUESTION = "u" * 6000
BUSINESS_RECALL = {
    "name": "recall",
    "description": "Host namesake.",
    "parameters": {"type": "object", "properties": {"q": {"type": "string"}},
                   "required": ["q"]},
}
FETCH = {"type": "object", "properties": {"q": {"type": "string"}},
         "required": ["q"]}


def _text(value):
    return {"text": value, "stop": "stop"}


def _tools(text_value, calls):
    return {"text": text_value, "stop": "tools", "toolCalls": calls}


def _summary_payload(content):
    return json.loads(content[content.index("\n") + 1:])


def _tool_names(message):
    calls = message.get("toolCalls")
    if not isinstance(calls, list):
        return []
    return [call.get("name", "") for call in calls]


def _shape(message):
    ref = message.get("callRef")
    return ref if isinstance(ref, str) else ",".join(_tool_names(message))


class Drive:
    """Protocol double whose next result is chosen from the frozen payload."""

    def __init__(self, answer):
        self.requests = []
        self._answer = answer

    def stream(self, request):
        self.requests.append(copy.deepcopy(request))
        return self._stream(request)

    async def _stream(self, request):
        yield {"type": "result", **self._answer(request)}


class SummaryRecallFilterTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-summary-filter-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def test_version_1_drops_system_recall_and_keeps_the_ordinary_pair(self):
        recall_request = "answer-recall"
        business_request = "answer-business"
        messages = [
            {"index": 1, "role": "user", "content": "q", "createdAt": "t"},
            {"index": 2, "role": "assistant", "content": "mixed-body",
             "createdAt": "t", "responseRef": recall_request, "requestId": "r",
             "turnId": "turn", "toolCalls": [
                 {"callRef": "recall-call", "id": "prov-recall", "name": "recall",
                  "arguments": '{"query":"q"}'},
                 {"callRef": "fetch-call", "id": "prov-fetch", "name": "fetch",
                  "arguments": '{"q":"keep"}'},
             ]},
            {"index": 3, "role": "tool", "content": '{"evidence":true}',
             "callRef": "recall-call", "name": "recall", "createdAt": "t"},
            {"index": 4, "role": "tool", "content": "kept-receipt",
             "callRef": "fetch-call", "name": "fetch", "createdAt": "t"},
            {"index": 5, "role": "assistant", "content": "", "createdAt": "t",
             "responseRef": recall_request, "requestId": "r", "turnId": "turn",
             "toolCalls": [
                 {"callRef": "only-recall", "id": "prov-only", "name": "recall",
                  "arguments": '{"query":"only"}'},
             ]},
            {"index": 6, "role": "tool", "content": '{"evidence":"page"}',
             "callRef": "only-recall", "name": "recall", "createdAt": "t"},
            {"index": 7, "role": "assistant", "content": "namesake-body",
             "createdAt": "t", "responseRef": business_request, "requestId": "r",
             "turnId": "turn", "toolCalls": [
                 {"callRef": "host-recall", "id": "prov-host", "name": "recall",
                  "arguments": '{"q":"host"}'},
             ]},
            {"index": 8, "role": "tool", "content": "host-receipt",
             "callRef": "host-recall", "name": "recall", "createdAt": "t"},
        ]
        records = {
            "request:" + recall_request: {"tools": [
                RECALL_SPEC,
                {"name": "fetch", "description": "Fetch.",
                 "parameters": {"type": "object"}},
            ]},
            "request:" + business_request: {"tools": [BUSINESS_RECALL]},
        }
        before = copy.deepcopy(messages)
        legacy = summary_material(messages)
        filtered = summary_material(
            messages, version=SUMMARY_MATERIAL_VERSION, records=records)
        self.assertEqual(messages, before)
        self.assertEqual(len(legacy), len(messages))
        mixed = next(message for message in filtered
                     if message.get("role") == "assistant"
                     and message.get("content") == "mixed-body")
        self.assertEqual(_tool_names(mixed), ["fetch"])
        self.assertFalse(any(message.get("callRef") in ("recall-call", "only-recall")
                             for message in filtered))
        self.assertTrue(any(message.get("callRef") == "fetch-call"
                            and message.get("content") == "kept-receipt"
                            for message in filtered))
        self.assertFalse(any(
            isinstance(message.get("toolCalls"), list)
            and any(call.get("callRef") == "only-recall"
                    for call in message["toolCalls"])
            for message in filtered))
        self.assertEqual(
            len([message for message in filtered if message.get("role") == "assistant"]),
            2)
        named = next(message for message in filtered
                     if message.get("role") == "assistant"
                     and "recall" in _tool_names(message))
        self.assertEqual(named["content"], "namesake-body")
        host = next(message for message in filtered
                    if message.get("callRef") == "host-recall")
        self.assertEqual(host["content"], "host-receipt")
        span = {"historyId": "main", "from": 1, "to": 9,
                "fromMessage": "message:1", "toMessage": "message:8"}
        prefixed = [{"index": 0, "role": "system", "content": "s", "createdAt": "t"},
                    *messages]
        versioned = _summary_payload(
            summary_input(prefixed, "main", span, records=records)["messages"][1]["content"])
        unversioned = _summary_payload(
            summary_input(prefixed, "main", span)["messages"][1]["content"])
        self.assertEqual([_shape(message) for message in versioned["messages"]],
                         [_shape(message) for message in filtered])
        self.assertEqual(len(unversioned["messages"]), len(messages))
        with self.assertRaises(ServiceError) as raised:
            summary_material([messages[4]], version=SUMMARY_MATERIAL_VERSION,
                             records=records)
        self.assertEqual(raised.exception.code, "corrupt-session")
        with self.assertRaises(ServiceError) as raised:
            summary_material(messages, version=2, records=records)
        self.assertEqual(raised.exception.code, "corrupt-session")
        adopted = {"historyId": "main", "from": 1, "to": 9,
                   "fromMessage": "message:1", "toMessage": "message:8",
                   "source": "src", "summary": "sum"}
        units = recall_units(prefixed, adopted, {
            "instance": "i", "branch": "b", "conversation": "main", "adoption": "a",
        }, records)
        texts = [item["text"] for unit in units for item in unit["items"]]
        self.assertIn("mixed-body", texts)
        self.assertIn("kept-receipt", texts)
        self.assertIn("namesake-body", texts)
        self.assertIn("host-receipt", texts)
        self.assertFalse(any("evidence" in value for value in texts))

    def _open(self, protocol, *, recall=None, authorize=None, session_id=None,
              tool_text=None):
        if self.server is not None:
            raise AssertionError("close the previous server before reopening")

        def fetch(context):
            arguments = context["arguments"]
            if tool_text is not None:
                return tool_text(arguments)
            query = arguments.get("q") if isinstance(arguments, dict) else None
            if query == "keep":
                return "kept-receipt"
            if query == "uncited":
                return "uncited 耗时5秒"
            if query == "cited":
                return "cited 耗时17秒"
            return "seed-receipt"

        tool = define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH, sources=["vault"], execute=fetch,
                           to_model=lambda value: value)
        channel = define_interactive_channel(
            name="interactive", version="1", model="prov/text",
            instructions="Chat briefly.", tools=["fetch"],
            sampling={"maxOutputTokens": 200}, recall=recall)
        provider = {**PROVIDER, "models": [
            {**PROVIDER["models"][0], "contextTokens": 6000,
             "maxOutputTokens": 200}]}
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[provider],
            registered_tools=[tool],
            authorize=authorize if authorize is not None else (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(
            channel="interactive", session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    @staticmethod
    def _requests(session):
        return {key[len("request:"):]: value
                for key, value in session._journal.records.items()
                if key.startswith("request:") and isinstance(value, dict)}

    async def test_a_later_summary_drops_the_system_pair_without_moving_the_span(self):
        phase = {"value": "seed"}

        def answer(request):
            messages = request["payload"]["messages"]
            tools = request["payload"].get("tools") or []
            if any(message.get("role") == "user"
                   and isinstance(message.get("content"), str)
                   and message["content"].startswith("Historical source only")
                   for message in messages):
                return _text(SHORT)
            system = any(tool.get("name") == "recall"
                         and tool.get("description") == RECALL_SPEC["description"]
                         for tool in tools)
            if system:
                recalled = any(message.get("role") == "tool"
                               and isinstance(message.get("content"), str)
                               and '"evidence"' in message["content"]
                               for message in messages)
                if not recalled and phase["value"] == "mixed":
                    phase["value"] = "after"
                    return _tools("mixed-body", [
                        {"id": "prov-recall", "name": "recall",
                         "arguments": '{"query":"seed"}'},
                        {"id": "prov-fetch", "name": "fetch",
                         "arguments": '{"q":"keep"}'},
                    ])
                return _text("settled")
            if (phase["value"] == "seed"
                    and not any(message.get("role") == "tool" for message in messages)):
                return _tools("", [
                    {"id": "prov-seed", "name": "fetch",
                     "arguments": '{"q":"seed"}'},
                ])
            if phase["value"] == "seed":
                phase["value"] = "mixed"
                return _text(REPLY)
            return _text("tail")

        protocol = Drive(answer)
        session = self._open(protocol)
        first = await (await session.submit(request_id="r1", content="q1")).wait()
        self.assertEqual(first["status"], "completed", first)
        second = await (await session.submit(request_id="r2", content=QUESTION)).wait()
        self.assertEqual(second["status"], "completed", second)
        third = await (await session.submit(
            request_id="r3", content="u" * 10000)).wait()
        self.assertTrue(
            third["status"] == "completed"
            or (third["status"] == "failed" and third["code"] == "context-budget"),
            third)
        await session.when_idle()
        stored = self._requests(session)
        summaries = [request for request in stored.values()
                     if request.get("purpose") == "summary"]
        self.assertGreaterEqual(len(summaries), 2, summaries)
        for summary in summaries:
            self.assertEqual(summary.get("summaryMaterialVersion"), 1)
        sent = json.dumps(protocol.requests, ensure_ascii=False)
        self.assertNotIn("summaryMaterialVersion", sent)
        filtered = next((
            _summary_payload(summary["messages"][1]["content"])
            for summary in summaries
            if any(message.get("role") == "tool"
                   and message.get("content") == "kept-receipt"
                   for message in _summary_payload(summary["messages"][1]["content"])["messages"])
            and any(message.get("role") == "assistant"
                    and "mixed-body" in json.dumps(message, ensure_ascii=False)
                    for message in _summary_payload(summary["messages"][1]["content"])["messages"])
        ), None)
        self.assertIsNotNone(filtered)
        encoded = json.dumps(filtered["messages"], ensure_ascii=False)
        self.assertNotIn("prov-recall", encoded)
        self.assertFalse(any(message.get("role") == "tool"
                             and message.get("name") == "recall"
                             for message in filtered["messages"]))
        self.assertTrue(any(message.get("role") == "tool"
                            and message.get("content") == "kept-receipt"
                            for message in filtered["messages"]))
        cid = session.conversation["conversationId"]
        covered = []
        for record in session._journal.records.values():
            if not isinstance(record, dict) or "summary" not in record or "from" not in record:
                continue
            messages = [
                message for key, message in session._journal.records.items()
                if key.startswith("message:" + cid + ":") and isinstance(message, dict)
                and record["from"] <= message.get("index", -1) < record["to"]]
            if (any(message.get("role") == "tool" and message.get("name") == "recall"
                    for message in messages)
                    and any(message.get("role") == "tool"
                            and message.get("content") == "kept-receipt"
                            for message in messages)):
                covered.append(record)
        self.assertTrue(covered, "the physical span must still cover the recall receipt")

    async def test_a_summary_without_the_version_replays_the_unfiltered_body(self):
        phase = {"value": "seed"}

        def answer(request):
            messages = request["payload"]["messages"]
            tools = request["payload"].get("tools") or []
            if any(message.get("role") == "user"
                   and isinstance(message.get("content"), str)
                   and message["content"].startswith("Historical source only")
                   for message in messages):
                return _text(SHORT)
            system = any(tool.get("name") == "recall"
                         and tool.get("description") == RECALL_SPEC["description"]
                         for tool in tools)
            if system:
                recalled = any(message.get("role") == "tool"
                               and isinstance(message.get("content"), str)
                               and '"evidence"' in message["content"]
                               for message in messages)
                if not recalled and phase["value"] == "mixed":
                    phase["value"] = "after"
                    return _tools("mixed-body", [
                        {"id": "prov-recall", "name": "recall",
                         "arguments": '{"query":"seed"}'},
                        {"id": "prov-fetch", "name": "fetch",
                         "arguments": '{"q":"keep"}'},
                    ])
                return _text("settled")
            if (phase["value"] == "seed"
                    and not any(message.get("role") == "tool" for message in messages)):
                return _tools("", [
                    {"id": "prov-seed", "name": "fetch",
                     "arguments": '{"q":"seed"}'},
                ])
            if phase["value"] == "seed":
                phase["value"] = "mixed"
                return _text(REPLY)
            return _text("tail")

        session = self._open(Drive(answer))
        first = await (await session.submit(request_id="r1", content="q1")).wait()
        self.assertEqual(first["status"], "completed", first)
        second = await (await session.submit(request_id="r2", content=QUESTION)).wait()
        self.assertEqual(second["status"], "completed", second)
        third = await (await session.submit(
            request_id="r3", content="u" * 10000)).wait()
        self.assertTrue(
            third["status"] == "completed"
            or (third["status"] == "failed" and third["code"] == "context-budget"),
            third)
        await session.when_idle()
        stored = next((
            (key, value) for key, value in session._journal.records.items()
            if key.startswith("request:") and isinstance(value, dict)
            and value.get("purpose") == "summary"
            and isinstance(value.get("messages"), list)
            and len(value["messages"]) > 1
            and "mixed-body" in value["messages"][1].get("content", "")
        ), None)
        self.assertIsNotNone(stored)
        key, frozen = stored
        ref = key[len("request:"):]
        original = copy.deepcopy(frozen)
        self.assertGreater(len(session.response(ref)["text"]), 0)
        legacy = copy.deepcopy(original)
        del legacy["summaryMaterialVersion"]
        session._journal.append([{"id": key, "value": legacy}])
        with self.assertRaises(ServiceError) as raised:
            session.response(ref)
        self.assertEqual(raised.exception.code, "corrupt-session")
        span = next(value for value in session._journal.records.values()
                    if isinstance(value, dict) and value.get("summary") == ref)
        source = original["historySource"]
        view = history_snapshot(
            session, source.get("branchId"), source.get("head"),
            source["untilCommit"])
        history = conversation_messages(
            session, view, source["conversationKey"])
        projected, adopted = project_messages(
            view.records, history, source["conversationId"])
        if adopted is None:
            visible = [message for message in history
                       if span["from"] <= message["index"] < span["to"]]
        else:
            visible = [message for message in projected
                       if "index" not in message
                       or span["from"] <= message["index"] < span["to"]]
        unfiltered = summary_material(visible)
        content = legacy["messages"][1]["content"]
        header = content[:content.index("\n") + 1]
        references = _summary_payload(original["messages"][1]["content"])["references"]
        legacy["messages"] = [
            dict(legacy["messages"][0]),
            {"role": "user", "content": header + json.dumps(
                {"references": references, "messages": unfiltered},
                ensure_ascii=False, separators=(",", ":"))},
        ]
        session._journal.append([{"id": key, "value": legacy}])
        self.assertGreater(len(session.response(ref)["text"]), 0)
        versioned = copy.deepcopy(legacy)
        versioned["summaryMaterialVersion"] = 1
        session._journal.append([{"id": key, "value": versioned}])
        with self.assertRaises(ServiceError) as raised:
            session.response(ref)
        self.assertEqual(raised.exception.code, "corrupt-session")
        contradicted = copy.deepcopy(versioned)
        contradicted["summaryMaterialVersion"] = 2
        session._journal.append([{"id": key, "value": contradicted}])
        with self.assertRaises(ServiceError) as raised:
            session.response(ref)
        self.assertEqual(raised.exception.code, "corrupt-session")
        session._journal.append([{"id": key, "value": original}])
        self.assertGreater(len(session.response(ref)["text"]), 0)

    async def test_revoking_an_uncited_candidate_blocks_every_redelivery(self):
        revoke = {"value": False}
        sampled = {"n": 0}

        def authorize(access):
            tool = access.get("tool") or {}
            arguments = tool.get("arguments") or {}
            if (revoke["value"] and access.get("action") == "read"
                    and tool.get("name") == "fetch"
                    and arguments.get("q") == "uncited"):
                return False
            return True

        def answer(request):
            sampled["n"] += 1
            messages = request["payload"]["messages"]
            if any(message.get("role") == "system"
                   and isinstance(message.get("content"), str)
                   and message["content"].startswith("You synthesize")
                   for message in messages):
                user = next(message for message in messages
                            if message.get("role") == "user")
                self.assertNotIn("SKILLBODY", user["content"])
                payload = json.loads(user["content"][user["content"].index("\n") + 1:])
                return _text(json.dumps({
                    "status": "answered", "answer": "cited only",
                    "citations": [payload["candidates"][0]["ref"]],
                }))
            if any(message.get("role") == "user"
                   and isinstance(message.get("content"), str)
                   and message["content"].startswith("Historical source only")
                   for message in messages):
                return _text(SHORT)
            tools = request["payload"].get("tools") or []
            if any(tool.get("name") == "recall" for tool in tools):
                prior = next((message for message in reversed(messages)
                              if message.get("role") == "tool"
                              and isinstance(message.get("content"), str)
                              and '"synthesis"' in message["content"]), None)
                if prior is None:
                    return _tools("", [
                        {"id": "prov-recall", "name": "recall",
                         "arguments": '{"query":"耗时"}'},
                    ])
                return _text("done")
            if not any(message.get("role") == "tool" for message in messages):
                return _tools("", [
                    {"id": "p1", "name": "fetch", "arguments": '{"q":"cited"}'},
                ])
            if not any(message.get("role") == "tool"
                       and isinstance(message.get("content"), str)
                       and "uncited" in message["content"]
                       for message in messages):
                return _tools("", [
                    {"id": "p2", "name": "fetch", "arguments": '{"q":"uncited"}'},
                ])
            if not any(message.get("role") == "assistant"
                       and message.get("content") == REPLY
                       for message in messages):
                return _text(REPLY)
            return _text("tail")

        session_id = str(uuid4())
        session = self._open(Drive(answer), recall={"synthesis": True},
                             authorize=authorize, session_id=session_id)
        first = await (await session.submit(request_id="r1", content="q1")).wait()
        self.assertEqual(first["status"], "completed", first)
        second = await (await session.submit(
            request_id="r2", content=QUESTION)).wait()
        self.assertEqual(second["status"], "completed", second)
        await session.when_idle()
        recall = next(value for key, value in session._journal.records.items()
                      if key.startswith("call:") and isinstance(value, dict)
                      and value.get("name") == "recall")
        self.assertIsInstance(recall.get("recallRequestRef"), str)
        sent = sampled["n"]
        revoke["value"] = True
        with self.assertRaises(ServiceError) as denied:
            session.messages()
        self.assertEqual(denied.exception.code, "forbidden")
        with self.assertRaises(ServiceError) as denied:
            session.read_tool_value(
                request_id="r2",
                conversation_id=session.conversation["conversationId"],
                call_ref=recall["callRef"], field="evidence")
        self.assertEqual(denied.exception.code, "forbidden")
        await self.server.close()
        self.server = None

        class Cold:
            def __init__(self):
                self.calls = 0

            def stream(self, _request):
                self.calls += 1
                raise AssertionError("cold open must not sample")

        cold_protocol = Cold()
        cold = self._open(cold_protocol, recall={"synthesis": True},
                          authorize=authorize, session_id=session_id)
        with self.assertRaises(ServiceError) as denied:
            cold.messages()
        self.assertEqual(denied.exception.code, "forbidden")
        with self.assertRaises(ServiceError) as denied:
            cold.read_tool_value(
                request_id="r2",
                conversation_id=cold.conversation["conversationId"],
                call_ref=recall["callRef"], field="evidence")
        self.assertEqual(denied.exception.code, "forbidden")
        self.assertEqual(cold_protocol.calls, 0)
        self.assertEqual(sampled["n"], sent)

    def test_relay_rechecks_every_candidate_and_skills_expand_only_preselected(self):
        messages = [
            {"index": 2, "role": "assistant", "content": "skill note",
             "responseRef": "producer", "createdAt": "t", "requestId": "r",
             "turnId": "t"},
            {"index": 4, "role": "tool", "content": "uncited-body",
             "callRef": "fetch-u", "name": "fetch", "createdAt": "t",
             "requestId": "r", "turnId": "t"},
            {"index": 8, "role": "tool", "content": '{"synthesis":"answered"}',
             "callRef": "recall-1", "name": "recall", "createdAt": "t",
             "requestId": "r", "turnId": "t"},
        ]
        records = {
            "call:fetch-u": {
                "callRef": "fetch-u", "name": "fetch",
                "rawArguments": '{"q":"uncited"}', "prepared": {"q": "uncited"},
                "status": "succeeded", "sources": ["vault-uncited"],
                "turnId": "t", "requestId": "r",
            },
            "call:recall-1": {
                "callRef": "recall-1", "name": "recall",
                "rawArguments": '{"query":"q"}', "prepared": {"query": "q"},
                "status": "succeeded", "sources": ["recall-marker"],
                "recallRequestRef": "aux", "turnId": "t", "requestId": "r",
            },
            "request:producer": {
                "purpose": "answer", "sources": ["skill:secret"],
                "owner": {"submissionId": "r1"},
            },
            "request:aux": {
                "purpose": "recall",
                "recallFor": {
                    "callRef": "recall-1", "answerRef": "producer", "query": "q",
                    "status": "matches", "next": None, "cap": 100,
                    "candidates": [
                        {"ref": "a", "messageId": "message:2", "role": "assistant",
                         "index": 2, "responseRef": "producer"},
                        {"ref": "u", "messageId": "message:4", "role": "tool",
                         "index": 4, "callRef": "fetch-u"},
                    ],
                },
            },
        }
        read = []
        sources = _material_sources(
            None, messages, records,
            read_candidate=lambda _message, call: read.append(call["callRef"])
            if call is not None else None)
        self.assertEqual(read, ["fetch-u"])
        self.assertIn("vault-uncited", sources)
        self.assertIn("skill:secret", sources)

        def deny(_message, call):
            if isinstance(call, dict) and call.get("callRef") == "fetch-u":
                raise ServiceError("conversation-forbidden")

        with self.assertRaises(ServiceError) as raised:
            _material_sources(None, messages, records, read_candidate=deny)
        self.assertEqual(raised.exception.code, "conversation-forbidden")

        request = {
            "model": "prov/text", "wireModel": "text", "maxOutputTokens": 20,
            "origin": "interactive-turn", "purpose": "answer",
            "owner": {"submissionId": "r1"},
            "messages": [{"role": "user", "content": "q"}],
            "sources": ["skill:secret", "skill:doc"], "frozenAt": "t",
        }

        class Snapshot:
            skill_snapshot = {"secret": "SKILLBODY_SECRET", "doc": "SKILLBODY_DOC"}

            def __init__(self, record):
                self.record = record

            def _input_record_of(self, _request_id):
                return self.record

        selected = outbound(Snapshot({"selection": {"knowledge": ["doc"]}}), request)
        self.assertFalse(any("SKILLBODY_SECRET" in message.get("content", "")
                             for message in selected["messages"]))
        self.assertTrue(any(message.get("content") == "skill:doc\nSKILLBODY_DOC"
                            for message in selected["messages"]))
        unlabeled = outbound(Snapshot({"selection": {}}), request)
        self.assertEqual(len(unlabeled["messages"]), len(request["messages"]))
        self.assertNotIn("summaryMaterialVersion", unlabeled)
        stamped = {**request, "summaryMaterialVersion": 1}
        stripped = outbound(Snapshot({"selection": {}}), stamped)
        self.assertNotIn("summaryMaterialVersion", stripped)
