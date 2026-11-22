"""Adopted-range recall: frozen declaration, lexical lookup, and current read."""

import asyncio
import copy
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ModelError, ServiceError, create_agent_server,
                           define_generation_channel, define_interactive_channel,
                           define_tool, define_workflow_channel)
from solaris_agent.core.execution.tree_quota import logical_model_calls
from solaris_agent.core.context.compaction import (HEADINGS, NOTE,
                                                   replacement_messages)
from solaris_agent.core.recall.recall import (RECALL_HINT, RECALL_PAGE_UNITS,
                                              RECALL_SPEC, recall_page,
                                              recall_query)
from solaris_agent.core.tool.read_artifact import SPEC as ARTIFACT_SPEC
from solaris_agent.llm import estimate_input_tokens
from solaris_agent.session.history import conversation_messages
from solaris_agent.session.history import snapshot as history_snapshot
from solaris_agent.session.recall import execute_recall

from .fakes import PRINCIPAL, PROVIDER

FETCH = {"type": "object", "properties": {"q": {"type": "string"}},
         "required": ["q"]}
SHORT_SUMMARY = "\n".join(f"{heading}\n无记录" for heading in HEADINGS)
FIRST = "初测耗时17秒"
CORRECTED = "更正耗时5秒"
REPLY = "a" * 12000
QUESTION = "u" * 6000


def _text(value):
    return {"text": value, "stop": "stop"}


def _call(name, args, call_id="provider-reused"):
    return {"text": "", "stop": "tools", "toolCalls": [
        {"id": call_id, "name": name, "arguments": json.dumps(args)}]}


def _summary(request) -> bool:
    return any(message.get("role") == "user"
               and isinstance(message.get("content"), str)
               and message["content"].startswith("Historical source only")
               for message in request["payload"]["messages"])


def _has_recall(request) -> bool:
    tools = request["payload"].get("tools") or []
    return any(tool.get("name") == "recall" for tool in tools)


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


class RecallHistoryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-recall-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.executed = []

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _open(self, protocol, *, context_tokens=6000, tools=True, sources=None,
              tool_text=None, authorize=None, session_id=None,
              max_output_tokens=None):
        if self.server is not None:
            raise AssertionError("close the previous server before reopening")
        self.executed = []

        def fetch(context):
            self.executed.append(context["callRef"])
            arguments = context["arguments"]
            if tool_text is not None:
                return tool_text(arguments)
            return "fetched"

        declared = [] if sources is None else list(sources)
        tool = define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH, sources=declared, execute=fetch,
                           to_model=lambda value: value)
        sampling = (None if max_output_tokens is None
                    else {"maxOutputTokens": max_output_tokens})
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat briefly.",
            sampling=sampling,
            tools=["fetch"] if tools else None)
        provider = {**PROVIDER, "models": [
            {**PROVIDER["models"][0], "contextTokens": context_tokens}]}
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[provider],
            registered_tools=[tool],
            authorize=authorize if authorize is not None else (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(
            channel="chat", session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    async def _reopen(self, protocol, session_id, **kwargs):
        await self.server.close()
        self.server = None
        return self._open(protocol, session_id=session_id, **kwargs)

    @staticmethod
    def _records(session):
        return session._journal.records

    def _requests(self, session):
        return {key[len("request:"):]: value
                for key, value in self._records(session).items()
                if key.startswith("request:")}

    def _compactions(self, session):
        return [value for key, value in self._records(session).items()
                if key.startswith("compaction:") and isinstance(value, dict)]

    def _tool_messages(self, session):
        return [message for message in session.messages(limit=200)["messages"]
                if message.get("role") == "tool"]

    def _recall_receipts(self, session):
        return [json.loads(message["content"])
                for message in self._tool_messages(session)
                if message.get("name") == "recall" and not message.get("isError")]

    def _failed(self, session, code):
        return [value for key, value in self._records(session).items()
                if key.startswith("call:") and isinstance(value, dict)
                and value.get("name") == "recall" and value.get("status") == "failed"
                and (value.get("error") or {}).get("code") == code]

    async def test_generation_refuses_recall_and_replacement_can_read(self):
        with self.assertRaises(ServiceError) as raised:
            define_generation_channel(
                name="gen", version="1", model="prov/text",
                instructions="Answer.", recall={"synthesis": False})
        self.assertEqual(raised.exception.code, "invalid-channel")
        kept = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            recall={"synthesis": False})
        self.assertEqual(kept.recall, {"synthesis": False})
        with self.assertRaises(ServiceError) as extra:
            define_interactive_channel(
                name="chat", version="1", model="prov/text", instructions="Chat.",
                recall={"synthesis": False, "extra": True})
        self.assertEqual(extra.exception.code, "invalid-channel")

        stage = {"value": "fetch"}

        def answer(request):
            if _has_recall(request):
                prior = next((message for message in reversed(request["payload"]["messages"])
                              if message.get("role") == "tool"), None)
                content = "" if prior is None else prior.get("content") or ""
                if '"evidence"' in content:
                    found = json.loads(content)
                    return _call("recall", {"ref": found["evidence"][0]["ref"],
                                            "offset": 0})
                if '"role"' in content:
                    return _text("done")
                return _call("recall", {"query": "耗时"})
            if _summary(request):
                return _text(SHORT_SUMMARY)
            if stage["value"] == "fetch":
                stage["value"] = "correct"
                return _call("fetch", {"q": "初测"}, "same-provider")
            if stage["value"] == "correct":
                stage["value"] = "stop"
                return _call("fetch", {"q": "更正"}, "same-provider")
            if stage["value"] == "stop":
                stage["value"] = "done"
                return _text(REPLY)
            return _text("done")

        session = self._open(Drive(answer), context_tokens=6000,
                             tool_text=lambda args: FIRST if args["q"] == "初测"
                             else CORRECTED)
        first = await (await session.submit(request_id="r1", content="q1")).wait()
        self.assertEqual(first["status"], "completed")
        self.assertEqual(len(self.executed), 2)
        stored = self._requests(session)
        original = next(iter(stored.values()))
        self.assertFalse(any(tool.get("name") == "recall"
                             for tool in original.get("tools") or []))
        second = await (await session.submit(request_id="r2", content=QUESTION)).wait()
        self.assertEqual(second["status"], "completed", second)
        await session.when_idle()
        spans = [span for span in self._compactions(session) if span.get("replacement")]
        self.assertEqual(len(spans), 1)
        span = spans[0]
        stored = self._requests(session)
        summary = stored[span["summary"]]
        self.assertNotIn("tools", summary)
        self.assertEqual(summary["purpose"], "summary")
        replacement = stored[span["replacement"]]
        names = [tool["name"] for tool in replacement["tools"]]
        self.assertIn("recall", names)
        self.assertIn("read_artifact", names)
        self.assertTrue(any(RECALL_HINT in message.get("content", "")
                            for message in replacement["messages"]))
        birth = session._journal.versions("request:" + span["source"])[0][1]
        self.assertFalse(any(tool.get("name") == "recall"
                             for tool in birth.get("tools") or []))
        pages = self._recall_receipts(session)
        found = next(page for page in pages if "evidence" in page)
        self.assertEqual(found["synthesis"], "off")
        self.assertIsNone(found["answer"])
        self.assertEqual(found["citations"], [])
        self.assertEqual([item["text"] for item in found["evidence"]],
                         ["耗时17秒", "耗时5秒"])
        self.assertEqual([item["role"] for item in found["evidence"]],
                         ["tool", "tool"])
        self.assertEqual([item["offset"] for item in found["evidence"]],
                         [len("初测".encode()), len("更正".encode())])
        precise = next(page for page in pages if "done" in page)
        self.assertEqual(precise["ref"], found["evidence"][0]["ref"])
        self.assertEqual(precise["offset"], 0)
        self.assertEqual(precise["text"], FIRST)
        self.assertTrue(precise["done"])
        self.assertEqual(len(self.executed), 2)
        self.assertEqual(self._failed(session, "recall-not-found"), [])

    async def test_recall_tools_keep_an_over_budget_summary_unadopted(self):
        observed = []
        for context_tokens in range(3000, 4000, 200):
            protocol = Drive(lambda request: _text(SHORT_SUMMARY)
                             if _summary(request) else _text("a" * 1800))
            session = self._open(protocol, context_tokens=context_tokens,
                                 tools=False, max_output_tokens=200)
            first = await (await session.submit(request_id="r1", content="q1")).wait()
            self.assertEqual(first["status"], "completed", first)
            await (await session.submit(request_id="r2", content="u" * 7500)).wait()
            spans = self._compactions(session)
            span = spans[0] if spans else None
            if span is not None:
                attempt = self._records(session).get("attempt:" + span["summary"] + ":1")
                if (isinstance(attempt, dict) and attempt.get("status") == "succeeded"
                        and isinstance(attempt.get("text"), str)):
                    originals = conversation_messages(session, history_snapshot(session))
                    rebuilt = replacement_messages(originals, span, attempt["text"])
                    hinted = [{**message, "content": message["content"] + "\n\n" + RECALL_HINT}
                              if message.get("content", "").startswith(NOTE[:4])
                              else message for message in rebuilt]
                    summary = self._requests(session)[span["summary"]]
                    allowance = (summary["contextBudget"]["contextTokens"]
                                 - summary["maxOutputTokens"])
                    observed.append({
                        "contextTokens": context_tokens,
                        "adopted": "replacement" in span,
                        "summaryTokens": summary["contextBudget"]["estimatedInputTokens"],
                        "without": estimate_input_tokens(
                            {"messages": rebuilt, "maxOutputTokens": 200}),
                        "withTools": estimate_input_tokens({
                            "messages": hinted, "maxOutputTokens": 200,
                            "tools": [RECALL_SPEC, ARTIFACT_SPEC]}),
                        "allowance": allowance,
                    })
            await self.server.close()
            self.server = None
        crossing = next((item for item in observed
                         if not item["adopted"]
                         and item["summaryTokens"] < item["allowance"]
                         and item["without"] < item["allowance"]
                         and item["withTools"] >= item["allowance"]), None)
        self.assertIsNotNone(crossing, observed)

    async def test_duplicate_provider_id_and_conversation_id_are_not_aliases(self):
        stage = {"value": "first"}

        def answer(request):
            if _has_recall(request):
                tried = sum(1 for message in request["payload"]["messages"]
                            if message.get("role") == "assistant"
                            for call in message.get("toolCalls") or []
                            if call.get("name") == "recall")
                if tried == 0:
                    return _call("recall", {"ref": "same-provider"})
                if tried == 1:
                    # The main conversation id is not a precise alias. Python
                    # ids are generated, so the literal still must miss.
                    return _call("recall", {"ref": "main"})
                return _text("done")
            if _summary(request):
                return _text(SHORT_SUMMARY)
            if stage["value"] == "first":
                stage["value"] = "second"
                return _call("fetch", {"q": "one"}, "same-provider")
            if stage["value"] == "second":
                stage["value"] = "stop"
                return _call("fetch", {"q": "two"}, "same-provider")
            if stage["value"] == "stop":
                stage["value"] = "done"
                return _text(REPLY)
            return _text("done")

        session = self._open(Drive(answer), tool_text=lambda _args: "body")
        self.assertEqual((await (await session.submit(
            request_id="r1", content="q1")).wait())["status"], "completed")
        outcome = await (await session.submit(
            request_id="r2", content=QUESTION)).wait()
        self.assertEqual(outcome["status"], "completed", outcome)
        misses = self._failed(session, "recall-not-found")
        self.assertEqual(len(misses), 2)
        self.assertTrue(all((call.get("error") or {}).get("details", {}).get("hint")
                            == "按问题检索已压缩历史" for call in misses))
        self.assertEqual(self._recall_receipts(session), [])

    async def test_revoking_one_resource_fails_the_whole_query(self):
        secret = "机密正文不可泄露"
        for decision in (False, None):
            deny = {"value": False}

            def answer(request):
                prior = next((message.get("content") or ""
                              for message in reversed(request["payload"]["messages"])
                              if message.get("role") == "tool"), "")
                if "forbidden" in prior or "authorization-unavailable" in prior:
                    return _text("done")
                if _has_recall(request):
                    deny["value"] = True
                    return _call("recall", {"query": "机密"})
                if _summary(request):
                    return _text(SHORT_SUMMARY)
                if not any(message.get("role") == "tool"
                           for message in request["payload"]["messages"]):
                    return _call("fetch", {"q": "secret"})
                if not any(message.get("role") == "assistant"
                           and message.get("content") == REPLY
                           for message in request["payload"]["messages"]):
                    return _text(REPLY)
                return _text("done")

            def authorize(access):
                if (not deny["value"] or access.get("action") != "read"
                        or (access.get("tool") or {}).get("name") != "fetch"):
                    return True
                arguments = (access.get("tool") or {}).get("arguments") or {}
                if arguments.get("q") != "secret":
                    return True
                return decision

            if self.server is not None:
                await self.server.close()
                self.server = None
            session = self._open(Drive(answer), sources=["vault"],
                                 tool_text=lambda _args: secret, authorize=authorize)
            self.assertEqual((await (await session.submit(
                request_id="r1", content="q1")).wait())["status"], "completed")
            outcome = await (await session.submit(
                request_id="r2", content=QUESTION)).wait()
            deny["value"] = False
            facts = [(key, value) for key, value in self._records(session).items()
                     if key.startswith("call:") and isinstance(value, dict)
                     and value.get("name") == "recall"]
            self.assertNotIn(secret, json.dumps(facts, ensure_ascii=False))
            self.assertEqual(self._recall_receipts(session), [])
            if decision is False:
                self.assertEqual(outcome["status"], "failed", outcome)
                self.assertEqual(outcome["code"], "forbidden")
            else:
                self.assertEqual(outcome["status"], "blocked", outcome)
                self.assertEqual(outcome["code"], "authorization-unavailable")

    async def test_mixed_batch_keeps_declaration_order(self):
        mixed = {"value": False}

        def answer(request):
            prior = next((message.get("content") or ""
                          for message in reversed(request["payload"]["messages"])
                          if message.get("role") == "tool"), "")
            if "after" in prior:
                return _text("done")
            if _has_recall(request):
                mixed["value"] = True
                return {"text": "", "stop": "tools", "toolCalls": [
                    {"id": "recall-1", "name": "recall",
                     "arguments": json.dumps({"query": "耗时"})},
                    {"id": "fetch-after", "name": "fetch",
                     "arguments": json.dumps({"q": "after"})},
                ]}
            if _summary(request):
                return _text(SHORT_SUMMARY)
            roles = request["payload"]["messages"]
            if not any(message.get("role") == "tool" for message in roles):
                return _call("fetch", {"q": "初测"})
            if not any(message.get("role") == "tool" and message.get("content") == CORRECTED
                       for message in roles):
                return _call("fetch", {"q": "更正"})
            if not any(message.get("role") == "assistant" and message.get("content") == REPLY
                       for message in roles):
                return _text(REPLY)
            return _text("done")

        def body(args):
            if args["q"] == "初测":
                return FIRST
            if args["q"] == "更正":
                return CORRECTED
            return "after"

        session = self._open(Drive(answer), tool_text=body)
        self.assertEqual((await (await session.submit(
            request_id="r1", content="q1")).wait())["status"], "completed")
        outcome = await (await session.submit(request_id="r2", content=QUESTION)).wait()
        self.assertEqual(outcome["status"], "completed", outcome)
        self.assertTrue(mixed["value"])
        names = [message.get("name") for message in self._tool_messages(session)]
        recall_at = max(index for index, name in enumerate(names) if name == "recall")
        self.assertEqual(names[recall_at + 1], "fetch")
        self.assertEqual(len(self.executed), 3)

    async def test_two_recall_searches_keep_declaration_order(self):
        def answer(request):
            recall_count = sum(1 for message in request["payload"]["messages"]
                               if message.get("role") == "tool"
                               and '"evidence"' in (message.get("content") or ""))
            if recall_count >= 2:
                return _text("done")
            if _has_recall(request):
                return {"text": "", "stop": "tools", "toolCalls": [
                    {"id": "first-search", "name": "recall",
                     "arguments": json.dumps({"query": "初测"})},
                    {"id": "second-search", "name": "recall",
                     "arguments": json.dumps({"query": "更正"})},
                ]}
            if _summary(request):
                return _text(SHORT_SUMMARY)
            roles = request["payload"]["messages"]
            if not any(message.get("role") == "tool" for message in roles):
                return _call("fetch", {"q": "初测"})
            if not any(message.get("content") == CORRECTED for message in roles):
                return _call("fetch", {"q": "更正"})
            if not any(message.get("role") == "assistant" and message.get("content") == REPLY
                       for message in roles):
                return _text(REPLY)
            return _text("done")

        session = self._open(
            Drive(answer),
            tool_text=lambda args: FIRST if args["q"] == "初测" else CORRECTED)
        self.assertEqual((await (await session.submit(
            request_id="r1", content="q1")).wait())["status"], "completed")
        outcome = await (await session.submit(request_id="r2", content=QUESTION)).wait()
        self.assertEqual(outcome["status"], "completed", outcome)
        found = self._recall_receipts(session)
        self.assertEqual(len(found), 2)
        self.assertTrue(found[0]["evidence"][0]["text"].startswith("初测"))
        self.assertTrue(found[1]["evidence"][0]["text"].startswith("更正"))
        self.assertEqual(len(self.executed), 2)

    async def test_escape_dense_page_stays_within_4096_and_concatenates(self):
        body = '"' * 3000 + "中文"
        stage = {"value": "fetch"}

        def answer(request):
            if _has_recall(request):
                return _text("done")
            if _summary(request):
                return _text(SHORT_SUMMARY)
            if stage["value"] == "fetch":
                stage["value"] = "reply"
                return _call("fetch", {"q": "quoted"})
            if stage["value"] == "reply":
                stage["value"] = "done"
                return _text("logged")
            return _text("done")

        session = self._open(Drive(answer), context_tokens=7000,
                             tool_text=lambda _args: body)
        self.assertEqual((await (await session.submit(
            request_id="r1", content="q1")).wait())["status"], "completed")
        outcome = await (await session.submit(
            request_id="r2", content="u" * 15000)).wait()
        self.assertEqual(outcome["status"], "completed", outcome)
        span = next(item for item in self._compactions(session) if item.get("replacement"))
        record = self._requests(session)[span["replacement"]]
        found = json.loads(execute_recall(
            session, {"query": "中文"}, span["replacement"], record))
        self.assertGreater(len(found["evidence"]), 0)
        offset = 0
        restored = ""
        pages = 0
        done = False
        while not done and pages < 8:
            content = execute_recall(
                session, {"ref": found["evidence"][0]["ref"], "offset": offset,
                          "limit": 4096},
                span["replacement"], record)
            self.assertLessEqual(len(content.encode()), 4096)
            page = json.loads(content)
            self.assertEqual(page["offset"], offset)
            self.assertTrue(page["done"] or page["nextOffset"] > offset)
            restored += page["text"]
            offset = page["nextOffset"]
            done = page["done"]
            pages += 1
        self.assertGreaterEqual(pages, 2)
        self.assertTrue(done)
        self.assertEqual(restored, body)

    def test_partial_next_reaches_the_129th_unit(self):
        units = [{
            "items": [{
                "ref": f"r{index}", "messageId": f"message:{index}", "role": "tool",
                "index": index,
                "text": "唯一证据ALPHA129" if index == 0 else f"noise-{index}",
                "providerIds": [], "message": {},
            }],
        } for index in range(RECALL_PAGE_UNITS + 1)]
        seen = {"count": -1}

        def authorize(items):
            seen["count"] = len(items)

        _result, content = recall_query(units, "ALPHA129", "scope", None, 4096, authorize)
        page = json.loads(content)
        self.assertEqual(seen["count"], RECALL_PAGE_UNITS)
        self.assertEqual(page["status"], "partial")
        self.assertEqual(page["evidence"], [])
        self.assertEqual(page["next"]["query"], "ALPHA129")
        _again, continued = recall_query(
            units, page["next"]["query"], "scope", page["next"]["cursor"], 4096,
            lambda _items: None)
        second = json.loads(continued)
        self.assertEqual(second["status"], "matches")
        self.assertEqual(second["evidence"][0]["text"], "ALPHA129")
        self.assertEqual(second["evidence"][0]["offset"], len("唯一证据".encode()))
        self.assertIsNone(second["next"])
        with self.assertRaises(ServiceError) as raised:
            recall_query(units, "其他问题", "scope", page["next"]["cursor"], 4096,
                         lambda _items: None)
        self.assertEqual(raised.exception.code, "recall-not-found")

    def test_precise_pages_shrink_on_a_code_point_and_restore_text(self):
        text = '"' * 3000 + "中文"
        item = {"ref": "r", "messageId": "message:1", "role": "tool", "index": 1,
                "text": text, "providerIds": [], "message": {}}
        offset = 0
        restored = ""
        while True:
            _page, content = recall_page(item, offset, 4096, 4096)
            self.assertLessEqual(len(content.encode()), 4096)
            page = json.loads(content)
            self.assertEqual(page["offset"], offset)
            restored += page["text"]
            self.assertTrue(page["done"] or page["nextOffset"] > offset)
            offset = page["nextOffset"]
            if page["done"]:
                break
        self.assertEqual(restored, text)

    async def test_cold_reopen_keeps_the_ref_and_the_next_adoption_rejects_it(self):
        held = {"ref": ""}

        def answer(request):
            prior = next((message.get("content") or ""
                          for message in reversed(request["payload"]["messages"])
                          if message.get("role") == "tool"
                          and '"done"' in (message.get("content") or "")
                          and '"evidence"' not in (message.get("content") or "")), None)
            if prior is not None:
                held["ref"] = json.loads(prior)["ref"]
                return _text("done")
            if _has_recall(request):
                found = next((message.get("content")
                              for message in reversed(request["payload"]["messages"])
                              if message.get("role") == "tool"
                              and '"evidence"' in (message.get("content") or "")), None)
                if found is None:
                    return _call("recall", {"query": "耗时"})
                evidence = json.loads(found)["evidence"][0]
                return _call("recall", {"ref": evidence["ref"], "offset": 0})
            if _summary(request):
                return _text(SHORT_SUMMARY)
            if not any(message.get("role") == "tool"
                       for message in request["payload"]["messages"]):
                return _call("fetch", {"q": "初测"})
            if not any(message.get("content") == REPLY
                       for message in request["payload"]["messages"]):
                return _text(REPLY)
            return _text("done")

        session = self._open(Drive(answer), tool_text=lambda _args: FIRST)
        self.assertEqual((await (await session.submit(
            request_id="r1", content="q1")).wait())["status"], "completed")
        self.assertEqual((await (await session.submit(
            request_id="r2", content=QUESTION)).wait())["status"], "completed")
        self.assertTrue(held["ref"])
        session_id = session.session_id
        mode = {"value": "read"}
        step = {"value": 0}
        replied = {"value": False}

        def cold_answer(request):
            if _summary(request):
                return _text(SHORT_SUMMARY)
            if not _has_recall(request):
                return _text("again")
            latest = next((message.get("content") or ""
                           for message in reversed(request["payload"]["messages"])
                           if message.get("role") == "tool"), "")
            if mode["value"] == "read":
                if step["value"] == 0:
                    step["value"] = 1
                    return _call("recall", {"ref": held["ref"], "offset": 0})
                return _text("stable")
            # A large assistant body is what the next adoption can drop.
            # User text is retained verbatim, so it cannot create the gap.
            # The replacement no longer contains that body, so this is counted
            # once instead of being detected from the payload.
            if not replied["value"]:
                replied["value"] = True
                return _text(REPLY)
            if "recall-not-found" in latest:
                return _call("recall", {"query": "耗时"})
            if step["value"] == 1:
                step["value"] = 2
                return _call("recall", {"ref": held["ref"], "offset": 0})
            return _text("done")

        # The reopened window has to hold a summary of the retained user
        # text plus one new assistant body, while that body still makes the
        # uncompacted request miss its budget.
        cold = await self._reopen(Drive(cold_answer), session_id,
                                  context_tokens=9000,
                                  tool_text=lambda _args: FIRST)
        reread = await (await cold.submit(request_id="r3", content="ping")).wait()
        self.assertEqual(reread["status"], "completed", reread)
        page = self._recall_receipts(cold)[-1]
        self.assertEqual(page["text"], FIRST)
        self.assertEqual(page["ref"], held["ref"])
        mode["value"] = "reject"
        grown = await (await cold.submit(request_id="r4", content="again")).wait()
        self.assertEqual(grown["status"], "completed", grown)
        rolled = await (await cold.submit(
            request_id="r5", content="v" * 8000)).wait()
        self.assertEqual(rolled["status"], "completed", rolled)
        self.assertGreaterEqual(len(self._compactions(cold)), 2)
        self.assertGreaterEqual(len(self._failed(cold, "recall-not-found")), 1)
        refreshed = [item for item in self._recall_receipts(cold) if "evidence" in item]
        self.assertTrue(any(piece["text"].find("耗时") >= 0 and piece["ref"] != held["ref"]
                            for piece in refreshed[-1]["evidence"]))

    async def test_rebuilt_session_rejects_the_old_ref(self):
        held = {"ref": ""}

        def answer(request):
            if _has_recall(request):
                found = next((message.get("content")
                              for message in reversed(request["payload"]["messages"])
                              if message.get("role") == "tool"
                              and '"evidence"' in (message.get("content") or "")), None)
                if found is None:
                    return _call("recall", {"query": "耗时"})
                held["ref"] = json.loads(found)["evidence"][0]["ref"]
                return _text("noted")
            if _summary(request):
                return _text(SHORT_SUMMARY)
            if not any(message.get("role") == "tool"
                       for message in request["payload"]["messages"]):
                return _call("fetch", {"q": "初测"})
            if not any(message.get("content") == REPLY
                       for message in request["payload"]["messages"]):
                return _text(REPLY)
            return _text("done")

        session = self._open(Drive(answer), tool_text=lambda _args: FIRST)
        session_id = session.session_id
        self.assertEqual((await (await session.submit(
            request_id="r1", content="q1")).wait())["status"], "completed")
        self.assertEqual((await (await session.submit(
            request_id="r2", content=QUESTION)).wait())["status"], "completed")
        self.assertTrue(held["ref"])
        await session.when_idle()
        self.server.delete_session(channel="chat", session_id=session_id)
        await self.server.close()
        self.server = None
        step = {"value": 0}

        def rebuilt(request):
            if _summary(request):
                return _text(SHORT_SUMMARY)
            if _has_recall(request):
                latest = next((message.get("content") or ""
                               for message in reversed(request["payload"]["messages"])
                               if message.get("role") == "tool"), "")
                if step["value"] == 0:
                    step["value"] = 1
                    return _call("recall", {"ref": held["ref"]})
                if "recall-not-found" in latest:
                    return _call("recall", {"query": "耗时"})
                return _text("done")
            if not any(message.get("role") == "tool"
                       for message in request["payload"]["messages"]):
                return _call("fetch", {"q": "初测"})
            if not any(message.get("content") == REPLY
                       for message in request["payload"]["messages"]):
                return _text(REPLY)
            return _text("done")

        again = self._open(Drive(rebuilt), session_id=session_id,
                           tool_text=lambda _args: FIRST)
        self.assertEqual((await (await again.submit(
            request_id="r1", content="q1")).wait())["status"], "completed")
        outcome = await (await again.submit(request_id="r2", content=QUESTION)).wait()
        self.assertEqual(outcome["status"], "completed", outcome)
        self.assertGreaterEqual(len(self._failed(again, "recall-not-found")), 1)
        found = [item for item in self._recall_receipts(again) if "evidence" in item]
        self.assertTrue(any(piece["ref"] != held["ref"] and "耗时" in piece["text"]
                            for page in found for piece in page["evidence"]))

    async def test_forked_branch_cannot_reuse_the_other_branch_ref(self):
        held = {"ref": ""}
        on_branch = {"value": False}
        step = {"value": 0}

        def answer(request):
            prior = next((message.get("content") or ""
                          for message in reversed(request["payload"]["messages"])
                          if message.get("role") == "tool"), "")
            if _summary(request):
                return _text(SHORT_SUMMARY)
            if _has_recall(request):
                if on_branch["value"]:
                    if step["value"] == 0:
                        step["value"] = 1
                        return _call("recall", {"ref": held["ref"]})
                    if "recall-not-found" in prior:
                        return _call("recall", {"query": "耗时"})
                    return _text("found")
                if '"evidence"' in prior and held["ref"] == "":
                    held["ref"] = json.loads(prior)["evidence"][0]["ref"]
                    return _text("noted")
                if (held["ref"] and "recall-not-found" not in prior
                        and '"evidence"' not in prior):
                    return _call("recall", {"ref": held["ref"]})
                if "recall-not-found" in prior:
                    return _call("recall", {"query": "耗时"})
                if '"evidence"' in prior:
                    return _text("found")
                return _call("recall", {"query": "耗时"})
            if not any(message.get("role") == "tool"
                       for message in request["payload"]["messages"]):
                return _call("fetch", {"q": "初测"})
            if not any(message.get("content") == REPLY
                       for message in request["payload"]["messages"]):
                return _text(REPLY)
            return _text("done")

        session = self._open(Drive(answer), tool_text=lambda _args: FIRST)
        self.assertEqual((await (await session.submit(
            request_id="r1", content="q1")).wait())["status"], "completed")
        self.assertEqual((await (await session.submit(
            request_id="r2", content=QUESTION)).wait())["status"], "completed")
        self.assertTrue(held["ref"])
        await session.when_idle()
        points = session.safe_points()
        self.assertIsNotNone(points["branch"])
        self.assertGreater(len(points["items"]), 0)
        forked = session.rewind(operation_id="fork-recall",
                                point_id=points["items"][-1]["pointId"],
                                expected_head=points["branch"])
        on_branch["value"] = True
        branched = await (await session.submit(
            request_id="b1", content="on-branch",
            branch_id=forked["branch"]["branchId"])).wait()
        self.assertEqual(branched["status"], "completed", branched)
        self.assertGreater(len(self._failed(session, "recall-not-found")), 0)
        found = [item for item in self._recall_receipts(session) if "evidence" in item]
        self.assertTrue(any(piece["text"].find("耗时") >= 0 and piece["ref"] != held["ref"]
                            for page in found for piece in page["evidence"]))


def _synthesis(request) -> bool:
    messages = request["payload"]["messages"]
    content = messages[0].get("content") if messages else ""
    return (isinstance(content, str)
            and content.startswith("You synthesize answers"))


def _candidates(request) -> list:
    content = request["payload"]["messages"][1]["content"]
    return json.loads(content[content.index("{"):])["candidates"]


def _recall_group(session, request_id):
    return next((row for row in session.usage(request_id=request_id)["byPurpose"]
                 if row["purpose"] == "recall"), None)


class Events:
    """Protocol double that yields the events one script returns."""

    def __init__(self, script):
        self.requests = []
        self.script = script

    def stream(self, request):
        self.requests.append(copy.deepcopy(request))
        return self._stream(request)

    async def _stream(self, request):
        outcome = self.script(request)
        if hasattr(outcome, "__aiter__"):
            async for event in outcome:
                yield event
            return
        for event in outcome:
            yield event


class SynthesisRecallTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-recall-synth-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self._copies = []

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        for directory in self._copies:
            shutil.rmtree(directory, ignore_errors=True)
        self._temp.cleanup()

    def _open(self, protocol, *, recall=True, authorize=None, tools=True,
              context_tokens=6000, session_id=None, data_dir=None,
              provider=None, sources=None):
        if self.server is not None:
            raise AssertionError("close the previous server before reopening")
        declared = [] if sources is None else list(sources)

        def fetch(context):
            arguments = context["arguments"]
            return FIRST if arguments.get("q") in ("初测", "cited") else CORRECTED

        tool = define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH, sources=declared, execute=fetch,
                           to_model=lambda value: value)
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat briefly.",
            tools=["fetch"] if tools else None,
            recall={"synthesis": True} if recall else {"synthesis": False})
        catalog = {**PROVIDER, "models": [
            {**PROVIDER["models"][0], "contextTokens": context_tokens}]}
        self.server = create_agent_server(
            data_dir=data_dir or self.data_dir, channels=[channel],
            providers=[provider or catalog], registered_tools=[tool],
            authorize=authorize if authorize is not None else (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(
            channel="chat", session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    def _cold_copy(self, session) -> Path:
        directory = Path(tempfile.mkdtemp(prefix="solaris-recall-cold-"))
        self._copies.append(directory)
        source = (self.data_dir / session.channel.name
                  / (session.session_id + ".jsonl"))
        target = directory / session.channel.name / source.name
        target.parent.mkdir(parents=True)
        target.write_bytes(source.read_bytes())
        artifacts = source.with_name(source.stem + ".artifacts")
        if artifacts.is_dir():
            shutil.copytree(artifacts, target.with_name(target.stem + ".artifacts"))
        return directory

    def _recall_requests(self, session):
        return {key[len("request:"):]: value
                for key, value in session._journal.records.items()
                if key.startswith("request:") and isinstance(value, dict)
                and value.get("purpose") == "recall"}

    async def _compacted(self, protocol, **kwargs):
        session = self._open(protocol, **kwargs)
        first = await (await session.submit(request_id="r1", content="q1")).wait()
        self.assertEqual(first["status"], "completed", first)
        return session

    async def test_answered_and_ambiguous_keep_one_attempt(self):
        mode = {"value": "answered"}

        def script(request):
            if _synthesis(request):
                cited = _candidates(request)[0]["ref"]
                status = mode["value"]
                return [{"type": "result", "stop": "stop",
                         "text": json.dumps({"status": status, "answer": "17秒",
                                             "citations": [cited]}),
                         "usage": {"input": 40, "output": 8},
                         "finalFields": ["input", "output"]}]
            if _summary(request):
                return [{"type": "result", **_text(SHORT_SUMMARY)}]
            if _has_recall(request):
                prior = next((message for message in reversed(
                    request["payload"]["messages"])
                    if message.get("role") == "tool"
                    and '"synthesis"' in (message.get("content") or "")), None)
                if prior is None:
                    return [{"type": "result", **_call("recall", {"query": "耗时"})}]
                return [{"type": "result", **_text("done")}]
            if not any(message.get("role") == "tool"
                       for message in request["payload"]["messages"]):
                return [{"type": "result", **_call("fetch", {"q": "初测"}, "p1")}]
            return [{"type": "result", **_text(REPLY)}]

        for status in ("answered", "ambiguous"):
            if self.server is not None:
                await self.server.close()
                self.server = None
            mode["value"] = status
            protocol = Events(script)
            session = await self._compacted(protocol)
            second = await (await session.submit(
                request_id="r2", content=QUESTION)).wait()
            self.assertEqual(second["status"], "completed", second)
            self.assertEqual(sum(_synthesis(item) for item in protocol.requests), 1)
            receipt = next(page for page in self._receipts(session)
                           if page.get("synthesis") == status)
            self.assertEqual(receipt["answer"], "17秒")
            self.assertEqual(len(receipt["citations"]), 1)
            self.assertIn("耗时17秒", receipt["evidence"][0]["text"])
            group = _recall_group(session, "r2")
            self.assertIsNotNone(group)
            self.assertEqual(group["usage"]["attempts"], 1)
            self.assertEqual(group["usage"]["tokens"]["input"]["observed"], 40)
            sent = next(item for item in protocol.requests if _synthesis(item))
            self.assertNotIn("recallFor", sent["payload"])
            self.assertIsNone(sent["payload"].get("tools"))

    def _receipts(self, session):
        return [json.loads(message["content"])
                for message in session.messages(limit=200)["messages"]
                if message.get("role") == "tool" and message.get("name") == "recall"
                and not message.get("isError")]

    async def test_exact_read_and_zero_hit_spend_nothing(self):
        stage = {"value": "idle"}
        sampled = {"n": 0}

        def script(request):
            if _synthesis(request):
                if stage["value"] != "hit":
                    sampled["n"] += 1
                return [{"type": "result", "stop": "stop", "text": json.dumps(
                    {"status": "answered", "answer": "17秒",
                     "citations": [_candidates(request)[0]["ref"]]})}]
            if _summary(request):
                return [{"type": "result", **_text(SHORT_SUMMARY)}]
            if _has_recall(request):
                prior = next((message for message in reversed(
                    request["payload"]["messages"])
                    if message.get("role") == "tool"), None)
                content = "" if prior is None else prior.get("content") or ""
                if stage["value"] == "idle":
                    return [{"type": "result", **_text("done")}]
                if stage["value"] == "query":
                    stage["value"] = "missed"
                    return [{"type": "result", **_call("recall", {"query": "没有此词"})}]
                if stage["value"] == "missed":
                    stage["value"] = "hit"
                    return [{"type": "result", **_call("recall", {"query": "耗时"})}]
                if stage["value"] == "hit" and '"evidence"' in content:
                    found = json.loads(content)
                    stage["value"] = "done"
                    return [{"type": "result", **_call(
                        "recall", {"ref": found["evidence"][0]["ref"], "offset": 0})}]
                return [{"type": "result", **_text("done")}]
            if not any(message.get("role") == "tool"
                       for message in request["payload"]["messages"]):
                return [{"type": "result", **_call("fetch", {"q": "初测"}, "p1")}]
            return [{"type": "result", **_text(REPLY)}]

        session = await self._compacted(Events(script))
        stage["value"] = "query"
        second = await (await session.submit(
            request_id="r2", content=QUESTION)).wait()
        self.assertEqual(second["status"], "completed", second)
        receipts = self._receipts(session)
        self.assertTrue(any(page.get("synthesis") == "skipped" and page["evidence"] == []
                            for page in receipts))
        self.assertTrue(any(page.get("offset") == 0 and "耗时17秒" in page.get("text", "")
                            for page in receipts))
        self.assertEqual(sampled["n"], 0)
        self.assertEqual(len(self._recall_requests(session)), 1)

    async def test_invalid_output_and_model_error_are_unavailable_once(self):
        modes = ("fabricated", "duplicate", "tool-call", "truncated",
                 "oversized", "model-error")
        for mode in modes:
            if self.server is not None:
                await self.server.close()
                self.server = None
            seen = {"n": 0}

            def script(request, mode=mode):
                if _synthesis(request):
                    seen["n"] += 1
                    cited = _candidates(request)[0]["ref"]
                    usage = {"type": "usage", "usage": {"input": 55, "output": 11},
                             "finalFields": ["input", "output"]}
                    if mode == "model-error":

                        async def fail():
                            yield usage
                            raise ModelError("upstream-error")

                        return fail()
                    if mode == "fabricated":
                        body = {"status": "answered", "answer": "bad",
                                "citations": ["forged-ref"]}
                    elif mode == "duplicate":
                        body = {"status": "answered", "answer": "dup",
                                "citations": [cited, cited]}
                    elif mode == "tool-call":
                        return [usage, {"type": "result", "text": "", "stop": "tools",
                                        "toolCalls": [{"id": "t1", "name": "fetch",
                                                       "arguments": '{"q":"x"}'}]}]
                    elif mode == "truncated":
                        body = {"status": "answered", "answer": "cut",
                                "citations": [cited]}
                        return [usage, {"type": "result", "text": json.dumps(body),
                                        "stop": "length"}]
                    else:
                        body = {"status": "answered", "answer": "x" * 4500,
                                "citations": [cited]}
                    return [usage, {"type": "result", "text": json.dumps(body),
                                    "stop": "stop"}]
                if _summary(request):
                    return [{"type": "result", **_text(SHORT_SUMMARY)}]
                if _has_recall(request):
                    prior = next((message for message in reversed(
                        request["payload"]["messages"])
                        if message.get("role") == "tool"
                        and '"synthesis"' in (message.get("content") or "")), None)
                    if prior is None:
                        return [{"type": "result", **_call("recall", {"query": "耗时"})}]
                    return [{"type": "result", **_text("handled")}]
                if not any(message.get("role") == "tool"
                           for message in request["payload"]["messages"]):
                    return [{"type": "result", **_call("fetch", {"q": "初测"}, "p1")}]
                return [{"type": "result", **_text(REPLY)}]

            protocol = Events(script)
            session = await self._compacted(protocol)
            second = await (await session.submit(
                request_id="r2", content=QUESTION)).wait()
            self.assertEqual(second["status"], "completed", second)
            self.assertEqual(seen["n"], 1, mode)
            receipt = self._receipts(session)[0]
            self.assertEqual(receipt["synthesis"], "unavailable", mode)
            self.assertIsNone(receipt["answer"], mode)
            self.assertEqual(receipt["citations"], [], mode)
            self.assertIn("耗时17秒", receipt["evidence"][0]["text"])
            group = _recall_group(session, "r2")
            self.assertEqual(group["usage"]["attempts"], 1, mode)
            self.assertEqual(group["usage"]["tokens"]["input"]["observed"], 55, mode)
            self.assertEqual(len(self._recall_requests(session)), 1, mode)

    async def test_stop_rejects_the_late_result_and_keeps_prior_usage(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def synth():
            yield {"type": "usage", "usage": {"input": 80, "cacheRead": 30},
                   "finalFields": ["input", "cacheRead"]}
            yield {"type": "usage", "usage": {"output": 5}}
            started.set()
            await release.wait()
            yield {"type": "usage", "usage": {"input": 999, "output": 999},
                   "finalFields": ["input", "output"]}
            yield {"type": "result", "text": json.dumps(
                {"status": "answered", "answer": "late", "citations": ["x"]}),
                   "stop": "stop"}

        def script(request):
            if _synthesis(request):
                return synth()
            if _summary(request):
                return [{"type": "result", **_text(SHORT_SUMMARY)}]
            if _has_recall(request):
                return [{"type": "result", **_call("recall", {"query": "耗时"})}]
            if not any(message.get("role") == "tool"
                       for message in request["payload"]["messages"]):
                return [{"type": "result", **_call("fetch", {"q": "初测"}, "p1")}]
            return [{"type": "result", **_text(REPLY)}]

        session = await self._compacted(Events(script))
        second = await session.submit(request_id="r2", content=QUESTION)
        await asyncio.wait_for(started.wait(), 2)
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual((await second.wait())["status"], "cancelled")
        path = session._journal.path
        frozen = path.read_bytes()
        release.set()
        await asyncio.sleep(0)
        self.assertEqual(path.read_bytes(), frozen)
        self.assertEqual(self._receipts(session), [])
        attempt = next(value for key, value in session._journal.records.items()
                       if key.startswith("attempt:") and isinstance(value, dict)
                       and session._journal.records.get(
                           "request:" + key.split(":")[1], {}).get("purpose")
                       == "recall")
        self.assertEqual(attempt["status"], "failed")
        self.assertEqual(attempt["error"]["code"], "stop-unknown")
        self.assertEqual(attempt["usage"],
                         {"input": 80, "cacheRead": 30, "output": 5})
        group = _recall_group(session, "r2")
        self.assertEqual(group["usage"]["attempts"], 1)
        self.assertEqual(group["usage"]["tokens"]["input"]["observed"], 80)
        self.assertEqual(group["usage"]["tokens"]["output"]["observed"], 5)
        self.assertIsNone(group["usage"]["tokens"]["total"])

    async def test_budget_for_only_the_next_answer_skips(self):
        # Two long replies compact the investigation. The shared ceiling is
        # one above the calls already frozen when recall runs, so synthesis
        # must skip and leave that slot for the answer that calls end.
        sampled = {"n": 0}
        round_n = {"n": 0}
        seen = {}

        def script(request):
            if _synthesis(request):
                sampled["n"] += 1
                return [{"type": "result", **_text("unused")}]
            if _summary(request):
                return [{"type": "result", **_text(SHORT_SUMMARY)}]
            if _has_recall(request):
                prior = next((message for message in reversed(
                    request["payload"]["messages"])
                    if message.get("role") == "tool"
                    and '"synthesis"' in (message.get("content") or "")), None)
                if prior is None:
                    return [{"type": "result", **_call("recall", {"query": "耗时"})}]
                seen["page"] = json.loads(prior["content"])
                return [{"type": "result", **_call(
                    "end", {"answer": "completed-after-skip"}, "e1")}]
            round_n["n"] += 1
            if round_n["n"] == 1:
                return [{"type": "result", **_call("fetch", {"q": "初测"}, "f1")}]
            return [{"type": "result", **_text(REPLY)}]

        from solaris_agent.core.execution.tree_quota import logical_model_calls

        configurations = {"probe": {
            "model": "prov/text", "instructions": "Probe.",
            "tools": ["fetch"],
            "end": {"type": "object", "properties": {"answer": {"type": "string"}},
                    "required": ["answer"]},
        }}

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "start"))

        protocol = Events(script)
        channel = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": configurations},
            initial=lambda content: {"question": content}, advance=advance,
            limits={"maxModelCalls": 10, "maxToolCalls": 10},
            recall={"synthesis": True},
            configuration={"limits": {
                "maxModelCalls": {"min": 1, "max": 10},
                "maxToolCalls": {"min": 1, "max": 10}}})
        tool = define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH, execute=lambda context: FIRST,
                           to_model=lambda value: value)
        catalog = {**PROVIDER, "models": [
            {**PROVIDER["models"][0], "contextTokens": 6000}]}
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[catalog],
            registered_tools=[tool], authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        session = self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        branch = session._journal.records["current"]["branchId"]
        session.configure({"limits": {"maxModelCalls": 6, "maxToolCalls": 10}},
                          branch_id=branch)
        result = await (await session.submit(request_id="w1", content="q")).wait()
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(sampled["n"], 0)
        self.assertEqual(seen["page"]["synthesis"], "skipped")
        self.assertIsNone(seen["page"]["answer"])
        self.assertEqual(seen["page"]["citations"], [])
        self.assertGreaterEqual(
            logical_model_calls(session._journal.records, "w1"), 1)
        self.assertFalse(any(value.get("purpose") == "recall"
                             for value in session._journal.records.values()
                             if isinstance(value, dict)))
        self.assertIsNone(_recall_group(session, "w1"))

    async def test_revoking_an_uncited_candidate_delivers_nothing(self):
        # Revocation starts only once the auxiliary model has answered, so
        # the producing turn can commit both receipts. The uncited original
        # is then refused before any answer or excerpt is paired.
        revoke = {"value": False}

        def authorize(access):
            tool = access.get("tool") or {}
            if (revoke["value"] and access.get("action") == "read"
                    and tool.get("name") == "fetch"):
                arguments = tool.get("arguments") or {}
                if arguments.get("q") == "uncited":
                    return False
            return True

        def script(request):
            if _synthesis(request):
                cited = _candidates(request)[0]["ref"]

                async def answer():
                    yield {"type": "result", "stop": "stop", "text": json.dumps(
                        {"status": "answered", "answer": "仅引用首条",
                         "citations": [cited]}),
                           "usage": {"input": 40, "output": 10},
                           "finalFields": ["input", "output"]}

                revoke["value"] = True
                return answer()
            if _summary(request):
                return [{"type": "result", **_text(SHORT_SUMMARY)}]
            if _has_recall(request):
                return [{"type": "result", **_call("recall", {"query": "耗时"})}]
            messages = request["payload"]["messages"]
            if not any(message.get("role") == "tool" for message in messages):
                return [{"type": "result", **_call("fetch", {"q": "cited"}, "p1")}]
            if not any(message.get("content") == CORRECTED for message in messages):
                return [{"type": "result", **_call("fetch", {"q": "uncited"}, "p2")}]
            if not any(message.get("content") == REPLY for message in messages):
                return [{"type": "result", **_text(REPLY)}]
            return [{"type": "result", **_text("done")}]

        session = self._open(Events(script), authorize=authorize, sources=["vault"])
        first = await (await session.submit(request_id="r1", content="q1")).wait()
        self.assertEqual(first["status"], "completed", first)
        second = await (await session.submit(
            request_id="r2", content=QUESTION)).wait()
        self.assertEqual(second["status"], "failed", second)
        self.assertEqual(second["code"], "forbidden")
        with self.assertRaises(ServiceError) as denied:
            session.messages(limit=200)
        self.assertEqual(denied.exception.code, "forbidden")
        revoke["value"] = False
        self.assertEqual(self._receipts(session), [])
        recall_calls = [value for key, value in session._journal.records.items()
                        if key.startswith("call:") and isinstance(value, dict)
                        and value.get("name") == "recall"]
        stored = json.dumps(recall_calls, ensure_ascii=False)
        self.assertNotIn("仅引用首条", stored)
        self.assertNotIn(FIRST, stored)
        self.assertNotIn(CORRECTED, stored)
        recall_requests = self._recall_requests(session)
        self.assertEqual(len(recall_requests), 1)
        link = next(iter(recall_requests.values()))["recallFor"]
        self.assertEqual(len(link["candidates"]), 2)
        attempt = next(value for key, value in session._journal.records.items()
                       if key.startswith("attempt:") and isinstance(value, dict)
                       and key.split(":")[1] in recall_requests)
        self.assertEqual(attempt["status"], "succeeded")

    async def test_shared_quota_contention_fails_with_model_call_limit(self):
        # With maxModelCalls=7, pre-check leaves 2 slots (1 for synthesis + 1 for
        # next main answer), so policy allows synthesis; a concurrent child then
        # consumes both remaining slots right before recall's atomic commit ->
        # fails the input tree with model-call-limit and zero recall requests.
        sampled = {"n": 0}
        round_n = {"n": 0}
        injected = {"done": False}
        holder = {"session": None}

        def script(request):
            if _synthesis(request):
                sampled["n"] += 1
                return [{"type": "result", **_text("must-not-dispatch")}]
            if _summary(request):
                return [{"type": "result", **_text(SHORT_SUMMARY)}]
            if _has_recall(request):
                return [{"type": "result", **_call("recall", {"query": "耗时"})}]
            round_n["n"] += 1
            if round_n["n"] == 1:
                return [{"type": "result", **_call("fetch", {"q": "初测"}, "f1")}]
            return [{"type": "result", **_text(REPLY)}]

        def authorize(access):
            session = holder["session"]
            if (not injected["done"] and access.get("action") == "execute"
                    and access.get("model") == "prov/text" and session is not None
                    and any(isinstance(v, dict) and v.get("name") == "recall"
                            and v.get("status") == "running"
                            for v in session._journal.records.values())):
                injected["done"] = True
                session._journal.append([
                    {"id": "request:concurrent-1", "value": {
                        "model": "prov/text", "wireModel": "text",
                        "maxOutputTokens": 200, "origin": "child-workflow",
                        "purpose": "answer", "owner": {"submissionId": "w1"},
                        "messages": [], "frozenAt": "2026-01-01T00:00:00+00:00",
                    }},
                    {"id": "request:concurrent-2", "value": {
                        "model": "prov/text", "wireModel": "text",
                        "maxOutputTokens": 200, "origin": "child-workflow",
                        "purpose": "answer", "owner": {"submissionId": "w1"},
                        "messages": [], "frozenAt": "2026-01-01T00:00:00+00:00",
                    }},
                ])
            return True

        configurations = {"probe": {
            "model": "prov/text", "instructions": "Probe.",
            "tools": ["fetch"],
            "end": {"type": "object", "properties": {"answer": {"type": "string"}},
                    "required": ["answer"]},
        }}

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "start"))

        channel = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": configurations},
            initial=lambda content: {"question": content}, advance=advance,
            limits={"maxModelCalls": 10, "maxToolCalls": 10},
            recall={"synthesis": True},
            configuration={"limits": {
                "maxModelCalls": {"min": 1, "max": 10},
                "maxToolCalls": {"min": 1, "max": 10}}})
        tool = define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH, execute=lambda _context: FIRST,
                           to_model=lambda value: value)
        catalog = {**PROVIDER, "models": [
            {**PROVIDER["models"][0], "contextTokens": 6000}]}
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[catalog],
            registered_tools=[tool], authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=Events(script))
        session = self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        holder["session"] = session
        branch = session._journal.records["current"]["branchId"]
        session.configure({"limits": {"maxModelCalls": 7, "maxToolCalls": 10}},
                          branch_id=branch)
        result = await (await session.submit(request_id="w1", content="contend")).wait()
        self.assertEqual(result, {"status": "failed", "code": "model-call-limit"})
        self.assertEqual(sampled["n"], 0)
        self.assertEqual(self._recall_requests(session), {})

    async def test_synthesis_recovery_matrix_rows_2_3_4_5(self):
        def recall_attempts(session):
            refs = set(self._recall_requests(session))
            return [
                (key, value)
                for key, value in session._journal.records.items()
                if key.startswith("attempt:") and isinstance(value, dict)
                and key.split(":")[1] in refs
            ]

        def make_server(protocol, *, data_dir, authorize=None,
                        resolve_credential=None, base_url=None, sources=None):
            declared = [] if sources is None else list(sources)
            tool = define_tool(
                name="fetch", description="Fetch material.", parameters=FETCH,
                sources=declared,
                execute=lambda ctx: FIRST if ctx["arguments"].get("q") in ("初测", "cited") else CORRECTED,
                to_model=lambda value: value)
            channel = define_interactive_channel(
                name="chat", version="1", model="prov/text",
                instructions="Chat briefly.", tools=["fetch"],
                recall={"synthesis": True})
            catalog = {
                **PROVIDER,
                "baseUrl": base_url or PROVIDER["baseUrl"],
                "models": [{**PROVIDER["models"][0], "contextTokens": 6000}],
            }
            return create_agent_server(
                data_dir=data_dir, channels=[channel], providers=[catalog],
                registered_tools=[tool],
                authorize=authorize if authorize is not None else (lambda _a: True),
                resolve_credential=(resolve_credential
                                    if resolve_credential is not None
                                    else (lambda _p, _r: "secret")),
                protocol=protocol)

        def snapshot_dir(session, src_dir):
            dst = Path(tempfile.mkdtemp(prefix="solaris-recall-crash-"))
            self._copies.append(dst)
            src = src_dir / session.channel.name / (session.session_id + ".jsonl")
            target = dst / session.channel.name / src.name
            target.parent.mkdir(parents=True)
            target.write_bytes(src.read_bytes())
            art = src.with_name(src.stem + ".artifacts")
            if art.is_dir():
                shutil.copytree(art, target.with_name(target.stem + ".artifacts"))
            return dst

        def receipts(session):
            found = []
            for message in session.messages(limit=200)["messages"]:
                if (message.get("role") == "tool" and message.get("name") == "recall"
                        and not message.get("isError")):
                    found.append(json.loads(message["content"]))
            return found

        # --- Row 2: frozen request:<recallRef> with 0 attempts -> route drift 409, matching binding dispatches once ---
        row2_dir = Path(tempfile.mkdtemp(prefix="solaris-recall-r2-"))
        self._copies.append(row2_dir)
        sid2 = str(uuid4())
        gate2 = asyncio.Event()
        release2 = asyncio.Event()
        crash2 = {"dir": None}
        holder2 = {"session": None}

        def script2(request):
            if _synthesis(request):
                async def delayed():
                    await release2.wait()
                    cited = _candidates(request)[0]["ref"]
                    yield {"type": "result", "stop": "stop", "text": json.dumps(
                        {"status": "answered", "answer": "live", "citations": [cited]})}
                return delayed()
            if _summary(request):
                return [{"type": "result", **_text(SHORT_SUMMARY)}]
            if _has_recall(request):
                return [{"type": "result", **_call("recall", {"query": "耗时"})}]
            msgs = request["payload"]["messages"]
            if not any(m.get("role") == "tool" for m in msgs):
                return [{"type": "result", **_call("fetch", {"q": "初测"}, "p1")}]
            if not any(m.get("role") == "assistant" and m.get("content") == REPLY for m in msgs):
                return [{"type": "result", **_text(REPLY)}]
            return [{"type": "result", **_text("done")}]

        def cred2(_principal, _ref):
            sess = holder2["session"]
            if (sess is not None and crash2["dir"] is None
                    and len(self._recall_requests(sess)) == 1
                    and len(recall_attempts(sess)) == 0):
                crash2["dir"] = snapshot_dir(sess, row2_dir)
                gate2.set()
            return "secret"

        s2_live = make_server(Events(script2), data_dir=row2_dir, resolve_credential=cred2)
        try:
            sess2 = s2_live.create_session(channel="chat", session_id=sid2, principal=PRINCIPAL)
            holder2["session"] = sess2
            self.assertEqual((await (await sess2.submit(request_id="r1", content="q1")).wait())["status"], "completed")
            sub2 = await sess2.submit(request_id="r2", content=QUESTION)
            await asyncio.wait_for(gate2.wait(), timeout=8)
            release2.set()
        finally:
            await s2_live.close()
        self.assertIsNotNone(crash2["dir"])

        # Route drift must refuse recover() with implementation-incompatible (409) and 0 attempts.
        s2_drift = make_server(
            Events(lambda _r: (_ for _ in ()).throw(AssertionError("must not dispatch on drift"))),
            data_dir=crash2["dir"], base_url="https://drifted.invalid/v1")
        try:
            drifted = s2_drift.open_session(channel="chat", session_id=sid2, principal=PRINCIPAL)
            with self.assertRaises(ServiceError) as err:
                drifted.recover()
            self.assertEqual(err.exception.code, "implementation-incompatible")
            self.assertEqual(err.exception.status, 409)
            self.assertEqual(len(recall_attempts(drifted)), 0)
        finally:
            await s2_drift.close()

        # Reopen with matching binding -> Row 2 dispatches attempt #1 once, pairs once, finishes turn!
        rec2_synth = {"n": 0}

        def rec2_script(request):
            if _synthesis(request):
                rec2_synth["n"] += 1
                cited = _candidates(request)[0]["ref"]
                return [{"type": "result", "stop": "stop",
                         "text": json.dumps({"status": "answered", "answer": "recovered-row2: 17秒", "citations": [cited]}),
                         "usage": {"input": 33, "output": 9},
                         "finalFields": ["input", "output"]}]
            tool_msg = next((m for m in reversed(request["payload"]["messages"])
                             if m.get("role") == "tool" and "recovered-row2" in (m.get("content") or "")), None)
            self.assertIsNotNone(tool_msg)
            return [{"type": "result", **_text("turn-completed-row2")}]

        s2_rec = make_server(Events(rec2_script), data_dir=crash2["dir"])
        try:
            rec2 = s2_rec.open_session(channel="chat", session_id=sid2, principal=PRINCIPAL)
            self.assertTrue(rec2.recover())
            await asyncio.wait_for(rec2.when_idle(), timeout=8)
            self.assertEqual(rec2_synth["n"], 1)
            self.assertEqual(len(recall_attempts(rec2)), 1)
            pages2 = receipts(rec2)
            self.assertEqual(len(pages2), 1)
            self.assertEqual(pages2[0]["synthesis"], "answered")
            self.assertEqual(pages2[0]["answer"], "recovered-row2: 17秒")
            self.assertEqual(_recall_group(rec2, "r2")["usage"]["attempts"], 1)
        finally:
            await s2_rec.close()

        # --- Row 3: attempt:<recallRef>:1 persisted as pending -> recover() does 0 resampling -> result-unknown ---
        row3_dir = Path(tempfile.mkdtemp(prefix="solaris-recall-r3-"))
        self._copies.append(row3_dir)
        sid3 = str(uuid4())
        parked3 = asyncio.Event()
        release3 = asyncio.Event()

        def script3(request):
            if _synthesis(request):
                async def parked():
                    yield {"type": "usage", "usage": {"input": 41, "output": 3},
                           "finalFields": ["input"]}
                    parked3.set()
                    await release3.wait()
                return parked()
            if _summary(request):
                return [{"type": "result", **_text(SHORT_SUMMARY)}]
            if _has_recall(request):
                return [{"type": "result", **_call("recall", {"query": "耗时"})}]
            msgs = request["payload"]["messages"]
            if not any(m.get("role") == "tool" for m in msgs):
                return [{"type": "result", **_call("fetch", {"q": "初测"}, "p1")}]
            if not any(m.get("role") == "assistant" and m.get("content") == REPLY for m in msgs):
                return [{"type": "result", **_text(REPLY)}]
            return [{"type": "result", **_text("done")}]

        s3_live = make_server(Events(script3), data_dir=row3_dir)
        try:
            sess3 = s3_live.create_session(channel="chat", session_id=sid3, principal=PRINCIPAL)
            self.assertEqual((await (await sess3.submit(request_id="r1", content="q1")).wait())["status"], "completed")
            sub3 = await sess3.submit(request_id="r2", content=QUESTION)
            await asyncio.wait_for(parked3.wait(), timeout=8)
            crash3 = snapshot_dir(sess3, row3_dir)
            release3.set()
        finally:
            await s3_live.close()

        cold3_calls = {"n": 0}

        def forbid_script3(_request):
            cold3_calls["n"] += 1
            raise AssertionError("Row 3 must NEVER resample")

        s3_rec = make_server(Events(forbid_script3), data_dir=crash3)
        try:
            rec3 = s3_rec.open_session(channel="chat", session_id=sid3, principal=PRINCIPAL)
            atts3 = recall_attempts(rec3)
            self.assertEqual(len(atts3), 1)
            self.assertEqual(atts3[0][1]["status"], "pending")
            self.assertTrue(rec3.recover())
            await asyncio.wait_for(rec3.when_idle(), timeout=8)
            self.assertEqual(cold3_calls["n"], 0)
            self.assertEqual(len(recall_attempts(rec3)), 1)
            turn3 = next(v for k, v in rec3._journal.records.items()
                         if k.startswith("turn:") and isinstance(v, dict) and v.get("requestId") == "r2")
            self.assertEqual(turn3["status"], "failed")
            self.assertEqual(turn3["code"], "result-unknown")
            self.assertEqual(_recall_group(rec3, "r2")["usage"]["attempts"], 1)
        finally:
            await s3_rec.close()

        # --- Row 4a/4b/4c: saved candidate / definite failure / revoked uncited before pairing ---
        for mode in ("candidate", "failed-definite", "revoked-uncited"):
            row4_dir = Path(tempfile.mkdtemp(prefix=f"solaris-recall-r4-{mode}-"))
            self._copies.append(row4_dir)
            sid4 = str(uuid4())
            crash4 = {"dir": None}
            holder4 = {"session": None}

            def script4(request, _mode=mode):
                if _synthesis(request):
                    cited = _candidates(request)[0]["ref"]
                    async def body():
                        yield {"type": "usage", "usage": {"input": 70, "output": 14},
                               "finalFields": ["input", "output"]}
                        if _mode == "failed-definite":
                            raise ModelError("upstream-error", False)
                        yield {"type": "result", "stop": "stop",
                               "text": json.dumps({"status": "answered", "answer": "saved-row4: 17秒", "citations": [cited]})}
                    return body()
                if _summary(request):
                    return [{"type": "result", **_text(SHORT_SUMMARY)}]
                if _has_recall(request):
                    prior = next((m for m in reversed(request["payload"]["messages"])
                                  if m.get("role") == "tool" and '"synthesis"' in (m.get("content") or "")), None)
                    if prior is None:
                        return [{"type": "result", **_call("recall", {"query": "耗时"})}]
                    return [{"type": "result", **_text("live-done")}]
                msgs = request["payload"]["messages"]
                if not any(m.get("role") == "tool" for m in msgs):
                    return [{"type": "result", **_call("fetch", {"q": "cited"}, "p1")}]
                if not any(m.get("role") == "tool" and m.get("content") == CORRECTED for m in msgs):
                    return [{"type": "result", **_call("fetch", {"q": "uncited"}, "p2")}]
                if not any(m.get("role") == "assistant" and m.get("content") == REPLY for m in msgs):
                    return [{"type": "result", **_text(REPLY)}]
                return [{"type": "result", **_text("done")}]

            def auth4(access):
                sess = holder4["session"]
                if sess is not None and crash4["dir"] is None and access.get("action") == "read":
                    atts = recall_attempts(sess)
                    running_recalls = [
                        v for v in sess._journal.records.values()
                        if isinstance(v, dict) and v.get("name") == "recall"
                        and v.get("status") == "running"
                    ]
                    if len(atts) == 1 and atts[0][1]["status"] != "pending" and len(running_recalls) == 1:
                        crash4["dir"] = snapshot_dir(sess, row4_dir)
                return True

            s4_live = make_server(Events(script4), data_dir=row4_dir, authorize=auth4, sources=["vault"])
            try:
                sess4 = s4_live.create_session(channel="chat", session_id=sid4, principal=PRINCIPAL)
                holder4["session"] = sess4
                self.assertEqual((await (await sess4.submit(request_id="r1", content="q1")).wait())["status"], "completed")
                self.assertEqual((await (await sess4.submit(request_id="r2", content=QUESTION)).wait())["status"], "completed")
            finally:
                await s4_live.close()
            self.assertIsNotNone(crash4["dir"], f"failed to capture row 4 crash snapshot for {mode}")

            rec4_synth = {"n": 0}
            rec4_main = {"n": 0}

            def rec4_script(request):
                if _synthesis(request):
                    rec4_synth["n"] += 1
                    raise AssertionError("Row 4 must NEVER resample")
                rec4_main["n"] += 1
                return [{"type": "result", **_text(f"recovered-{mode}")}]

            def rec4_auth(access, _mode=mode):
                if _mode == "revoked-uncited" and access.get("action") == "read":
                    tool = access.get("tool") or {}
                    if tool.get("name") == "fetch" and (tool.get("arguments") or {}).get("q") == "uncited":
                        return False
                return True

            s4_rec = make_server(Events(rec4_script), data_dir=crash4["dir"],
                                 authorize=rec4_auth, sources=["vault"])
            try:
                rec4 = s4_rec.open_session(channel="chat", session_id=sid4, principal=PRINCIPAL)
                self.assertTrue(rec4.recover())
                await asyncio.wait_for(rec4.when_idle(), timeout=8)
                self.assertEqual(rec4_synth["n"], 0)
                self.assertEqual(len(recall_attempts(rec4)), 1)
                if mode == "revoked-uncited":
                    self.assertEqual(rec4_main["n"], 0)
                    turn4 = next(v for k, v in rec4._journal.records.items()
                                 if k.startswith("turn:") and isinstance(v, dict) and v.get("requestId") == "r2")
                    self.assertEqual(turn4["status"], "failed")
                    self.assertEqual(turn4["code"], "forbidden")
                    with self.assertRaises(ServiceError) as err4:
                        rec4.messages(limit=200)
                    self.assertEqual(err4.exception.code, "forbidden")
                else:
                    pages4 = receipts(rec4)
                    self.assertEqual(len(pages4), 1)
                    if mode == "candidate":
                        self.assertEqual(pages4[0]["synthesis"], "answered")
                        self.assertEqual(pages4[0]["answer"], "saved-row4: 17秒")
                    else:
                        self.assertEqual(pages4[0]["synthesis"], "unavailable")
                        self.assertIsNone(pages4[0]["answer"])
                        self.assertEqual(pages4[0]["citations"], [])
                    grp4 = _recall_group(rec4, "r2")
                    self.assertEqual(grp4["usage"]["attempts"], 1)
                    self.assertEqual(grp4["usage"]["tokens"]["input"]["observed"], 70)
            finally:
                await s4_rec.close()

        # --- Row 5: call:<callRef> already paired before crash -> reopen + recover re-reads with 0 resampling ---
        row5_dir = Path(tempfile.mkdtemp(prefix="solaris-recall-r5-"))
        self._copies.append(row5_dir)
        sid5 = str(uuid4())
        paired5 = asyncio.Event()
        release5 = asyncio.Event()

        def script5(request):
            if _synthesis(request):
                cited = _candidates(request)[0]["ref"]
                return [{"type": "result", "stop": "stop",
                         "text": json.dumps({"status": "answered", "answer": "paired-row5: 17秒", "citations": [cited]}),
                         "usage": {"input": 44, "output": 11},
                         "finalFields": ["input", "output"]}]
            if _summary(request):
                return [{"type": "result", **_text(SHORT_SUMMARY)}]
            if _has_recall(request):
                prior = next((m for m in reversed(request["payload"]["messages"])
                              if m.get("role") == "tool" and "paired-row5" in (m.get("content") or "")), None)
                if prior is None:
                    return [{"type": "result", **_call("recall", {"query": "耗时"})}]
                async def park_after_pair():
                    paired5.set()
                    await release5.wait()
                    yield {"type": "result", **_text("live-after-pair")}
                return park_after_pair()
            msgs = request["payload"]["messages"]
            if not any(m.get("role") == "tool" for m in msgs):
                return [{"type": "result", **_call("fetch", {"q": "初测"}, "p1")}]
            if not any(m.get("role") == "assistant" and m.get("content") == REPLY for m in msgs):
                return [{"type": "result", **_text(REPLY)}]
            return [{"type": "result", **_text("done")}]

        s5_live = make_server(Events(script5), data_dir=row5_dir)
        try:
            sess5 = s5_live.create_session(channel="chat", session_id=sid5, principal=PRINCIPAL)
            self.assertEqual((await (await sess5.submit(request_id="r1", content="q1")).wait())["status"], "completed")
            sub5 = await sess5.submit(request_id="r2", content=QUESTION)
            await asyncio.wait_for(paired5.wait(), timeout=8)
            crash5 = snapshot_dir(sess5, row5_dir)
            release5.set()
        finally:
            await s5_live.close()

        rec5_synth = {"n": 0}
        s5_rec = make_server(Events(lambda r: (
            rec5_synth.__setitem__("n", rec5_synth["n"] + 1)
            or (_ for _ in ()).throw(AssertionError("Row 5 must not resample"))
        ) if _synthesis(r) else [{"type": "result", **_text("row5-done")}]), data_dir=crash5)
        try:
            rec5 = s5_rec.open_session(channel="chat", session_id=sid5, principal=PRINCIPAL)
            self.assertTrue(rec5.recover())
            await asyncio.wait_for(rec5.when_idle(), timeout=8)
            self.assertEqual(rec5_synth["n"], 0)
            self.assertEqual(len(recall_attempts(rec5)), 1)
            pages5 = receipts(rec5)
            self.assertEqual(len(pages5), 1)
            self.assertEqual(pages5[0]["answer"], "paired-row5: 17秒")
            self.assertEqual(_recall_group(rec5, "r2")["usage"]["attempts"], 1)
        finally:
            await s5_rec.close()

    async def test_milestone_main_chain(self):
        import re

        escape_unit = 'A"\\中\n😀'
        full_report = f"初测耗时17秒：{escape_unit * 1800}REPORT_TAIL_END_99"
        correction_body = "更正耗时5秒，替代初测17秒"
        marker_re = re.compile(
            r"^(?P<prefix>[\s\S]*)\n\[truncated model text; source=(?P<kind>evidence|projection)]\n"
            r'read_artifact\(\{"artifactRef":"(?P<ref>p1\.[0-9a-f]{64})","offset":(?P<offset>\d+),"limit":8192\}\)$'
        )
        end_schema = {"type": "object", "properties": {"summary": {"type": "string"}}, "required": ["summary"]}

        counters = {
            "report_exec": 0, "amend_exec": 0, "synth": 0,
            "revoke_uncited": False, "post_revoke_main": 0, "ask_calls": 0,
            "r1_stage": 0, "initial_ref": "", "correction_ref": "",
            "precise_offset": 0, "precise_pages": 0, "reassembled": "",
            "p1_ref": "", "p1_prefix": "", "p1_collected": "",
            "p1_next_offset": 0, "p1_done": False, "p1_pages": 0,
        }

        def run_report(_ctx):
            counters["report_exec"] += 1
            return full_report

        def run_amend(_ctx):
            counters["amend_exec"] += 1
            return correction_body

        fetch_report = define_tool(
            name="fetch_report", description="Fetch long latency report.",
            parameters={"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]},
            sources=["reports"], execute=run_report, to_model=lambda v: v)
        amend_note = define_tool(
            name="amend_note", description="Fetch latency correction note.",
            parameters={"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]},
            sources=["corrections"], execute=run_amend, to_model=lambda v: v)
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Main milestone chain.",
            tools=["fetch_report", "amend_note"],
            recall={"synthesis": True},
            delegation={
                "maxGeneration": 1, "maxChildren": 2,
                "targets": {"helper": {"model": "prov/text", "instructions": "Child helper.", "end": end_schema}},
            })
        catalog = {**PROVIDER, "models": [{**PROVIDER["models"][0], "contextTokens": 30000}]}

        def authorize(access):
            if counters["revoke_uncited"] and access.get("action") == "read":
                tool = access.get("tool") or {}
                if tool.get("name") == "amend_note":
                    return False
                if "corrections" in (access.get("sources") or ()):
                    return False
            return True

        def open_server(protocol):
            return create_agent_server(
                data_dir=self.data_dir, channels=[channel], providers=[catalog],
                registered_tools=[fetch_report, amend_note], authorize=authorize,
                resolve_credential=lambda _p, _r: "secret", protocol=protocol)

        def live_script(request):
            if _synthesis(request):
                counters["synth"] += 1
                candidates = _candidates(request)
                self.assertEqual(len(candidates), 2)
                return [{"type": "result", "stop": "stop",
                         "text": json.dumps({"status": "answered", "answer": "初测报告记录17秒", "citations": [candidates[0]["ref"]]}),
                         "usage": {"input": 60, "output": 16},
                         "finalFields": ["input", "output"]}]
            if _summary(request):
                return [{"type": "result", **_text(SHORT_SUMMARY)}]
            if _has_recall(request):
                last = request["payload"]["messages"][-1]
                if not counters["initial_ref"]:
                    if last.get("role") == "user":
                        return [{"type": "result", **_call("recall", {"query": "耗时"}, "rc-q1")}]
                    found = json.loads(last["content"])
                    self.assertEqual(found["status"], "matches")
                    self.assertEqual(found["synthesis"], "answered")
                    self.assertEqual(len(found["evidence"]), 2)
                    self.assertIn("17秒", found["evidence"][0]["text"])
                    self.assertIn("5秒", found["evidence"][1]["text"])
                    self.assertEqual(found["citations"], [found["evidence"][0]["ref"]])
                    counters["initial_ref"] = found["evidence"][0]["ref"]
                    counters["correction_ref"] = found["evidence"][1]["ref"]
                    return [{"type": "result", **_call("recall", {"ref": counters["initial_ref"], "offset": 0, "limit": 1500}, "rc-p0")}]
                if not counters["p1_ref"]:
                    self.assertLessEqual(len(last["content"].encode("utf-8")), 4096)
                    page = json.loads(last["content"])
                    self.assertEqual(page["ref"], counters["initial_ref"])
                    self.assertEqual(page["offset"], counters["precise_offset"])
                    counters["reassembled"] += page["text"]
                    counters["precise_offset"] = page["nextOffset"]
                    counters["precise_pages"] += 1
                    if not page["done"]:
                        return [{"type": "result", **_call("recall", {"ref": counters["initial_ref"], "offset": counters["precise_offset"], "limit": 1500}, f"rc-p{counters['precise_pages']}")}]
                    matched = marker_re.match(counters["reassembled"])
                    self.assertIsNotNone(matched, counters["reassembled"][-180:])
                    counters["p1_prefix"] = matched.group("prefix")
                    counters["p1_ref"] = matched.group("ref")
                    counters["p1_next_offset"] = int(matched.group("offset"))
                    self.assertEqual(len(counters["p1_prefix"].encode("utf-8")), counters["p1_next_offset"])
                    return [{"type": "result", **_call("read_artifact", {"artifactRef": counters["p1_ref"], "offset": counters["p1_next_offset"], "limit": 8192}, "art-0")}]
                self.assertLessEqual(len(last["content"].encode("utf-8")), 8192)
                art = json.loads(last["content"])
                self.assertEqual(art["artifactRef"], counters["p1_ref"])
                counters["p1_collected"] += art["text"]
                counters["p1_next_offset"] = art["nextOffset"]
                counters["p1_done"] = art["done"]
                counters["p1_pages"] += 1
                self.assertFalse(counters["p1_done"])
                return [{"type": "result", **_text("r2-paused-for-cold-reopen")}]
            counters["r1_stage"] += 1
            if counters["r1_stage"] == 1:
                return [{"type": "result", **_call("fetch_report", {"id": "rep-1"}, "b1")}]
            if counters["r1_stage"] == 2:
                return [{"type": "result", **_call("amend_note", {"id": "amd-1"}, "b2")}]
            return [{"type": "result", **_text("a" * 66000)}]

        session_id = str(uuid4())
        s1 = open_server(Events(live_script))
        try:
            sess1 = s1.create_session(channel="chat", session_id=session_id, principal=PRINCIPAL)
            self.assertEqual((await (await sess1.submit(request_id="r1", content="q1")).wait())["status"], "completed")
            r2 = await (await sess1.submit(request_id="r2", content="u" * 27000)).wait()
            self.assertEqual(r2["status"], "completed", r2)
            self.assertGreaterEqual(counters["precise_pages"], 2)
            self.assertEqual(counters["p1_pages"], 1)
            self.assertFalse(counters["p1_done"])
            self.assertEqual(counters["report_exec"], 1)
            self.assertEqual(counters["amend_exec"], 1)
            self.assertEqual(counters["synth"], 1)
            recall_call = next(
                v for k, v in sess1._journal.records.items()
                if k.startswith("call:") and isinstance(v, dict)
                and v.get("name") == "recall" and isinstance(v.get("recallRequestRef"), str)
            )
            recall_call_ref = recall_call["callRef"]
            main_cid = next(c["conversationId"] for c in sess1.activity()["conversations"]
                            if c.get("parentConversationId") is None)
        finally:
            await s1.close()

        # Cold reopen: continue recall(ref) + read_artifact(p1) to done, then spawn child & revoke uncited candidate!
        cold_state = {"read_corr": False, "child_asked": False, "child_forbidden": False, "r4_created": False}
        observe_ready = asyncio.Event()

        def cold_script(request):
            first_sys = (request["payload"]["messages"][0].get("content") or "") if request["payload"]["messages"] else ""
            is_child = "Child helper." in first_sys
            is_ask = request["payload"].get("tools") is None and not _summary(request) and not _synthesis(request)
            if is_ask:
                counters["ask_calls"] += 1
                return [{"type": "result", **_text("must-not-ask")}]
            if is_child:
                last = request["payload"]["messages"][-1]
                if not cold_state["child_asked"]:
                    async def ask_after_observe():
                        await asyncio.wait_for(observe_ready.wait(), timeout=8)
                        cold_state["child_asked"] = True
                        counters["revoke_uncited"] = True
                        yield {"type": "result", **_call("conversation_message", {"mode": "ask", "conversationId": main_cid, "content": "请转述耗时结论"}, "ch-ask")}
                    return ask_after_observe()
                content = last.get("content") or ""
                if last.get("role") == "tool" and "forbidden" in content and "17秒" not in content and "5秒" not in content:
                    cold_state["child_forbidden"] = True
                return [{"type": "result", **_call("end", {"summary": "ask-denied"}, "ch-end")}]
            if counters["revoke_uncited"]:
                counters["post_revoke_main"] += 1
                return [{"type": "result", **_text("must-not-dispatch-main")}]
            last = request["payload"]["messages"][-1]
            if last.get("role") == "user" and last.get("content") == "spawn-relay":
                cold_state["r4_created"] = True
                return [{"type": "result", **_call("conversation_create", {"key": "relay-check", "target": "helper", "material": "ask main"}, "cr-1")}]
            if cold_state["r4_created"]:
                created = json.loads(last["content"])
                observe_ready.set()
                return [{"type": "result", **_call("conversation_observe", {"conversationIds": [created["conversationId"]], "wait": True}, "obs-1")}]
            if not cold_state["read_corr"]:
                if last.get("role") == "user":
                    return [{"type": "result", **_call("recall", {"ref": counters["correction_ref"], "offset": 0}, "cold-rc")}]
                page = json.loads(last["content"])
                self.assertEqual(page["ref"], counters["correction_ref"])
                self.assertEqual(page["text"], correction_body)
                self.assertTrue(page["done"])
                cold_state["read_corr"] = True
                return [{"type": "result", **_call("read_artifact", {"artifactRef": counters["p1_ref"], "offset": counters["p1_next_offset"], "limit": 8192}, f"art-{counters['p1_pages']}")}]
            self.assertLessEqual(len(last["content"].encode("utf-8")), 8192)
            art = json.loads(last["content"])
            self.assertEqual(art["artifactRef"], counters["p1_ref"])
            counters["p1_collected"] += art["text"]
            counters["p1_next_offset"] = art["nextOffset"]
            counters["p1_done"] = art["done"]
            counters["p1_pages"] += 1
            if not counters["p1_done"]:
                return [{"type": "result", **_call("read_artifact", {"artifactRef": counters["p1_ref"], "offset": counters["p1_next_offset"], "limit": 8192}, f"art-{counters['p1_pages']}")}]
            return [{"type": "result", **_text("cold-continued-to-done")}]

        s2 = open_server(Events(cold_script))
        try:
            sess2 = s2.open_session(channel="chat", session_id=session_id, principal=PRINCIPAL)
            r3 = await (await sess2.submit(request_id="r3", content="continue-after-reopen")).wait()
            self.assertEqual(r3, {"status": "completed", "output": "cold-continued-to-done"})
            self.assertTrue(cold_state["read_corr"])
            self.assertTrue(counters["p1_done"])
            self.assertGreaterEqual(counters["p1_pages"], 2)
            self.assertEqual(counters["p1_prefix"] + counters["p1_collected"], full_report)

            r4 = await (await sess2.submit(request_id="r4", content="spawn-relay")).wait()
            self.assertTrue(cold_state["r4_created"])
            self.assertTrue(cold_state["child_forbidden"])
            self.assertEqual(r4, {"status": "failed", "code": "forbidden"})
            self.assertEqual(counters["ask_calls"], 0)
            self.assertEqual(counters["post_revoke_main"], 0)

            for fn in (
                lambda: sess2.messages(limit=200),
                lambda: sess2.tool_facts(request_id="r2", conversation_id=main_cid),
                lambda: sess2.read_tool_value(request_id="r2", conversation_id=main_cid, call_ref=recall_call_ref, field="evidence"),
            ):
                with self.assertRaises(ServiceError) as err:
                    fn()
                self.assertEqual(err.exception.code, "forbidden")
        finally:
            await s2.close()

        # Cold reopen while uncited candidate stays revoked -> zero delivery, zero model calls.
        final_calls = {"n": 0}
        s3 = open_server(Events(lambda _r: (final_calls.__setitem__("n", final_calls["n"] + 1) or (_ for _ in ()).throw(AssertionError("must not dispatch")))))
        try:
            sess3 = s3.open_session(channel="chat", session_id=session_id, principal=PRINCIPAL)
            for fn in (
                lambda: sess3.messages(limit=200),
                lambda: sess3.tool_facts(request_id="r2", conversation_id=main_cid),
                lambda: sess3.read_tool_value(request_id="r2", conversation_id=main_cid, call_ref=recall_call_ref, field="evidence"),
            ):
                with self.assertRaises(ServiceError) as err:
                    fn()
                self.assertEqual(err.exception.code, "forbidden")
            self.assertEqual(final_calls["n"], 0)
            self.assertEqual(_recall_group(sess3, "r2")["usage"]["attempts"], 1)
            self.assertEqual(counters["report_exec"], 1)
            self.assertEqual(counters["amend_exec"], 1)
        finally:
            await s3.close()

    async def test_partial_129_end_to_end_and_cursor_invalidation(self):
        state = {"step": 0, "phase": 0, "mode": "none", "unique_next": None, "partial_next": None}
        synth_payloads = []

        def script(request):
            if _synthesis(request):
                candidates = _candidates(request)
                synth_payloads.append([c["text"] for c in candidates])
                return [{"type": "result", "stop": "stop",
                         "text": json.dumps({
                             "status": "answered",
                             "answer": "基于当前批:" + "|".join(c["text"] for c in candidates),
                             "citations": [candidates[0]["ref"]],
                         }),
                         "usage": {"input": 35, "output": 12},
                         "finalFields": ["input", "output"]}]
            if _summary(request):
                return [{"type": "result", **_text(SHORT_SUMMARY)}]
            if _has_recall(request):
                last = request["payload"]["messages"][-1]
                if state["mode"] == "append":
                    if last.get("role") == "user":
                        return [{"type": "result", **_call("recall", state["unique_next"], "q-append")}]
                    res = json.loads(last["content"])
                    self.assertEqual(res["status"], "matches")
                    self.assertTrue(any("ALPHA129" in e["text"] for e in res["evidence"]))
                    self.assertIsNone(res["next"])
                    return [{"type": "result", **_text("append-cursor-ok")}]
                if state["mode"] == "fork":
                    if last.get("role") == "user":
                        return [{"type": "result", **_call("recall", state["unique_next"], "q-fork")}]
                    self.assertIn("recall-not-found", last["content"])
                    return [{"type": "result", **_text("fork-cursor-rejected")}]
                if state["mode"] == "roll-check":
                    if last.get("role") == "user":
                        return [{"type": "result", **_call("recall", state["unique_next"], "q-roll")}]
                    self.assertIn("recall-not-found", last["content"])
                    return [{"type": "result", **_text("roll-cursor-rejected")}]
                if state["phase"] == 0:
                    state["phase"] = 1
                    return [{"type": "result", **_call("recall", {"query": "ALPHA129"}, "q-129-1")}]
                if state["phase"] == 1:
                    p1 = json.loads(last["content"])
                    self.assertEqual(p1["status"], "partial")
                    self.assertEqual(p1["evidence"], [])
                    self.assertEqual(p1["synthesis"], "skipped")
                    self.assertIsNone(p1["answer"])
                    self.assertEqual(p1["citations"], [])
                    self.assertEqual(p1["next"]["query"], "ALPHA129")
                    self.assertEqual(len(synth_payloads), 0)
                    state["unique_next"] = p1["next"]
                    state["phase"] = 2
                    return [{"type": "result", **_call("recall", state["unique_next"], "q-129-2")}]
                if state["phase"] == 2:
                    p2 = json.loads(last["content"])
                    self.assertEqual(p2["status"], "matches")
                    self.assertEqual(p2["synthesis"], "answered")
                    self.assertIsNone(p2["next"])
                    self.assertTrue(any("ALPHA129" in e["text"] for e in p2["evidence"]))
                    self.assertEqual(len(synth_payloads), 1)
                    state["phase"] = 3
                    return [{"type": "result", **_call("recall", {"query": "ALPHA"}, "q-alpha-1")}]
                if state["phase"] == 3:
                    p1 = json.loads(last["content"])
                    self.assertEqual(p1["status"], "partial")
                    self.assertEqual(p1["synthesis"], "answered")
                    self.assertEqual(p1["next"]["query"], "ALPHA")
                    self.assertTrue(any("ALPHA_RECENT" in e["text"] for e in p1["evidence"]))
                    self.assertFalse(any("ALPHA129" in e["text"] for e in p1["evidence"]))
                    self.assertEqual(len(synth_payloads), 2)
                    self.assertTrue(any("ALPHA_RECENT" in t for t in synth_payloads[1]))
                    self.assertFalse(any("ALPHA129" in t for t in synth_payloads[1]))
                    state["partial_next"] = p1["next"]
                    state["phase"] = 4
                    return [{"type": "result", **_call("recall", {"query": "其他问题", "cursor": state["partial_next"]["cursor"]}, "q-alpha-bad")}]
                if state["phase"] == 4:
                    self.assertIn("recall-not-found", last["content"])
                    state["phase"] = 5
                    return [{"type": "result", **_call("recall", state["partial_next"], "q-alpha-2")}]
                p2 = json.loads(last["content"])
                self.assertEqual(p2["status"], "matches")
                self.assertEqual(p2["synthesis"], "answered")
                self.assertIsNone(p2["next"])
                self.assertTrue(any("ALPHA129" in e["text"] for e in p2["evidence"]))
                self.assertEqual(len(synth_payloads), 3)
                self.assertTrue(any("ALPHA129" in t for t in synth_payloads[2]))
                self.assertFalse(any("ALPHA_RECENT" in t for t in synth_payloads[2]))
                return [{"type": "result", **_text("partial-129-done")}]
            if state["step"] < RECALL_PAGE_UNITS:
                idx = state["step"]
                state["step"] += 1
                return [{"type": "result", **_call("fetch", {"q": f"u{idx}"}, f"c-{idx}")}]
            return [{"type": "result", **_text("汇总完成" + "a" * 54000)}]

        executed = []

        def fetch_129(ctx):
            q = ctx["arguments"]["q"]
            executed.append(q)
            if q == "u0":
                return "唯一证据ALPHA129：最终阈值99"
            if q == f"u{RECALL_PAGE_UNITS - 1}":
                return "近窗线索ALPHA_RECENT：阶段值42"
            return f"噪声{q}"

        tool = define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH, execute=fetch_129, to_model=lambda v: v)
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat briefly.", tools=["fetch"], recall={"synthesis": True})
        catalog = {**PROVIDER, "models": [{**PROVIDER["models"][0], "contextTokens": 64000}]}
        sid = str(uuid4())
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[catalog],
            registered_tools=[tool], authorize=lambda _a: True,
            resolve_credential=lambda _p, _r: "secret", protocol=Events(script))
        session = self.server.create_session(channel="chat", session_id=sid, principal=PRINCIPAL)
        self.assertEqual((await (await session.submit(request_id="r1", content="seed-129")).wait())["status"], "completed")
        self.assertEqual(len(executed), RECALL_PAGE_UNITS)
        r2 = await (await session.submit(request_id="r2", content="u" * 114000)).wait()
        self.assertEqual(r2, {"status": "completed", "output": "partial-129-done"})
        self.assertEqual(len(synth_payloads), 3)
        self.assertEqual(_recall_group(session, "r2")["usage"]["attempts"], 3)
        self.assertIsNotNone(state["unique_next"])

        # Positive: cross-turn normal append keeps partial.next.cursor valid.
        state["mode"] = "append"
        r3 = await (await session.submit(request_id="r3", content="after-normal-append")).wait()
        self.assertEqual(r3, {"status": "completed", "output": "append-cursor-ok"})

        # Negative 1: forked branch rejects old branch cursor.
        points = session.safe_points()
        forked = session.rewind(
            operation_id="fork-129",
            point_id=points["items"][-1]["pointId"],
            expected_head=points["branch"])
        fork_branch = forked["branch"]["branchId"]
        state["mode"] = "fork"
        b1 = await (await session.submit(request_id="b1", content="on-fork", branch_id=fork_branch)).wait()
        self.assertEqual(b1, {"status": "completed", "output": "fork-cursor-rejected"})

        # Negative 2: rolling adoption changing span endpoints rejects old cursor.
        state["mode"] = "roll-check"
        b3 = await (await session.submit(request_id="b3", content="w" * 72000, branch_id=fork_branch)).wait()
        self.assertEqual(b3, {"status": "completed", "output": "roll-cursor-rejected"})
        adopted_spans = [
            v for k, v in session._journal.records.items()
            if k.startswith("compaction:") and isinstance(v, dict) and v.get("replacement")
        ]
        self.assertGreaterEqual(len(adopted_spans), 2)

        # Negative 3: deleted & recreated session with identical sessionId rejects old cursor.
        saved_cursor = state["unique_next"]
        await self.server.close()
        self.server = None

        recreated_rejected = {"ok": False}

        def recreate_script(request):
            if _summary(request):
                return [{"type": "result", **_text(SHORT_SUMMARY)}]
            if _has_recall(request):
                last = request["payload"]["messages"][-1]
                if last.get("role") == "user":
                    return [{"type": "result", **_call("recall", saved_cursor, "q-recreate")}]
                self.assertIn("recall-not-found", last["content"])
                recreated_rejected["ok"] = True
                return [{"type": "result", **_text("recreate-cursor-rejected")}]
            if not any(m.get("role") == "tool" for m in request["payload"]["messages"]):
                return [{"type": "result", **_call("fetch", {"q": "u0"}, "rc-f1")}]
            return [{"type": "result", **_text(REPLY)}]

        small_catalog = {**PROVIDER, "models": [{**PROVIDER["models"][0], "contextTokens": 6000}]}
        self.server = create_agent_server(
            data_dir=self.data_dir,
            channels=[define_interactive_channel(name="chat", version="1", model="prov/text", instructions="Chat briefly.", tools=["fetch"])],
            providers=[small_catalog],
            registered_tools=[define_tool(name="fetch", description="Fetch.", parameters=FETCH, execute=lambda _c: "唯一证据ALPHA129", to_model=lambda v: v)],
            authorize=lambda _a: True,
            resolve_credential=lambda _p, _r: "secret",
            protocol=Events(recreate_script))
        self.server.delete_session(channel="chat", session_id=sid)
        recreated = self.server.create_session(channel="chat", session_id=sid, principal=PRINCIPAL)
        self.assertEqual((await (await recreated.submit(request_id="n1", content="seed")).wait())["status"], "completed")
        n2 = await (await recreated.submit(request_id="n2", content=QUESTION)).wait()
        self.assertEqual(n2, {"status": "completed", "output": "recreate-cursor-rejected"})
        self.assertTrue(recreated_rejected["ok"])


if __name__ == "__main__":
    unittest.main()
