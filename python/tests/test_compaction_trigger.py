"""Blocking compaction: budgets, running steps, stop priority and cold history."""

import asyncio
import copy
import json
import re
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ModelError, ServiceError, create_agent_server,
                           define_interactive_channel, define_loop_channel,
                           define_tool, define_workflow_channel)
from solaris_agent.llm.chat_completions import estimate_input_tokens
from solaris_agent.core.execution import compaction
from solaris_agent.util import time as time_util

from .fakes import PRINCIPAL
from .test_loop import FakeClock
from .test_workflow import END_SCHEMA, FETCH_SCHEMA, tool_result

PROVIDER = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "contextTokens": 6000, "maxOutputTokens": 200}],
}
ENTRY = PROVIDER["models"][0]

# Turn one's reply carries the bulk of the history, the next input is the
# retained tail, and the summary is short enough that the replacement fits.
REPLY = "a" * 12000
QUESTION = "u" * 6000
_SECTIONS = (("任务与约束", "b" * 3000), ("事实与证据", "无记录"),
             ("已完成动作", "无记录"), ("未决问题", "无记录"),
             ("当时的工作位置", "无记录"))
SUMMARY = "\n".join(heading + "\n" + body for heading, body in _SECTIONS)
SHORT_SUMMARY = "\n".join(heading + "\n无记录" for heading, _ in _SECTIONS)
TOOL_TEXT = "x" * 6000
MATERIAL = "Keep this original investigation constraint verbatim."
_PAGE_MARKER = re.compile(r"read_artifact\((\{.*\})\)$")


class _P1HistoryProtocol:
    """Warm compaction script, then one cold continuation of the saved p1."""

    def __init__(self):
        self.requests = []
        self.p1 = None
        self.cold = False

    def stream(self, request):
        self.requests.append(request)
        return self._stream(request["payload"])

    async def _stream(self, payload):
        if "tools" not in payload:
            yield {"type": "result", "text": SHORT_SUMMARY, "stop": "stop"}
            return
        last = payload["messages"][-1]
        content = last.get("content") or ""
        if last.get("role") == "user" and content.startswith("u" * 8):
            yield {"type": "result", "text": "done", "stop": "stop"}
            return
        if last.get("role") == "user" and content == "page-more":
            yield {"type": "result", "text": "", "stop": "tools",
                   "toolCalls": [{"id": "more", "name": "read_artifact",
                                  "arguments": json.dumps({
                                      "artifactRef": self.p1, "offset": 0,
                                      "limit": 64})}]}
            return
        if last.get("role") == "tool" and '"nextOffset"' in content:
            yield {"type": "result", "text": "continued" if self.cold else "paged",
                   "stop": "stop"}
            return
        if last.get("role") == "tool" and "[truncated model text" in content:
            matched = _PAGE_MARKER.search(content)
            if matched is None:
                raise AssertionError("truncated receipt has no read_artifact marker")
            args = json.loads(matched.group(1))
            self.p1 = args["artifactRef"]
            yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [
                {"id": "side", "name": "fetch", "arguments": '{"q":"side"}'},
                {"id": "page", "name": "read_artifact", "arguments": json.dumps({
                    "artifactRef": args["artifactRef"], "offset": 0, "limit": 64})},
            ]}
            return
        yield {"type": "result", "text": "", "stop": "tools",
               "toolCalls": [{"id": "first", "name": "fetch",
                              "arguments": '{"q":"0"}'}]}


def _investigation_script():
    """Three paired tool rounds, one short valid summary, then standalone end."""
    return [*[tool_result(("fetch", json.dumps({"q": str(index)})))
              for index in range(3)],
            SHORT_SUMMARY, tool_result(("end", '{"answer":"found"}'))]


def _request(messages, **overrides):
    """One frozen request shaped like the round's: axes, output, messages."""
    return {"origin": "interactive-turn", "purpose": "answer",
            "maxOutputTokens": 200, "messages": messages, **overrides}


class ScriptedProtocol:
    """Protocol double yielding one scripted outcome per dispatch."""

    def __init__(self, script):
        self.script = list(script)
        self.requests = []
        self.on_request = None

    def stream(self, request):
        self.requests.append(request)
        if self.on_request is not None:
            self.on_request(request)
        return self._stream(self.script.pop(0))

    async def _stream(self, outcome):
        if isinstance(outcome, Exception):
            raise outcome
        if isinstance(outcome, dict):
            yield outcome
        else:
            yield {"type": "result", "text": outcome, "stop": "stop"}


class HeldSummaryProtocol(ScriptedProtocol):
    """Hold the real summary dispatch, including a late result after cancel."""

    def __init__(self, *, script=None, ignore_cancel=True):
        super().__init__(_investigation_script() if script is None else script)
        self.ignore_cancel = ignore_cancel
        self.started = asyncio.Event()
        self.cancelled = asyncio.Event()
        self.release = asyncio.Event()
        self.returned = False

    async def _stream(self, outcome):
        if outcome == SHORT_SUMMARY:
            self.started.set()
            try:
                await self.release.wait()
            except asyncio.CancelledError:
                self.cancelled.set()
                if not self.ignore_cancel:
                    raise
                await self.release.wait()
        async for event in super()._stream(outcome):
            if outcome == SHORT_SUMMARY:
                self.returned = True
                event = {**event, "usage": {"input": 31, "output": 20}}
            yield event


class _Journal:
    """Journal double: records what a call would commit."""

    def __init__(self):
        self.batches = []

    def append(self, batch):
        self.batches.append(batch)


class _Carrier:
    """Carrier double carrying only what the trigger reads before dispatch."""

    def __init__(self, session, messages):
        self.session = session
        self.conversation = {"conversationId": "c1"}
        self._messages = messages
        self._journal = _Journal()
        self._append = self._journal.append

    def _history(self):
        return self._messages

    def _apply_batch(self, batch):
        pass


class _Session:
    """Session double: no turn has closed, no input has settled."""

    def __init__(self, turns=()):
        self._turns = {name: {"status": status} for name, status in turns}

    def _input_settled(self, _request_id):
        return False


class CompactionTriggerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-compaction-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _session(self, protocol, *, tools=(), session_id=None, limits=None,
                 authorize=None, provider=None):
        channel = define_interactive_channel(name="chat", version="1",
                                            model="prov/text",
                                            instructions="Chat briefly.",
                                            tools=[tool.name for tool in tools]
                                            or None, limits=limits)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel],
            providers=[provider or PROVIDER],
            registered_tools=tools,
            authorize=authorize if authorize is not None else (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(channel="chat",
                                          session_id=session_id or str(uuid4()),
                                          principal=PRINCIPAL)

    def _investigation_session(self, protocol, kind, *, authorize=None,
                               session_id=None):
        executed = []

        def fetch(context):
            executed.append(context["callRef"])
            return TOOL_TEXT

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", MATERIAL))

        tool = define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH_SCHEMA, execute=fetch,
                           sources=["notes"])
        options = {
            "name": kind, "version": "1",
            "execute": {"configurations": {"probe": {
                "model": "prov/text", "instructions": "Probe briefly.",
                "tools": ["fetch"], "end": END_SCHEMA}}},
            "initial": lambda content: {"question": content},
            "advance": advance,
        }
        if kind == "loop":
            channel = define_loop_channel(interval_ms=3600000, **options)
        else:
            channel = define_workflow_channel(**options)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            registered_tools=[tool],
            authorize=authorize if authorize is not None else (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        session = self.server.create_session(
            channel=kind, session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)
        return session, executed

    def _lines(self, session):
        path = self.data_dir / session.channel.name / (session.session_id + ".jsonl")
        return [json.loads(line)
                for line in path.read_text(encoding="utf-8").splitlines()]

    def _changes(self, session):
        return [change for line in self._lines(session) for change in line["changes"]]

    @staticmethod
    def _of(changes, prefix):
        return [change["value"] for change in changes
                if change["id"].startswith(prefix)]

    async def _closed_turn(self, session, protocol):
        """Complete one turn, leaving a closed range for the next dispatch."""
        first = await session.submit(request_id="r1", content="q1")
        self.assertEqual(await first.wait(), {"status": "completed", "output": REPLY})
        self.assertEqual(len(protocol.requests), 1)

    async def test_gate_rows_that_do_not_compact(self):
        """An input that fits, a spent position, or no window never compacts."""
        heavy = [{"role": "user", "content": "x" * 18000}]
        rows = (
            ("input below budget", ENTRY,
             _request([{"role": "user", "content": "x"}])),
            ("position already attempted", ENTRY,
             _request(heavy, compactionAttempted=True)),
            ("generation request", ENTRY,
             _request(heavy, origin="generation")),
            ("model declares no window", {**ENTRY, "contextTokens": None},
             _request(heavy)),
        )
        for label, entry, request in rows:
            with self.subTest(label):
                carrier = _Carrier(_Session(), heavy)
                result = await compaction.compact_before_dispatch(
                    carrier, None, entry, {}, ("ref-1", request), None, None,
                    provider=None)
                self.assertEqual(result, ("ref-1", request))
                self.assertEqual(carrier._journal.batches, [])

    async def test_over_budget_range_is_summarized_and_adopted_in_one_batch(self):
        """The marker, the range, and the summary request commit together."""
        protocol = ScriptedProtocol([REPLY, SUMMARY, "done"])
        session = self._session(protocol)
        await self._closed_turn(session, protocol)
        second = await session.submit(request_id="r2", content=QUESTION)
        self.assertEqual(await second.wait(), {"status": "completed", "output": "done"})
        self.assertEqual(len(protocol.requests), 3)
        changes = self._changes(session)
        span = self._of(changes, "compaction:")[0]
        source, summary_ref = span["source"], span["summary"]
        batch = [line["changes"] for line in self._lines(session)
                 if any(change["id"] == "compaction:" + source
                        for change in line["changes"])][0]
        current = next(change["value"] for change in batch
                       if change["id"] == "current")
        self.assertEqual({change["id"] for change in batch},
                         {"request:" + source, "compaction:" + source,
                          "request:" + summary_ref, "current",
                          "node:" + current["head"],
                          "branch:" + current["branchId"]})
        marker = [change["value"] for change in changes
                  if change["id"] == "request:" + source][-1]
        self.assertTrue(marker["compactionAttempted"])
        adopted_span = self._of(changes, "compaction:")[-1]
        replacement = [change["value"] for change in changes
                       if change["id"] == "request:" + adopted_span["replacement"]][-1]
        self.assertEqual(replacement["replaces"], source)
        self.assertTrue(replacement["compactionAttempted"])
        payload = protocol.requests[-1]["payload"]["messages"]
        self.assertEqual([message["role"] for message in payload],
                         ["system", "user", "user"])
        self.assertTrue(payload[1]["content"].startswith(compaction.NOTE))
        self.assertIn(SUMMARY, payload[1]["content"])
        self.assertEqual(payload[2]["content"], QUESTION)

    async def test_the_summary_request_takes_the_summary_role_and_the_served_origin(
            self):
        """The summary is sampled as `summary` under its source's origin and owner."""
        protocol = ScriptedProtocol([REPLY, SUMMARY, "done"])
        session = self._session(protocol)
        await self._closed_turn(session, protocol)
        second = await session.submit(request_id="r2", content=QUESTION)
        self.assertEqual(await second.wait(), {"status": "completed", "output": "done"})
        changes = self._changes(session)
        span = self._of(changes, "compaction:")[0]
        requests = {change["id"]: change["value"] for change in changes
                    if change["id"].startswith("request:")}
        summary = requests["request:" + span["summary"]]
        source = requests["request:" + span["source"]]
        # 采样角色是独立轴的 summary;执行类与 owner 承源(不是自己的新执行)
        self.assertEqual((summary["origin"], summary["purpose"]),
                         ("interactive-turn", "summary"))
        self.assertEqual((summary["origin"], summary["owner"]),
                         (source["origin"], source["owner"]))
        self.assertEqual(summary["summaryFor"], span["source"])
        # 替换请求沿用源请求的两条轴,只换 messages 与 replaces
        replacement = requests["request:" + self._of(changes, "compaction:")[-1]
                               ["replacement"]]
        self.assertEqual((replacement["origin"], replacement["purpose"]),
                         (source["origin"], source["purpose"]))
        self.assertEqual(replacement["owner"], source["owner"])

    async def test_no_closed_range_keeps_the_budget_failure(self):
        """An over-budget first turn has nothing closed to cover."""
        protocol = ScriptedProtocol(["unused"])
        session = self._session(protocol)
        submission = await session.submit(request_id="r1", content="x" * 18000)
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "context-budget", "retryable": False})
        self.assertEqual(protocol.requests, [])
        self.assertEqual(self._of(self._changes(session), "compaction:"), [])

    async def test_rejected_candidate_is_dropped_without_a_repair_round(self):
        """A summary that returns but fails the check is never re-sampled."""
        for label, text in (("structure", "任务与约束\n无记录"),
                            ("empty section", "\n".join(
                                heading + "\n" + body for heading, body in
                                (("任务与约束", ""), *_SECTIONS[1:])))):
            with self.subTest(label):
                protocol = ScriptedProtocol([REPLY, text])
                session = self._session(protocol)
                await self._closed_turn(session, protocol)
                submission = await session.submit(request_id="r2", content=QUESTION)
                self.assertEqual(await submission.wait(),
                                 {"status": "failed", "code": "context-budget", "retryable": False})
                self.assertEqual(len(protocol.requests), 2)
                changes = self._changes(session)
                self.assertNotIn("replacement", self._of(changes, "compaction:")[-1])
                self.assertFalse([value for value in self._of(changes, "request:")
                                  if "replaces" in value])
                await self._reset()

    async def test_failed_summary_gives_up_after_two_attempts(self):
        """Both failed dispatches keep their own attempt and observed usage."""
        class FailedSummaryProtocol(ScriptedProtocol):
            async def _stream(self, outcome):
                if isinstance(outcome, ModelError):
                    yield {"type": "usage", "usage": {
                        "inputTokens": 10 * len(self.requests), "outputTokens": 3},
                        "finalFields": ["inputTokens", "outputTokens"]}
                async for event in super()._stream(outcome):
                    yield event

        protocol = FailedSummaryProtocol([REPLY, ModelError("transport"),
                                         ModelError("transport")])
        session = self._session(protocol)
        await self._closed_turn(session, protocol)
        submission = await session.submit(request_id="r2", content=QUESTION)
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "context-budget", "retryable": False})
        self.assertEqual(len(protocol.requests), 3)
        changes = self._changes(session)
        summary_ref = self._of(changes, "compaction:")[0]["summary"]
        attempts = [value for value in self._of(changes, "attempt:" + summary_ref)
                    if value["status"] == "failed"]
        self.assertEqual([attempt["error"]["code"] for attempt in attempts],
                         ["transport", "transport"])
        self.assertNotIn("replacement", self._of(changes, "compaction:")[-1])
        records = session._journal.records
        keys = [key for key in records
                if key.startswith("attempt:" + summary_ref + ":")]
        self.assertEqual(keys, [f"attempt:{summary_ref}:1",
                                f"attempt:{summary_ref}:2"])
        self.assertEqual([records[key]["number"] for key in keys], [1, 2])
        self.assertEqual([records[key]["status"] for key in keys],
                         ["failed", "failed"])
        self.assertEqual([records[key]["usage"] for key in keys],
                         [{"inputTokens": 20, "outputTokens": 3},
                          {"inputTokens": 30, "outputTokens": 3}])
        self.assertTrue(all(records[key]["finalFields"] ==
                            ["inputTokens", "outputTokens"] for key in keys))
        frozen = copy.deepcopy(records)
        await self.server.close()
        self.server = None
        cold_protocol = ScriptedProtocol([])
        restored = self._session(cold_protocol, session_id=session.session_id)
        self.assertEqual(restored._journal.records, frozen)
        self.assertEqual(cold_protocol.requests, [])
        self.assertEqual(sum(restored._journal.records[key]["usage"]["inputTokens"]
                             for key in keys), 50)

    async def test_replacement_must_fit_the_budget_again(self):
        """A summary that leaves the request over budget is dropped, not adopted."""
        oversized = "\n".join(heading + "\n" + body for heading, body in
                              (("任务与约束", "c" * 20000), *_SECTIONS[1:]))
        protocol = ScriptedProtocol([REPLY, oversized])
        session = self._session(protocol)
        await self._closed_turn(session, protocol)
        submission = await session.submit(request_id="r2", content=QUESTION)
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "context-budget", "retryable": False})
        self.assertEqual(len(protocol.requests), 2)
        changes = self._changes(session)
        self.assertEqual(len(self._of(changes, "compaction:")), 1)
        self.assertNotIn("replacement", self._of(changes, "compaction:")[-1])

    async def test_running_investigation_steps_compact_before_the_next_answer(self):
        await self._assert_running_steps_compact("workflow", "investigation")

    async def test_loop_investigation_steps_compact_before_the_next_answer(self):
        await self._assert_running_steps_compact("loop", "loop-round")

    async def _assert_running_steps_compact(self, kind, origin):
        protocol = ScriptedProtocol(_investigation_script())
        session, executed = self._investigation_session(protocol, kind)
        observed = {}

        def capture_summary(request):
            if "tools" in request["payload"]:
                return
            summary = next(value for key, value in session._journal.records.items()
                           if key.startswith("request:")
                           and value["purpose"] == "summary")
            key = summary["owner"]["conversationKey"]
            history = session._history_context(key)
            observed.update({
                "original": copy.deepcopy(history.original),
                "turn": copy.deepcopy(history.snapshot.records[
                    "turn:" + summary["owner"]["turnId"]]),
                "requests": {key: copy.deepcopy(value) for key, value in
                             history.snapshot.records.items()
                             if key.startswith("request:")},
                "payload": copy.deepcopy(request["payload"]),
            })

        protocol.on_request = capture_summary
        submission = await session.submit(request_id="r1", content="question")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "found"}})
        self.assertEqual(len(protocol.requests), 5)
        self.assertEqual(len(executed), 3)
        self.assertEqual(len(set(executed)), 3)
        self.assertEqual(observed["turn"]["status"], "running")
        self.assertEqual(["tools" in request["payload"]
                          for request in protocol.requests],
                         [True, True, True, False, True])
        records = session._journal.records
        [span] = [value for key, value in records.items()
                  if key.startswith("compaction:")]
        source = records["request:" + span["source"]]
        summary = records["request:" + span["summary"]]
        replacement = records["request:" + span["replacement"]]
        self.assertEqual(source["messages"], observed["original"])
        self.assertEqual((summary["origin"], summary["purpose"]),
                         (origin, "summary"))
        self.assertEqual(summary["owner"], source["owner"])
        self.assertEqual(summary["summaryFor"], span["source"])
        self.assertEqual(replacement["replaces"], span["source"])
        self.assertEqual(replacement["owner"], source["owner"])
        self.assertEqual(replacement["origin"], origin)
        self.assertNotIn("tools", summary)
        budget = ENTRY["contextTokens"] - ENTRY["maxOutputTokens"]
        self.assertGreaterEqual(estimate_input_tokens(source), budget)
        self.assertLess(estimate_input_tokens(summary), budget)
        self.assertLess(estimate_input_tokens(replacement), budget)

        original = observed["original"]
        self.assertEqual({message["turnId"] for message in original[1:]},
                         {source["owner"]["turnId"]})
        receipts = [message for message in original if message["role"] == "tool"]
        declarations = [call for message in original
                        for call in message.get("toolCalls", ())]
        self.assertEqual([message["callRef"] for message in receipts], executed)
        self.assertEqual([call["callRef"] for call in declarations], executed)
        # The provider reuses call_0; the two covered steps retain their own refs.
        self.assertEqual({message["callId"] for message in receipts}, {"call_0"})
        self.assertEqual({call["id"] for call in declarations}, {"call_0"})
        self.assertTrue(all(message["content"] == TOOL_TEXT
                            for message in receipts))
        self.assertEqual((span["from"], span["to"]),
                         (1, receipts[1]["index"] + 1))
        self.assertEqual(span["toMessage"],
                         f"message:{span['historyId']}:{receipts[1]['index']}")
        body = json.loads(observed["payload"]["messages"][1]["content"]
                          .split("\n", 1)[1])
        self.assertTrue(set(executed[:2]).issubset(body["references"]))
        self.assertNotIn(executed[2], body["references"])
        expected_messages = []
        for message in original[1:6]:
            expected_message = dict(message)
            if message["role"] == "assistant":
                self.assertEqual(message["blocks"], [])
                self.assertEqual(message["content"], "")
                del expected_message["content"]
            expected_messages.append(expected_message)
        self.assertEqual(body["messages"], expected_messages)
        payload = protocol.requests[-1]["payload"]["messages"]
        self.assertEqual(payload[0], original[0])
        self.assertEqual(payload[1]["content"].count(MATERIAL), 1)
        self.assertTrue(payload[1]["content"].startswith(compaction.NOTE))
        self.assertEqual(payload[2:], original[6:])
        for message in original:
            self.assertEqual(records[f"message:{span['historyId']}:{message['index']}"],
                             message)
        for key, request in observed["requests"].items():
            expected = request
            if key == "request:" + span["summary"]:
                [(attempt_key, attempt)] = [
                    (identifier, value) for identifier, value in records.items()
                    if identifier.startswith("attempt:" + span["summary"] + ":")
                    and value["status"] == "succeeded"]
                result = {field: attempt[field] for field in ("text", "blocks", "stop")}
                expected = {**request, "result": result}
                [(request_seq, _)] = [(seq, value) for seq, value in
                                      session._journal.versions(key) if "result" in value]
                [(attempt_seq, _)] = [(seq, value) for seq, value in
                                      session._journal.versions(attempt_key)
                                      if value["status"] == "succeeded"]
                self.assertEqual(request_seq, attempt_seq)
            self.assertEqual(records[key], expected)
        changes = self._changes(session)
        for key, request in observed["requests"].items():
            if request["purpose"] != "answer":
                continue
            first_physical = next(change["value"] for change in changes
                                  if change["id"] == key)
            _, first = session._journal.versions(key)[0]
            physical_messages = []
            for message in first["messages"]:
                physical_message = copy.deepcopy(message)
                if message["role"] == "assistant" and "responseRef" in message:
                    canonical = records["request:" + message["responseRef"]]["result"]
                    original_message = records[
                        f"message:{span['historyId']}:{message['index']}"]
                    self.assertEqual(message, original_message)
                    self.assertEqual(message["content"], canonical["text"])
                    self.assertEqual(message["blocks"], canonical["blocks"])
                    del physical_message["content"]
                    del physical_message["blocks"]
                physical_messages.append(physical_message)
            self.assertEqual(first_physical,
                             {**first, "messages": physical_messages})
            expected = {**first, "compactionAttempted": True} if (
                key == "request:" + span["source"]) else first
            if "result" in request:
                expected = {**expected, "result": request["result"]}
            self.assertEqual(records[key], expected)
        adoption = next(line["changes"] for line in self._lines(session)
                        if any(change["id"] == "compaction:" + span["source"]
                               and "replacement" in change["value"]
                               for change in line["changes"]))
        business = {change["id"] for change in adoption
                    if not change["id"].startswith(("current", "node:", "branch:"))}
        self.assertEqual(business, {"compaction:" + span["source"],
                                    "request:" + span["replacement"]})

    async def test_source_read_revoked_during_summary_prevents_adoption(self):
        denied, reads = set(), []

        def authorize(access):
            if access["action"] == "read" and "tool" in access:
                reads.append(copy.deepcopy(access))
                return access["tool"]["arguments"]["q"] not in denied
            return True

        protocol = HeldSummaryProtocol()
        session, executed = self._investigation_session(
            protocol, "workflow", authorize=authorize)
        submission = await session.submit(request_id="r1", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        self.assertEqual(len(executed), 3)
        original_reads = len(reads)
        denied.add("0")
        protocol.release.set()
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "forbidden"})
        self.assertTrue(protocol.returned)
        self.assertEqual(len(protocol.requests), 4)
        self.assertEqual(len(executed), 3)
        self.assertEqual(len(reads), original_reads + 1)
        self.assertEqual(reads[-1]["tool"],
                         {"name": "fetch", "arguments": {"q": "0"}})
        self.assertEqual(reads[-1]["sources"], ["notes"])
        records = session._journal.records
        [span] = [value for key, value in records.items()
                  if key.startswith("compaction:")]
        self.assertNotIn("replacement", span)
        self.assertFalse(any("replaces" in value for key, value in records.items()
                             if key.startswith("request:")))
        [attempt] = [value for key, value in records.items()
                     if key.startswith("attempt:" + span["summary"] + ":")]
        self.assertEqual(attempt["status"], "succeeded")
        self.assertEqual(attempt["text"], SHORT_SUMMARY)
        self.assertEqual(attempt["usage"], {"input": 31, "output": 20})
        self.assertEqual(records["workflow"]["investigations"]["lookup"]["code"],
                         "forbidden")

    async def test_cancelling_inflight_summary_drops_the_late_candidate(self):
        denied, reads = set(), []

        def authorize(access):
            if access["action"] == "read" and "tool" in access:
                reads.append(copy.deepcopy(access))
                return access["tool"]["arguments"]["q"] not in denied
            return True

        protocol = HeldSummaryProtocol()
        session, executed = self._investigation_session(
            protocol, "workflow", authorize=authorize)
        submission = await session.submit(request_id="r1", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        original_reads = len(reads)
        denied.add("0")
        cancellation = asyncio.create_task(session.cancel())
        try:
            await asyncio.wait_for(protocol.cancelled.wait(), 2)
        finally:
            protocol.release.set()
        self.assertEqual(await asyncio.wait_for(cancellation, 2),
                         {"status": "cancelled"})
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        await session.when_idle()
        self.assertTrue(protocol.returned)
        self.assertEqual(len(reads), original_reads)
        self.assertEqual(len(executed), 3)
        self.assertEqual(len(protocol.requests), 4)
        records = session._journal.records
        [span] = [value for key, value in records.items()
                  if key.startswith("compaction:")]
        self.assertNotIn("replacement", span)
        self.assertFalse(any("replaces" in value for key, value in records.items()
                             if key.startswith("request:")))
        self.assertFalse(any(compaction.NOTE in value.get("content", "")
                             for key, value in records.items()
                             if key.startswith("message:")))
        self.assertEqual(records["workflow"]["investigations"]["lookup"]["code"],
                         "cancelled")

    async def test_execute_revoked_during_summary_prevents_adoption(self):
        for decision, status, code in ((False, "failed", "forbidden"),
                                       (None, "blocked", "authorization-unavailable")):
            with self.subTest(decision=decision):
                current, reads = {"execute": True}, []

                def authorize(access):
                    if access["action"] == "read" and "tool" in access:
                        reads.append(copy.deepcopy(access))
                    return current["execute"] if access["action"] == "execute" else True

                protocol = HeldSummaryProtocol()
                try:
                    session, executed = self._investigation_session(
                        protocol, "workflow", authorize=authorize)
                    submission = await session.submit(request_id="r1", content="question")
                    await asyncio.wait_for(protocol.started.wait(), 2)
                    original_reads = len(reads)
                    current["execute"] = decision
                    protocol.release.set()
                    self.assertEqual(await submission.wait(),
                                     {"status": status, "code": code})
                    self.assertEqual(len(protocol.requests), 4)
                    self.assertEqual(len(executed), 3)
                    self.assertEqual(len(reads), original_reads)
                    records = session._journal.records
                    [span] = [value for key, value in records.items()
                              if key.startswith("compaction:")]
                    self.assertNotIn("replacement", span)
                    self.assertFalse(any("replaces" in value for key, value in records.items()
                                         if key.startswith("request:")))
                    attempt = records[f"attempt:{span['summary']}:1"]
                    self.assertEqual(attempt["status"], "succeeded")
                    self.assertEqual(attempt["usage"],
                                     {"input": 31, "output": 20})
                finally:
                    protocol.release.set()
                    await self._reset()

    async def test_deadline_during_summary_prevents_adoption_before_execute(self):
        previous_clock = time_util.clock()
        clock = FakeClock()
        time_util.use_clock(clock)
        current = {"execute": True}

        def authorize(access):
            return current["execute"] if access["action"] == "execute" else True

        protocol = HeldSummaryProtocol(script=[REPLY, SHORT_SUMMARY, "unused"])
        try:
            session = self._session(protocol, limits={"timeoutMs": 60000},
                                    authorize=authorize)
            await self._closed_turn(session, protocol)
            submission = await session.submit(request_id="r2", content=QUESTION)
            await asyncio.wait_for(protocol.started.wait(), 2)
            deadline = session._journal.records["input:r2"]["deadlineAt"]
            clock.at(deadline)
            current["execute"] = False
            protocol.release.set()
            self.assertEqual(await submission.wait(),
                             {"status": "failed", "code": "deadline"})
            self.assertEqual(len(protocol.requests), 2)
            records = session._journal.records
            [span] = [value for key, value in records.items()
                      if key.startswith("compaction:")]
            self.assertNotIn("replacement", span)
            self.assertFalse(any("replaces" in value for key, value in records.items()
                                 if key.startswith("request:")))
            attempt = records[f"attempt:{span['summary']}:1"]
            self.assertEqual(attempt["status"], "succeeded")
            self.assertEqual(attempt["usage"],
                             {"input": 31, "output": 20})
        finally:
            protocol.release.set()
            time_util.use_clock(previous_clock)

    async def test_close_cancels_pending_summary_without_a_business_terminal(self):
        protocol = HeldSummaryProtocol(ignore_cancel=False)
        session, executed = self._investigation_session(protocol, "workflow")
        submission = await session.submit(request_id="r1", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        checkpoint = copy.deepcopy(session._journal.records["workflow"])
        [span] = [value for key, value in session._journal.records.items()
                  if key.startswith("compaction:")]
        attempt_key = f"attempt:{span['summary']}:1"
        original_attempt = copy.deepcopy(session._journal.records[attempt_key])
        close_offset = len(self._changes(session))
        await self.server.close()
        self.server = None
        self.assertTrue(protocol.cancelled.is_set())
        self.assertTrue(submission._task.cancelled())
        self.assertFalse(protocol.returned)
        self.assertEqual(len(protocol.requests), 4)
        self.assertEqual(len(executed), 3)
        records = session._journal.records
        [span] = [value for key, value in records.items()
                  if key.startswith("compaction:")]
        attempt = records[attempt_key]
        self.assertEqual(attempt["status"], "failed")
        self.assertEqual(attempt["error"]["code"], "stop-unknown")
        for field in ("number", "startedAt", "usage", "finalFields"):
            self.assertEqual(attempt.get(field), original_attempt.get(field))
        business = [change for change in self._changes(session)[close_offset:]
                    if not change["id"].startswith(("current", "node:", "branch:"))]
        self.assertEqual(business, [{"id": attempt_key, "value": attempt}])
        self.assertNotIn("replacement", span)
        self.assertNotIn("stop", records)
        self.assertEqual(records["input:r1"]["status"], "accepted")
        self.assertEqual(records["workflow"], checkpoint)

    async def test_close_drops_late_summary_and_keeps_cold_recoverable_checkpoint(self):
        reads = []

        def authorize(access):
            if access["action"] == "read" and "tool" in access:
                reads.append(copy.deepcopy(access))
            return True

        protocol = HeldSummaryProtocol()
        session, executed = self._investigation_session(
            protocol, "workflow", authorize=authorize)
        submission = await session.submit(request_id="r1", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        checkpoint = copy.deepcopy(session._journal.records["workflow"])
        original_reads = len(reads)
        original_attempts = {key: copy.deepcopy(value)
                             for key, value in session._journal.records.items()
                             if key.startswith("attempt:")}
        close_offset = len(self._changes(session))
        closing = asyncio.create_task(self.server.close())
        try:
            await asyncio.wait_for(protocol.cancelled.wait(), 2)
            self.assertFalse(session._input_settled("r1"))
            self.assertFalse(closing.done())
            session.safe_points()
        finally:
            protocol.release.set()
        await asyncio.wait_for(closing, 2)
        self.server = None
        self.assertTrue(protocol.returned)
        self.assertTrue(submission._task.cancelled())
        self.assertEqual(len(protocol.requests), 4)
        self.assertEqual(len(executed), 3)
        self.assertEqual(len(reads), original_reads)
        records = session._journal.records
        [span] = [value for key, value in records.items()
                  if key.startswith("compaction:")]
        self.assertNotIn("replacement", span)
        self.assertFalse(any("replaces" in value for key, value in records.items()
                             if key.startswith("request:")))
        self.assertNotIn("stop", records)
        self.assertEqual(records["input:r1"]["status"], "accepted")
        self.assertEqual(records["workflow"], checkpoint)
        self.assertTrue(all(value["status"] == "running" for key, value in records.items()
                            if key.startswith("turn:")))
        attempt_key = f"attempt:{span['summary']}:1"
        attempt = records[attempt_key]
        self.assertEqual(attempt["status"], "failed")
        self.assertEqual(attempt["error"]["code"], "stop-unknown")
        original_attempt = original_attempts[attempt_key]
        for field in ("number", "startedAt", "finalFields"):
            self.assertEqual(attempt.get(field), original_attempt.get(field))
        # Closing rejects business adoption, but the result event's metering
        # arrived before stop-unknown froze this exact attempt.
        self.assertEqual(attempt["usage"], {"input": 31, "output": 20})
        self.assertNotIn("text", attempt)
        business = [change for change in self._changes(session)[close_offset:]
                    if not change["id"].startswith(("current", "node:", "branch:"))]
        self.assertEqual(business, [{"id": attempt_key, "value": attempt}])
        frozen = copy.deepcopy(records)
        # 恢复先续做同一 summary 请求的第 2 次 attempt(D9 后半),再继续检查点。
        cold_protocol = ScriptedProtocol([SHORT_SUMMARY,
                                          tool_result(("end", '{"answer":"resumed"}'))])
        restored, cold_executed = self._investigation_session(
            cold_protocol, "workflow", session_id=session.session_id)
        self.assertEqual(restored._journal.records, frozen)
        self.assertEqual(cold_protocol.requests, [])
        self.assertTrue(restored.recover())
        resumed = await restored.submit(request_id="r1", content="ignored on replay")
        self.assertEqual(await resumed.wait(),
                         {"status": "completed", "output": {"answer": "resumed"}})
        self.assertEqual(len(cold_protocol.requests), 2)
        self.assertEqual(cold_executed, [])
        self.assertEqual(len(executed), 3)
        self.assertEqual(restored._journal.records["input:r1"]["acceptedAt"],
                         frozen["input:r1"]["acceptedAt"])
        self.assertEqual(restored._journal.records["workflow"]["state"], checkpoint["state"])
        revised = {"request:" + span["summary"]}
        for key, value in frozen.items():
            if key.startswith("compaction:") or key in revised:
                # 续做只修订这两条事实:摘要请求得到其结果,压缩记录得到采用。
                continue
            if key.startswith(("message:", "request:", "call:", "attempt:")):
                self.assertEqual(restored._journal.records[key], value)
        adopted = restored._journal.records["compaction:" + span["source"]]
        self.assertEqual(adopted["replacement"] is not None, True)
        self.assertEqual(restored._journal.records[f"attempt:{span['summary']}:2"]
                         ["status"], "succeeded")

    async def test_cold_open_keeps_original_tool_messages_after_compaction(self):
        executed = []
        tool = define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH_SCHEMA,
                           execute=lambda context: executed.append(context["callRef"])
                           or TOOL_TEXT)
        protocol = ScriptedProtocol([
            tool_result(("fetch", '{"q":"first"}')), "a" * 6000,
            SHORT_SUMMARY, "done"])
        session = self._session(protocol, tools=[tool])
        first = await session.submit(request_id="r1", content="first constraint")
        self.assertEqual((await first.wait())["status"], "completed")
        second = await session.submit(request_id="r2", content=QUESTION)
        self.assertEqual(await second.wait(), {"status": "completed", "output": "done"})
        self.assertEqual(len(protocol.requests), 4)
        self.assertEqual(len(executed), 1)
        original = session.messages(limit=200)
        self.assertTrue(any(message["role"] == "tool" for message in original["messages"]))
        self.assertFalse(any(compaction.NOTE in message["content"]
                             for message in original["messages"]))
        frozen = {key: copy.deepcopy(value) for key, value in
                  session._journal.records.items() if key.startswith("request:")}
        await self.server.close()
        self.server = None
        cold_protocol = ScriptedProtocol([])
        restored = self._session(cold_protocol, tools=[tool],
                                 session_id=session.session_id)
        self.assertEqual(restored.messages(limit=200), original)
        self.assertTrue(any(compaction.NOTE in message["content"]
                            for message in restored._history()))
        before = restored._journal.seq
        replayed = await restored.submit(request_id="r2", content="ignored on replay")
        self.assertEqual(await replayed.wait(), {"status": "completed", "output": "done"})
        self.assertEqual(restored._journal.seq, before)
        self.assertEqual(cold_protocol.requests, [])
        self.assertEqual(len(executed), 1)
        for key, request in frozen.items():
            self.assertEqual(restored._journal.records[key], request)

    async def test_adopted_compaction_rechecks_a_p1_page_after_cold_reopen(self):
        body = "Q" * 20_000
        executed = []
        formats = []
        allow = {"value": True}

        def execute(context):
            executed.append(context["callRef"])
            return body

        def to_model(value):
            formats.append(1)
            return value

        tool = define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH_SCHEMA, sources=["vault"],
                           execute=execute, to_model=to_model)

        def authorize(access):
            sources = access.get("sources") or []
            if (not allow["value"] and access.get("action") == "read"
                    and "vault" in sources):
                return False
            return True

        protocol = _P1HistoryProtocol()
        roomy = {**PROVIDER, "models": [{**ENTRY, "contextTokens": 16_000}]}
        session = self._session(protocol, tools=[tool], authorize=authorize,
                                provider=roomy)
        first = await session.submit(request_id="r1", content="q1")
        self.assertEqual(await first.wait(),
                         {"status": "completed", "output": "paged"})
        question = "u" * 36_000
        second = await session.submit(request_id="r2", content=question)
        self.assertEqual(await second.wait(),
                         {"status": "completed", "output": "done"})
        await session.when_idle()
        spans = [value for key, value in session._journal.records.items()
                 if key.startswith("compaction:") and value.get("replacement")]
        self.assertEqual(len(spans), 1)
        original = session.messages(limit=200)["messages"]
        mixed = [message for message in original
                 if message.get("role") == "assistant"
                 and {call.get("name") for call in message.get("toolCalls") or ()}
                 == {"fetch", "read_artifact"}]
        self.assertEqual(len(mixed), 1)
        receipts = [message for message in original if message.get("role") == "tool"]
        self.assertEqual(sum(message.get("name") == "fetch" for message in receipts), 2)
        self.assertEqual(sum(message.get("name") == "read_artifact"
                             and not message.get("isError") for message in receipts), 1)
        self.assertEqual(len(executed), 2)
        self.assertEqual(len(formats), 2)
        facts = session.tool_facts(
            request_id="r1",
            conversation_id=session.conversation["conversationId"])
        self.assertTrue(any(item["name"] == "read_artifact"
                            and item["status"] == "completed"
                            for item in facts["items"]))
        self.assertEqual(original[-1]["content"], "done")
        page = next(call for call in session._calls.values()
                    if call["name"] == "read_artifact" and call["status"] == "succeeded")
        self.assertEqual(page["prepared"]["artifactRef"], protocol.p1)
        producer_ref = page["producerCallRef"]
        warm_requests = len(protocol.requests)
        await self.server.close()
        self.server = None
        restored = self._session(protocol, tools=[tool], authorize=authorize,
                                 provider=roomy, session_id=session.session_id)
        self.assertEqual(restored.messages(limit=200)["messages"][-1]["content"], "done")
        cold_facts = restored.tool_facts(
            request_id="r1",
            conversation_id=restored.conversation["conversationId"])
        self.assertTrue(any(item["name"] == "read_artifact"
                            and item["status"] == "completed"
                            for item in cold_facts["items"]))
        self.assertEqual(len(executed), 2)
        self.assertEqual(len(formats), 2)
        self.assertEqual(len(protocol.requests), warm_requests)
        replayed = await restored.submit(request_id="r2", content="ignored")
        self.assertEqual(await replayed.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual(len(protocol.requests), warm_requests)
        protocol.cold = True
        continued = await restored.submit(request_id="r3", content="page-more")
        self.assertEqual(await continued.wait(),
                         {"status": "completed", "output": "continued"})
        follow = next(call for call in restored._calls.values()
                      if call.get("requestId") == "r3" and call["name"] == "read_artifact")
        self.assertEqual(follow["status"], "succeeded")
        self.assertEqual(follow["producerCallRef"], producer_ref)
        self.assertEqual(len(executed), 2)
        self.assertEqual(len(formats), 2)
        paged_requests = len(protocol.requests)
        allow["value"] = False
        with self.assertRaises(ServiceError) as messages_denied:
            restored.messages(limit=200)
        self.assertEqual(messages_denied.exception.code, "forbidden")
        with self.assertRaises(ServiceError) as facts_denied:
            restored.tool_facts(
                request_id="r1",
                conversation_id=restored.conversation["conversationId"])
        self.assertEqual(facts_denied.exception.code, "forbidden")
        denied = await restored.submit(request_id="r4", content="again")
        self.assertEqual(await denied.wait(),
                         {"status": "failed", "code": "forbidden"})
        self.assertEqual(len(protocol.requests), paged_requests)
        self.assertEqual(len(executed), 2)
        self.assertEqual(len(formats), 2)

    async def _reset(self):
        """Close the open server and hand this test a fresh volume."""
        await self.server.close()
        self.server = None
        self._temp.cleanup()
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-compaction-")
        self.data_dir = Path(self._temp.name)