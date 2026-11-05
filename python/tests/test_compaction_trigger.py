"""Compaction trigger (F10-2a): budget gate, summary sample, one adoption commit."""

import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ModelError, create_agent_server, define_interactive_channel
from solaris_agent.core.execution import compaction

from .fakes import PRINCIPAL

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


def _request(messages, **overrides):
    """One frozen request shaped like the round's: axes, output, messages."""
    return {"origin": "interactive-turn", "purpose": "answer",
            "maxOutputTokens": 200, "messages": messages, **overrides}


class ScriptedProtocol:
    """Protocol double yielding one scripted outcome per dispatch."""

    def __init__(self, script):
        self.script = list(script)
        self.requests = []

    def stream(self, request):
        self.requests.append(request)
        return self._stream(self.script.pop(0))

    async def _stream(self, outcome):
        if isinstance(outcome, Exception):
            raise outcome
        yield {"type": "result", "text": outcome, "stop": "stop"}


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
        self.journal = _Journal()
        self.append = self.journal.append

    def history(self):
        return self._messages

    def apply_batch(self, batch):
        pass


class _Session:
    """Session double: no turn has closed, no input has settled."""

    def __init__(self, turns=()):
        self._turns = {name: {"status": status} for name, status in turns}

    def input_settled(self, _request_id):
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

    def _session(self, protocol):
        channel = define_interactive_channel(name="chat", version="1",
                                            model="prov/text",
                                            instructions="Chat briefly.")
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(channel="chat", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _lines(self, session):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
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
                    carrier, None, entry, {}, ("ref-1", request), None, None)
                self.assertEqual(result, ("ref-1", request))
                self.assertEqual(carrier.journal.batches, [])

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
                         {"status": "failed", "code": "context-budget"})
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
                                 {"status": "failed", "code": "context-budget"})
                self.assertEqual(len(protocol.requests), 2)
                changes = self._changes(session)
                self.assertNotIn("replacement", self._of(changes, "compaction:")[-1])
                self.assertFalse([value for value in self._of(changes, "request:")
                                  if "replaces" in value])
                await self._reset()

    async def test_failed_summary_gives_up_after_two_attempts(self):
        """A summary request that never returns is tried twice, then dropped."""
        protocol = ScriptedProtocol([REPLY, ModelError("transport"),
                                     ModelError("transport")])
        session = self._session(protocol)
        await self._closed_turn(session, protocol)
        submission = await session.submit(request_id="r2", content=QUESTION)
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "context-budget"})
        changes = self._changes(session)
        summary_ref = self._of(changes, "compaction:")[0]["summary"]
        attempts = [value for value in self._of(changes, "attempt:" + summary_ref)
                    if value["status"] == "failed"]
        self.assertEqual([attempt["error"]["code"] for attempt in attempts],
                         ["transport", "transport"])
        self.assertNotIn("replacement", self._of(changes, "compaction:")[-1])

    async def test_replacement_must_fit_the_budget_again(self):
        """A summary that leaves the request over budget is dropped, not adopted."""
        oversized = "\n".join(heading + "\n" + body for heading, body in
                              (("任务与约束", "c" * 20000), *_SECTIONS[1:]))
        protocol = ScriptedProtocol([REPLY, oversized])
        session = self._session(protocol)
        await self._closed_turn(session, protocol)
        submission = await session.submit(request_id="r2", content=QUESTION)
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "context-budget"})
        self.assertEqual(len(protocol.requests), 2)
        changes = self._changes(session)
        self.assertEqual(len(self._of(changes, "compaction:")), 1)
        self.assertNotIn("replacement", self._of(changes, "compaction:")[-1])

    async def _reset(self):
        """Close the open server and hand this test a fresh volume."""
        await self.server.close()
        self.server = None
        self._temp.cleanup()
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-compaction-")
        self.data_dir = Path(self._temp.name)