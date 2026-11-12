"""Frozen assistant references through Journal and the real next model call."""

import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from solaris_agent import ServiceError
from solaris_agent.llm import estimate_input_tokens
from solaris_agent.storage import response
from solaris_agent.storage.journal import Journal, MAX_RECORD_BYTES

from .test_response_codec import serialized
from .test_response_message_codec import message_changes
from . import test_tool_response_message as tools


def payload_changes(large=False, purpose="answer"):
    changes = message_changes(large)
    original = changes[0]["value"]
    if large:
        # Include adjacent/empty blocks as well as escaped Unicode text.
        for change in changes:
            body = change["value"].get("result", change["value"])
            body["blocks"][1:1] = [{"type": "text", "text": ""},
                                   {"type": "reasoning", "text": ""}]
    request = {
        "requestRef": "next:request", "purpose": purpose,
        "owner": {"turnId": "turn:next", "submissionId": "input:next",
                  "conversationKey": "conversation:sender" if purpose == "ask"
                  else "conversation:main"},
        "historySource": copy.deepcopy(original["historySource"]),
        "messages": [{"role": "system", "content": "system"},
                     copy.deepcopy(changes[2]["value"])],
        # Both request codecs must run when the next request has a result.
        "result": copy.deepcopy(original["result"]),
    }
    changes.append({"id": "request:next:request", "value": request})
    return changes


class ResponsePayloadCodecTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-payload-codec-")
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "session.jsonl"
        self.journal = self.open_journal()

    def open_journal(self):
        journal = Journal(self.path)
        self.addCleanup(journal.close)
        return journal

    def assert_corrupt(self, operation):
        with self.assertRaises(ServiceError) as raised:
            operation()
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("corrupt-session", 503))

    def state(self):
        return (self.journal.seq, copy.deepcopy(self.journal.records),
                self.journal.snapshot(), copy.deepcopy(self.journal._versions),
                self.path.read_bytes())

    def test_whole_batch_orders_cross_turn_cross_batch_and_cold_versions(self):
        for mode in ("forward", "reverse", "cross"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temp:
                self.path = Path(temp) / "session.jsonl"
                journal = self.open_journal()
                changes = payload_changes(large=True)
                expected = copy.deepcopy(changes)
                if mode == "cross":
                    journal.append(changes[:3])
                    committed = copy.deepcopy(journal.records)
                    journal.append(changes[3:])
                    self.assertEqual({k: journal.records[k] for k in committed},
                                     committed)
                else:
                    journal.append(changes if mode == "forward"
                                   else list(reversed(changes)))
                self.assertEqual(changes, expected)
                rows = [json.loads(line) for line in
                        self.path.read_bytes().splitlines()]
                physical = next(c["value"] for row in rows
                                for c in row["changes"]
                                if c["id"] == changes[3]["id"])
                nested = expected[3]["value"]["messages"][1]
                self.assertEqual(physical["messages"][1], {
                    k: v for k, v in nested.items()
                    if k not in ("content", "blocks")})
                self.assertEqual(physical["result"], {"stop": "stop"})
                self.assertIn("resultBody", physical)
                self.assertEqual(len(list(self.path.with_suffix(
                    ".artifacts").glob("*.json"))), 1)
                self.assertTrue(all(len(line) <= MAX_RECORD_BYTES for line in
                                    self.path.read_bytes().splitlines(True)))
                seq = journal.seq
                saved = journal.snapshot()
                original_order = list(journal.records)
                revised = copy.deepcopy(changes[3])
                revised["value"]["frozenAt"] = 456
                journal.append([revised])
                latest = journal.snapshot()
                journal.close()
                complete = self.path.read_bytes()
                self.path.write_bytes(complete[:-1])
                cold = self.open_journal()
                self.assertEqual(self.path.read_bytes(), complete)
                self.assertEqual(cold.records, latest)
                self.assertEqual(list(cold.records), original_order)
                self.assertEqual(cold.seq, seq + 1)
                with mock.patch.object(response, "_read_body",
                                       side_effect=AssertionError("query IO")):
                    self.assertEqual(cold.snapshot(until_seq=seq), saved)
                    versions = cold.versions(changes[3]["id"])
                    self.assertEqual(versions, [(seq, changes[3]["value"]),
                                                (seq + 1, revised["value"])])
                    versions[0][1]["messages"][1]["blocks"].clear()
                    snapshot = cold.snapshot()
                    snapshot[changes[3]["id"]]["messages"][1]["toolCalls"].clear()
                    self.assertEqual(cold.snapshot(), latest)
                canonical = cold.records[changes[0]["id"]]["result"]["blocks"]
                restored = cold.records[changes[3]["id"]]["messages"][1]
                original = cold.records[changes[2]["id"]]
                self.assertIsNot(restored, original)
                self.assertIsNot(restored["blocks"], canonical)
                self.assertIsNot(restored["blocks"][0], canonical[0])
                restored["toolCalls"].clear()
                self.assertEqual(original, expected[2]["value"])

    def test_ask_target_and_saved_source_survive_latest_cid_replacement(self):
        changes = payload_changes(purpose="ask")
        self.journal.append(changes[:3])
        self.journal.append([
            {"id": "conversation:main", "value": {"conversationId": "new:root"}},
            changes[3]])
        self.assertNotEqual(changes[3]["value"]["owner"]["conversationKey"],
                            changes[3]["value"]["historySource"]["conversationKey"])
        saved = self.journal.snapshot()
        self.journal.close()
        self.assertEqual(self.open_journal().records, saved)

    def test_empty_and_adjacent_blocks_optional_request_id(self):
        for blocks in ([], [{"type": "text", "text": ""},
                            {"type": "text", "text": ""},
                            {"type": "reasoning", "text": ""}]):
            changes = payload_changes()
            for change in (changes[0], changes[1], changes[3]):
                body = change["value"].get("result", change["value"])
                body.update(text="", blocks=copy.deepcopy(blocks))
            for message in (changes[2]["value"],
                            changes[3]["value"]["messages"][1]):
                message.update(content="", blocks=copy.deepcopy(blocks))
                message.pop("requestId")
            self.journal.append(changes)
        expected = self.journal.snapshot()
        self.journal.close()
        self.assertEqual(self.open_journal().records, expected)

    def test_invalid_nested_references_precede_all_body_io_and_publication(self):
        mutations = [
            lambda c: c[3]["value"]["historySource"].update(conversationId="new:root"),
            lambda c: c[3]["value"]["historySource"].update(conversationKey="other"),
            lambda c: c[3]["value"].pop("historySource"),
            lambda c: c[3]["value"].update(historySource=[]),
            lambda c: c[3]["value"]["historySource"].update(conversationId=[]),
            lambda c: c[3]["value"]["messages"][1].update(turnId="turn:next"),
            lambda c: c[3]["value"]["messages"][1].update(requestId="input:next"),
            lambda c: c[3]["value"]["messages"][1].update(responseRef="missing"),
            lambda c: c[3]["value"]["messages"][1].update(responseRef=None),
            lambda c: c[3]["value"]["messages"][1].update(index=4),
            lambda c: c[3]["value"]["messages"][1].update(index=True),
            lambda c: c[3]["value"]["messages"][1].update(content="wrong"),
            lambda c: c[3]["value"]["messages"][1].update(blocks=[]),
            lambda c: c[3]["value"]["messages"][1].pop("content"),
            lambda c: c[3]["value"]["messages"][1].pop("blocks"),
            lambda c: c[3]["value"]["messages"][1].pop("requestId"),
            lambda c: c[3]["value"]["messages"][1]["toolCalls"][0].update(id="other"),
            lambda c: c[3]["value"]["messages"][1].update(callRef="other"),
            lambda c: c[3]["value"]["messages"][1]["metadata"].update(extra=1),
            lambda c: c[0]["value"]["owner"].update(turnId="wrong"),
            lambda c: c[0]["value"].update(purpose="generation"),
            lambda c: c.pop(2),
        ]
        for role in ("user", "tool", "system"):
            mutations.append(lambda c, r=role:
                             c[3]["value"]["messages"][1].update(role=r))
        for purpose in ("generation", "direct", "summary"):
            def missing_source(c, p=purpose):
                c[3]["value"].update(purpose=p)
                c[3]["value"].pop("historySource")
            mutations.append(missing_source)
        # Identical canonical bodies cannot substitute a different original ref.
        def wrong_original(c):
            c[2]["value"]["responseRef"] = "other"
            other = copy.deepcopy(c[0])
            other["id"] = "request:other"
            other["value"]["requestRef"] = "other"
            c.append(other)
        mutations.append(wrong_original)
        for number, mutate in enumerate(mutations):
            with self.subTest(case=number):
                changes = payload_changes(large=True)
                mutate(changes)
                inputs = copy.deepcopy(changes)
                before = self.state()
                with mock.patch.object(response, "_write_body",
                                       side_effect=AssertionError("body write")), \
                        mock.patch.object(response, "_read_body",
                                          side_effect=AssertionError("body read")):
                    self.assert_corrupt(lambda: self.journal.append(changes))
                self.assertEqual(changes, inputs)
                self.assertEqual(self.state(), before)
                self.assertFalse(self.path.with_suffix(".artifacts").exists())

    def test_corrupt_physical_nested_items_reject_complete_lines_and_tails(self):
        mutations = [
            lambda v: v["messages"][1].update(content=""),
            lambda v: v["messages"][1].update(blocks=[]),
            lambda v: v["messages"][1].update(responseRef="missing"),
            lambda v: v["messages"][1].update(turnId="wrong"),
            lambda v: v["messages"][1].update(role="user"),
            lambda v: v["messages"][1].update(index=4),
            lambda v: v["messages"][1].update(metadata={}),
            lambda v: v["historySource"].update(conversationId="new"),
            lambda v: v["historySource"].update(conversationKey="new"),
        ]
        self.journal.append(payload_changes())
        self.journal.close()
        good = self.path.read_bytes()
        for index, mutate in enumerate(mutations):
            for tail in (False, True):
                with self.subTest(case=index, tail=tail):
                    row = json.loads(good)
                    value = row["changes"][3]["value"]
                    mutate(value)
                    damaged = serialized(row) + (b"" if tail else b"\n")
                    self.path.write_bytes(damaged)
                    self.assert_corrupt(self.open_journal)
                    self.assertEqual(self.path.read_bytes(), damaged)
        # A torn outer JSON tail keeps the established truncation behavior.
        self.path.write_bytes(good + b'{"version":1,"seq":2,"changes":[')
        cold = self.open_journal()
        self.assertEqual(self.path.read_bytes(), good)
        self.assertEqual(cold.seq, 1)

    def test_original_message_missing_on_cold_replay_is_corrupt(self):
        self.journal.append(payload_changes())
        self.journal.close()
        row = json.loads(self.path.read_bytes())
        row["changes"].pop(2)
        damaged = serialized(row)
        self.path.write_bytes(damaged)
        self.assert_corrupt(self.open_journal)
        self.assertEqual(self.path.read_bytes(), damaged)

    def test_only_first_level_explicit_refs_are_encoded(self):
        nested = {"role": "assistant", "responseRef": "unresolved", "content": "old"}
        changes = [{"id": "request:legacy", "value": {
            "messages": [{"role": "assistant", "content": "old", "metadata": nested},
                         {"role": "user", "content": nested}],
            "summary": json.dumps(nested), "payload": {"messages": [nested]}}}]
        with mock.patch.object(response, "_write_body", side_effect=AssertionError("IO")), \
                mock.patch.object(response, "_read_body", side_effect=AssertionError("IO")):
            self.journal.append(changes)
            self.assertEqual(json.loads(self.path.read_bytes())["changes"], changes)
            self.journal.close()
            self.assertEqual(self.open_journal().records,
                             {c["id"]: c["value"] for c in changes})


class ResponsePayloadSDKTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = tools.ToolResponseMessageTests.asyncSetUp
    asyncTearDown = tools.ToolResponseMessageTests.asyncTearDown
    create = tools.ToolResponseMessageTests.create
    _channel = tools.ToolResponseMessageTests._channel
    rows = tools.ToolResponseMessageTests.rows
    declarations = tools.ToolResponseMessageTests.declarations
    assert_declaration = tools.ToolResponseMessageTests.assert_declaration
    assert_wire = tools.ToolResponseMessageTests.assert_wire

    async def test_large_main_tool_response_next_payload_budget_and_cold(self):
        for text in ('"' * 300_000, '汉🙂"\\\n' * 30_000):
            with self.subTest(body=text[:4]), mock.patch.dict(
                    tools.PROVIDER["models"][0], {"contextTokens": 2_000_000}):
                event = tools.response(("work", '{"index":0}'), text=text)
                finish = tools.response(("end", '{"answer":"small"}'), text="end")
                protocol = tools.ScriptProtocol([event, finish])
                channel = self._channel("interactive", {"maxToolCalls": 2})
                session = self.create(protocol, channel)
                self.assertEqual(await (await session.submit(
                    request_id="r1", content="go")).wait(),
                    {"status": "completed", "output": {"answer": "small"}})
                declaration, _ = self.assert_declaration(session, event)
                self.assert_wire(protocol.requests[1]["payload"]["messages"], event)
                self.assertEqual(protocol.calls, 2)
                requests = [(key, value) for key, value in session._journal.records.items()
                            if key.startswith("request:")]
                [(next_key, request)] = [(key, value) for key, value in requests
                                         if any(m.get("responseRef") == declaration["responseRef"]
                                                for m in value["messages"])]
                self.assertEqual(protocol.requests[1]["payload"]["messages"],
                                 request["messages"])
                self.assertEqual(request["contextBudget"]["estimatedInputTokens"],
                                 estimate_input_tokens(request))
                self.assertGreater(estimate_input_tokens(request), 100_000)
                for row in self.rows(session):
                    for change in row["changes"]:
                        if change["id"] == next_key:
                            [physical] = [m for m in change["value"]["messages"]
                                          if m.get("responseRef") == declaration["responseRef"]]
                            self.assertNotIn("content", physical)
                            self.assertNotIn("blocks", physical)
                path = session._journal.path
                self.assertTrue(all(len(line) <= MAX_RECORD_BYTES for line in
                                    path.read_bytes().splitlines(True)))
                saved = session._journal.snapshot()
                before = path.read_bytes()
                await self.servers[-1].close()
                cold_protocol = tools.ScriptProtocol([])
                cold = self.create(cold_protocol, channel,
                                   directory=path.parent.parent,
                                   session_id=session.session_id)
                self.assertEqual(cold._journal.records, saved)
                self.assertEqual(cold._journal.records[next_key], request)
                with mock.patch.object(response, "_read_body",
                                       side_effect=AssertionError("query IO")):
                    result = cold.response(declaration["responseRef"])
                    self.assertEqual(result["text"], event["text"])
                    self.assertEqual(result["blocks"], event["blocks"])
                    [message] = [m for m in cold.messages()["messages"]
                                 if m.get("responseRef") == declaration["responseRef"]]
                    self.assertEqual(message["content"], event["text"])
                    self.assertEqual(message["blocks"], event["blocks"])
                    self.assertEqual(cold._journal.snapshot(), saved)
                    self.assertTrue(cold._journal.versions(next_key))
                self.assertEqual(cold_protocol.calls, 0)
                self.assertEqual(path.read_bytes(), before)
