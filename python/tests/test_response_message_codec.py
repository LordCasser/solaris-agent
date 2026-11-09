"""Explicit assistant references through Journal's persistence boundary."""

import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from solaris_agent import ServiceError
from solaris_agent.storage import response
from solaris_agent.storage.journal import Journal
from .test_response_codec import changes_for, large_changes, serialized


def message_changes(large=False):
    changes = large_changes() if large else changes_for()
    request = changes[0]["value"]
    request.update(
        purpose="answer",
        owner={"turnId": "turn:original", "submissionId": "input:original",
               "conversationKey": "conversation:main"},
        historySource={"branchId": None, "head": None, "untilCommit": 0,
                       "conversationKey": "conversation:main",
                       "conversationId": "old:root"},
    )
    result = request["result"]
    changes.append({
        "id": "message:old:root:3",
        "value": {"role": "assistant", "index": 3,
                  "turnId": "turn:original", "requestId": "input:original",
                  "responseRef": request["requestRef"],
                  "content": result["text"],
                  "blocks": copy.deepcopy(result["blocks"]),
                  "toolCalls": [{"id": "call:1", "name": "original",
                                 "arguments": {"value": "保留"}}],
                  "callRef": "call:original", "createdAt": 123,
                  "metadata": {"empty": [], "null": None}},
    })
    return changes


class ResponseMessageCodecTests(unittest.TestCase):
    def open_journal(self, path):
        journal = Journal(path)
        self.addCleanup(journal.close)
        return journal

    def assert_corrupt(self, operation):
        with self.assertRaises(ServiceError) as raised:
            operation()
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("corrupt-session", 503))

    def test_large_canonical_same_batch_both_orders_and_cross_batch(self):
        for mode in ("forward", "reverse", "cross"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temp:
                path = Path(temp) / "session.jsonl"
                journal = self.open_journal(path)
                changes = message_changes(large=True)
                before = copy.deepcopy(changes)
                if mode == "cross":
                    journal.append(changes[:2])
                    journal.append(changes[2:])
                else:
                    journal.append(changes if mode == "forward"
                                   else list(reversed(changes)))
                self.assertEqual(changes, before)
                expected = {c["id"]: c["value"] for c in before}
                physical = [c for row in path.read_bytes().splitlines()
                            for c in json.loads(row)["changes"]]
                message = next(c["value"] for c in physical
                               if c["id"].startswith("message:"))
                self.assertEqual(message, {k: v for k, v in before[2]["value"].items()
                                           if k not in ("content", "blocks")})
                canonical = [c for c in physical
                             if "resultBody" in c["value"]]
                self.assertEqual(len(canonical), 1)
                bodies = list(path.with_suffix(".artifacts").glob("*.json"))
                self.assertEqual(len(bodies), 1)
                self.assertEqual(bodies[0].read_bytes(),
                                 serialized({"blocks": before[0]["value"]["result"]["blocks"]}))
                message_id = before[2]["id"]
                message_seq = 2 if mode == "cross" else 1
                old = journal.snapshot()
                journal.append([{"id": message_id,
                                 "value": {**before[2]["value"], "createdAt": 456}}])
                latest = journal.snapshot()
                journal.close()
                complete = path.read_bytes()
                path.write_bytes(complete[:-1])
                cold = self.open_journal(path)
                self.assertEqual(path.read_bytes(), complete)
                self.assertEqual(cold.records, latest)
                for referrer in (before[1]["id"], message_id):
                    self.assertIsNot(cold.records[before[0]["id"]]["result"]["blocks"],
                                     cold.records[referrer]["blocks"])
                    self.assertIsNot(cold.records[before[0]["id"]]["result"]["blocks"][0],
                                     cold.records[referrer]["blocks"][0])
                self.assertEqual(list(cold.records), list(latest))
                with mock.patch.object(response, "_read_body", side_effect=AssertionError("query I/O")):
                    self.assertEqual(cold.snapshot(until_seq=message_seq), expected)
                    self.assertEqual(cold.snapshot(seqs={message_seq})[message_id], old[message_id])
                    versions = cold.versions(message_id)
                    self.assertEqual(versions[0], (message_seq, before[2]["value"]))
                    versions[0][1]["blocks"][0]["text"] = "changed version"
                    old[message_id]["blocks"].clear()
                    cold.records[message_id]["blocks"].clear()
                    snapshot = cold.snapshot()
                    snapshot[message_id]["toolCalls"].clear()
                    self.assertEqual(cold.snapshot(), latest)
                    self.assertEqual(cold.versions(message_id)[0][1], before[2]["value"])
                # Hydration copies each canonical block, rather than aliasing it.
                self.assertIsNot(cold.records[before[0]["id"]]["result"]["blocks"],
                                 cold.records[before[1]["id"]]["blocks"])

    def test_saved_lifecycle_survives_latest_conversation_replacement(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "session.jsonl"
            journal = self.open_journal(path)
            request, attempt, message = message_changes()
            journal.append([request, attempt, {
                "id": "conversation:main", "value": {"conversationId": "old:root"}}])
            journal.append([{"id": "conversation:main",
                             "value": {"conversationId": "new:root"}}, message])
            journal.close()
            cold = self.open_journal(path)
            self.assertEqual(cold.records[message["id"]], message["value"])
            self.assertEqual(cold.records["conversation:main"]["conversationId"], "new:root")

    def test_candidate_uses_whole_batch_and_identical_text_cannot_fix_owner(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "session.jsonl"
            journal = self.open_journal(path)
            request, attempt, message = message_changes()
            journal.append([request, attempt])
            original = journal.snapshot()
            original_bytes = path.read_bytes()
            other = copy.deepcopy(request)
            other["id"] = "request:other:ref"
            other["value"]["requestRef"] = "other:ref"
            other["value"]["owner"]["submissionId"] = "other:input"
            wrong_message = copy.deepcopy(message)
            wrong_message["value"]["responseRef"] = "other:ref"
            revised = copy.deepcopy(request)
            revised["value"]["owner"]["turnId"] = "other:turn"
            for batch in ([wrong_message, other], [message, revised]):
                self.assert_corrupt(lambda: journal.append(batch))
                self.assertEqual(journal.seq, 1)
                self.assertEqual(journal.snapshot(), original)
                self.assertEqual(path.read_bytes(), original_bytes)
            journal.append([message])
            journal.close()
            self.assertEqual(self.open_journal(path).records[message["id"]], message["value"])

    def test_empty_blocks_and_optional_request_id(self):
        for blocks in ([], [{"type": "text", "text": ""},
                            {"type": "reasoning", "text": ""},
                            {"type": "text", "text": ""}]):
            with self.subTest(blocks=blocks), tempfile.TemporaryDirectory() as temp:
                path = Path(temp) / "session.jsonl"
                journal = self.open_journal(path)
                changes = message_changes()
                for change in changes[:2]:
                    result = change["value"].get("result", change["value"])
                    result.update(text="", blocks=copy.deepcopy(blocks))
                changes[2]["value"].update(content="", blocks=copy.deepcopy(blocks))
                changes[2]["value"].pop("requestId")
                journal.append(changes)
                expected = journal.snapshot()
                journal.close()
                self.assertEqual(self.open_journal(path).records, expected)

    def test_invalid_batch_rejected_before_any_body_write(self):
        mutations = [
            lambda c: c[2].update(id="message:other:3"),
            lambda c: c[2].update(id="message:old:root:03"),
            lambda c: c[2].update(id="message:old:root"),
            lambda c: c[2].update(id="message::3"),
            lambda c: c[2]["value"].update(turnId="other"),
            lambda c: c[2]["value"].update(turnId=""),
            lambda c: c[2]["value"].update(requestId="other"),
            lambda c: c[2]["value"].update(responseRef="other"),
            lambda c: c[2]["value"].update(responseRef=""),
            lambda c: c[2]["value"].update(responseRef=None),
            lambda c: c[2]["value"].update(content="different"),
            lambda c: c[2]["value"].update(blocks=[]),
            lambda c: c[2]["value"].pop("blocks"),
            lambda c: c[2]["value"].pop("content"),
            lambda c: c[0]["value"]["historySource"].update(conversationKey="other"),
            lambda c: c[0]["value"]["historySource"].update(conversationId="other"),
            lambda c: c[0]["value"].pop("historySource"),
        ]
        for field in ("turnId", "submissionId", "conversationKey"):
            for value in (None, "", 7):
                mutations.append(lambda c, f=field, v=value: c[0]["value"]["owner"].update({f: v}))
        for purpose in ("ask", "summary", "direct", "generation"):
            mutations.append(lambda c, p=purpose: c[0]["value"].update(purpose=p))
        for role in ("user", "tool", "system"):
            mutations.append(lambda c, r=role: c[2]["value"].update(role=r))
        for index in (True, -1, 1.0, "3", 9007199254740992, 4):
            mutations.append(lambda c, i=index: c[2]["value"].update(index=i))
        for number, mutate in enumerate(mutations):
            with self.subTest(case=number), tempfile.TemporaryDirectory() as temp:
                path = Path(temp) / "session.jsonl"
                journal = self.open_journal(path)
                changes = message_changes(large=True)
                mutate(changes)
                before = copy.deepcopy(changes)
                with mock.patch.object(response, "_write_body", side_effect=AssertionError("body write before validation")):
                    self.assert_corrupt(lambda: journal.append(changes))
                self.assertEqual(changes, before)
                self.assertEqual((journal.seq, journal.records, journal.snapshot(), journal._versions), (0, {}, {}, {}))
                self.assertEqual(path.read_bytes(), b"")
                self.assertFalse(path.with_suffix(".artifacts").exists())

    def test_corrupt_complete_lines_and_tails_preserve_bytes(self):
        mutations = [
            lambda c: c[2]["value"].update(responseRef="other"),
            lambda c: c[2]["value"].update(turnId="other"),
            lambda c: c[2]["value"].update(requestId="other"),
            lambda c: c[2]["value"].update(index=True),
            lambda c: c[2].update(id="message:other:3"),
            lambda c: c[2]["value"].update(role="user"),
            lambda c: c[2]["value"].update(content=""),
            lambda c: c[2]["value"].update(blocks=[]),
            lambda c: c[0]["value"]["owner"].update(submissionId="other"),
            lambda c: c[0]["value"]["historySource"].update(conversationId="other"),
            lambda c: c[0]["value"]["historySource"].update(conversationKey="other"),
            lambda c: c[0]["value"].update(purpose="ask"),
        ]
        for number, mutate in enumerate(mutations):
            for tail in (False, True):
                with self.subTest(case=number, tail=tail), tempfile.TemporaryDirectory() as temp:
                    path = Path(temp) / "session.jsonl"
                    journal = self.open_journal(path)
                    journal.append(message_changes())
                    journal.close()
                    row = json.loads(path.read_bytes())
                    mutate(row["changes"])
                    damaged = serialized(row) + (b"" if tail else b"\n")
                    path.write_bytes(damaged)
                    self.assert_corrupt(lambda: Journal(path))
                    self.assertEqual(path.read_bytes(), damaged)

    def test_unreferenced_messages_and_nested_payloads_remain_opaque(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "session.jsonl"
            journal = self.open_journal(path)
            legacy = [
                {"id": "message:legacy:0", "value": {"role": "assistant", "content": {"old": True}}},
                {"id": "message:legacy:1", "value": {"role": "assistant", "content": "old", "blocks": "opaque"}},
                {"id": "request:legacy", "value": {
                    "messages": [
                        {"role": "user", "content": "old", "metadata": {
                            "responseRef": "unresolved"}},
                        {"role": "assistant", "content": "old",
                         "blocks": "opaque"},
                    ],
                    "metadata": {"messages": [{"responseRef": "unresolved"}]},
                    "content": {"responseRef": "unresolved", "blocks": "opaque"},
                    "summary": "responseRef: unresolved",
                }},
                {"id": "input:legacy", "value": {"responseRef": "unresolved", "output": "old"}},
                {"id": "workflow", "value": {"requests": {"legacy": {
                    "text": "old", "metadata": {"responseRef": "unresolved"},
                }}}},
            ]
            with mock.patch.object(response, "_write_body", side_effect=AssertionError("body I/O")) as write_body, mock.patch.object(response, "_read_body", side_effect=AssertionError("body I/O")) as read_body:
                before = copy.deepcopy(legacy)
                journal.append(legacy)
                self.assertEqual(legacy, before)
                self.assertEqual(json.loads(path.read_bytes())["changes"], legacy)
                original_bytes = path.read_bytes()
                original = journal.snapshot()
                original_order = list(journal.records)
                original_versions = {key: journal.versions(key) for key in original}
                for role in ("user", "tool", "system"):
                    with self.subTest(role=role):
                        invalid = copy.deepcopy(legacy[2])
                        invalid["value"]["messages"][0].update(
                            role=role, responseRef="unresolved")
                        self.assert_corrupt(lambda: journal.append([invalid]))
                        self.assertEqual(journal.seq, 1)
                        self.assertEqual(journal.records, original)
                        self.assertEqual(journal.snapshot(), original)
                        self.assertEqual(path.read_bytes(), original_bytes)
                        write_body.assert_not_called()
                        read_body.assert_not_called()
                invalid = copy.deepcopy(legacy[4])
                invalid["value"]["requests"]["legacy"]["responseRef"] = "unresolved"
                self.assert_corrupt(lambda: journal.append([invalid]))
                self.assertEqual(journal.seq, 1)
                self.assertEqual(list(journal.records), original_order)
                self.assertEqual(journal.records, original)
                self.assertEqual(journal.snapshot(), original)
                self.assertEqual(list(journal.snapshot()), original_order)
                self.assertEqual(
                    {key: journal.versions(key) for key in original},
                    original_versions,
                )
                self.assertEqual(path.read_bytes(), original_bytes)
                write_body.assert_not_called()
                read_body.assert_not_called()
                journal.close()
                self.assertEqual(self.open_journal(path).snapshot(), original)
                write_body.assert_not_called()
                read_body.assert_not_called()
