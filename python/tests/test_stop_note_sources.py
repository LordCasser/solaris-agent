"""Recovering the original sources of a frozen payload that carries a note.

The stop note is a projection injection, not a stored message: `source_messages`
drops it from both the frozen prefix and the rebuilt projection before the
one-to-one check, so it neither shifts the cursor nor adds a covered index.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent.core.context import compaction
from solaris_agent.core.context.compaction import source_messages
from solaris_agent.core.context.messages import (build_interactive_messages,
                                                is_stop_explanation)
from solaris_agent.definitions import define_tool
from solaris_agent.session.history import conversation_messages, snapshot

from .fakes import PRINCIPAL, make_interactive_server

CID = "conv-note"
NOTE_TEXT = "停止说明 turnId=t1 code=cancelled stopReceipts=0"


def _originals():
    return [
        {"index": 0, "role": "system", "content": "prefix"},
        {"index": 1, "role": "user", "content": "question-1", "turnId": "t1"},
        {"index": 2, "role": "assistant", "content": "answer-1", "turnId": "t1"},
        {"index": 3, "role": "user", "content": "question-2", "turnId": "t2"},
    ]


def _turns():
    return {"t1": {"turnId": "t1", "status": "cancelled", "code": "cancelled"},
            "t2": {"turnId": "t2", "status": "running"}}


def _compaction_originals():
    """A history whose tail turn follows the range the record below covers."""
    return [*_originals(),
            {"index": 4, "role": "user", "content": "question-3",
             "turnId": "t3"}]


def _compaction_turns():
    return {"t1": {"turnId": "t1", "status": "cancelled", "code": "cancelled"},
            "t3": {"turnId": "t3", "status": "running"}}


def _records(block):
    """One adopted range covering indexes 2..3, built only from its requests."""
    record = compaction.new_compaction(
        "req-source", "req-summary", compaction._span(CID, 2, 4))
    originals = _compaction_originals()
    return {
        "compaction:req-source": compaction.adopted(record, "req-replacement"),
        "request:req-source": {"purpose": "answer"},
        "request:req-summary": {"purpose": "summary",
                               "summaryFor": "req-source"},
        "request:req-replacement": {"purpose": "answer",
                                    "replaces": "req-source",
                                    "messages": [*originals[:2], block,
                                                 *originals[4:]]},
    }


class StopNoteRecognitionTests(unittest.TestCase):
    def test_only_the_generated_system_note_is_a_stop_explanation(self):
        note = {"role": "system", "content": NOTE_TEXT}
        self.assertTrue(is_stop_explanation(note))
        self.assertFalse(is_stop_explanation({"role": "user",
                                              "content": NOTE_TEXT}))
        self.assertFalse(is_stop_explanation(
            {"role": "system", "content": NOTE_TEXT + "\nmore"}))
        self.assertFalse(is_stop_explanation(
            {"role": "system",
             "content": "停止说明 turnId=t1 code=cancelled stopReceipts=many"}))
        self.assertFalse(is_stop_explanation({"role": "system",
                                              "content": "prefix"}))
        self.assertFalse(is_stop_explanation("not a message"))


class FrozenPrefixSourceTests(unittest.TestCase):
    def test_a_prefix_without_a_note_keeps_the_same_sources(self):
        originals = _originals()
        self.assertEqual(
            source_messages({}, originals,
                            build_interactive_messages(originals), CID),
            originals)

    def test_a_prefix_with_a_note_restores_every_original(self):
        originals = _originals()
        projected = build_interactive_messages(originals, _turns())
        self.assertEqual([message["role"] for message in projected],
                         ["system", "user", "assistant", "system", "user"])
        selected = source_messages({}, originals, projected, CID)
        self.assertEqual(selected, originals)
        self.assertEqual([message["index"] for message in selected],
                         [0, 1, 2, 3])

    def test_a_user_input_equal_to_the_note_text_stays_an_original(self):
        originals = _originals()
        originals[3] = {**originals[3], "content": NOTE_TEXT}
        projected = build_interactive_messages(originals, _turns())
        self.assertEqual(projected[3], {"role": "system", "content": NOTE_TEXT})
        self.assertEqual(projected[4], originals[3])
        self.assertFalse(is_stop_explanation(originals[3]))
        self.assertEqual(source_messages({}, originals, projected, CID),
                         originals)

    def test_a_truncated_prefix_stops_before_the_next_original(self):
        originals = _originals()
        note = build_interactive_messages(originals, _turns())[3]
        self.assertEqual(
            source_messages({}, originals,
                            [originals[0], originals[1], note], CID),
            originals[:2])


class CompactionSourceTests(unittest.TestCase):
    def test_a_note_keeps_the_covered_range_and_one_to_one_positions(self):
        originals = _compaction_originals()
        block = {"role": "user",
                 "content": compaction.NOTE + "\n\nprevious summary"}
        records = _records(block)
        prepared, span = compaction.project_messages(records, originals, CID)
        self.assertEqual(span["from"], 2)
        projected = build_interactive_messages(prepared, _compaction_turns())
        self.assertEqual([message["role"] for message in projected],
                         ["system", "user", "user", "system", "user"])
        self.assertTrue(is_stop_explanation(projected[3]))
        selected = source_messages(records, originals, projected, CID)
        self.assertEqual(selected, originals)
        self.assertEqual([message["index"] for message in selected],
                         [0, 1, 2, 3, 4])
        # Ending at the gap keeps the covered range and drops the tail.
        self.assertEqual(
            source_messages(records, originals, projected[:4], CID),
            originals[:4])

    def test_a_prefix_without_the_block_does_not_expand_the_covered_range(self):
        originals = _compaction_originals()
        block = {"role": "user",
                 "content": compaction.NOTE + "\n\nprevious summary"}
        records = _records(block)
        prepared, _span = compaction.project_messages(records, originals, CID)
        note = build_interactive_messages(prepared, _compaction_turns())[3]
        self.assertEqual(
            source_messages(records, originals,
                            [originals[0], originals[1], note], CID),
            originals[:2])


_SCHEMA = {"type": "object", "properties": {"word": {"type": "string"}},
           "required": ["word"]}


class _Holding:
    def __init__(self):
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def __call__(self, _context):
        self.started.set()
        await self.release.wait()
        return {"echo": "CANDIDATE-ANSWER"}


class _Script:
    def __init__(self, results):
        self.requests = []
        self._results = list(results)

    def stream(self, request):
        self.requests.append(request)
        return self._stream()

    async def _stream(self):
        yield dict(self._results.pop(0))


def _tool_result():
    return {"type": "result", "text": "", "stop": "tools",
            "toolCalls": [{"id": "call_0", "name": "echo",
                           "arguments": '{"word": "hi"}'}]}


class FrozenAnswerSourceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-stop-source-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.holding = _Holding()

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _open(self, protocol):
        self.server = make_interactive_server(
            self.data_dir, protocol, tools=["echo"],
            registered=[define_tool(name="echo", description="Echo one word.",
                                    parameters=_SCHEMA, execute=self.holding,
                                    sources=["notes"], replay="safe")])
        return self.server.create_session(channel="chat",
                                          session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    async def test_the_frozen_answer_reads_back_its_original_sources(self):
        protocol = _Script([_tool_result(),
                            {"type": "result", "text": "fresh",
                             "stop": "stop"}])
        session = self._open(protocol)
        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(self.holding.started.wait(), 1)
        queued = await session.submit(request_id="r2",
                                     content="DISCARDED-INPUT")
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.holding.release.set()
        self.assertEqual(await first.wait(), {"status": "cancelled"})
        self.assertEqual(await queued.wait(), {"status": "discarded",
                                               "code": "cancelled"})
        done = await session.submit(request_id="r3", content="question-3")
        self.assertEqual(await done.wait(), {"status": "completed",
                                             "output": "fresh"})
        [ref] = [key[len("request:"):]
                 for key, value in session._journal.records.items()
                 if key.startswith("request:")
                 and value.get("purpose") == "answer"
                 and value.get("owner", {}).get("submissionId") == "r3"]
        frozen = session._journal.records["request:" + ref]
        payload = protocol.requests[-1]["payload"]["messages"]
        self.assertEqual(frozen["messages"], payload)
        notes = [message for message in payload if is_stop_explanation(message)]
        self.assertEqual(len(notes), 1)
        turn_id = session._journal.records["input:r1"]["turnId"]
        self.assertIn(f"turnId={turn_id}", notes[0]["content"])
        self.assertTrue(notes[0]["content"].endswith("stopReceipts=1"))
        # The public read restores material through the same frozen payload.
        self.assertEqual(session.response(ref)["text"], "fresh")
        source = frozen["historySource"]
        view = snapshot(session, until_commit=source["untilCommit"])
        originals = conversation_messages(session, view,
                                          source["conversationKey"])
        selected = source_messages(view.records, originals, frozen["messages"],
                                   source["conversationId"])
        self.assertEqual(selected, originals)
        self.assertEqual([message["content"] for message in selected
                          if message["role"] == "user"],
                         ["question-1", "question-3"])
        self.assertNotIn("停止说明", json.dumps(selected, ensure_ascii=False))
        self.assertNotIn("DISCARDED-INPUT", json.dumps(selected,
                                                       ensure_ascii=False))
