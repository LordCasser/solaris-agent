"""Stop-explanation projection for the turn that follows a cancelled one.

The note is a model-payload projection of persisted turn facts. It is not a
committed message, a forged assistant answer, or a replay of discarded input.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent.core.context.messages import build_interactive_messages
from solaris_agent.definitions import define_tool
from solaris_agent.session.history import context, snapshot

from .fakes import PRINCIPAL, FakeProtocol, make_interactive_server


def _bytes(messages) -> bytes:
    return json.dumps(messages, ensure_ascii=False,
                      separators=(",", ":")).encode("utf-8")


def _history():
    return [
        {"index": 0, "role": "system", "content": "prefix"},
        {"index": 1, "role": "user", "content": "question-1", "turnId": "t1"},
        {"index": 2, "role": "assistant", "content": "partial", "turnId": "t1",
         "responseRef": "req-1",
         "blocks": [{"type": "reasoning", "text": "think"},
                    {"type": "text", "text": "partial"}],
         "toolCalls": [{"callRef": "c1", "id": "call_1", "name": "echo",
                        "arguments": "{}"}]},
        {"index": 3, "role": "tool",
         "content": ("{\"error\":{\"code\":\"cancelled\","
                     "\"message\":\"Tool error: cancelled.\","
                     "\"details\":{\"phase\":\"execute\"}}}"),
         "turnId": "t1", "callRef": "c1", "callId": "call_1", "name": "echo",
         "isError": True},
        {"index": 4, "role": "user", "content": "question-3", "turnId": "t2"},
    ]


def _turns():
    return {
        "t1": {"turnId": "t1", "requestId": "r1", "status": "cancelled",
               "code": "cancelled", "output": "CANDIDATE-ANSWER"},
        "t2": {"turnId": "t2", "requestId": "r3", "status": "running"},
    }


def _calls():
    return {"c1": {"callRef": "c1", "turnId": "t1", "status": "failed",
                   "error": {"code": "cancelled",
                             "message": "Tool error: cancelled.",
                             "details": {"phase": "execute"}}}}


class StopExplanationTests(unittest.TestCase):
    def test_cancelled_turn_projects_one_stop_note_and_keeps_identity(self):
        history = _history()
        projected = build_interactive_messages(history, _turns(), _calls())
        self.assertEqual([message["role"] for message in projected],
                         ["system", "user", "assistant", "tool", "system",
                          "user"])
        note = projected[4]
        self.assertEqual(note, {
            "role": "system",
            "content": "停止说明 turnId=t1 code=cancelled stopReceipts=1"})
        self.assertNotIn("CANDIDATE-ANSWER", note["content"])
        self.assertNotIn("DISCARDED-INPUT", _bytes(projected).decode())
        self.assertEqual(projected[:4], history[:4])
        self.assertEqual(projected[5], history[4])
        self.assertEqual(projected[2]["blocks"], history[2]["blocks"])
        self.assertEqual(projected[2]["responseRef"], "req-1")
        self.assertEqual(history, _history())

    def test_normal_and_unclosed_history_have_no_stop_note(self):
        history = _history()
        completed = {"t1": {**_turns()["t1"], "status": "completed",
                            "code": "cancelled"},
                     "t2": _turns()["t2"]}
        failed = {"t1": {**_turns()["t1"], "status": "failed",
                         "code": "result-unknown"},
                  "t2": _turns()["t2"]}
        running = {"t1": {**_turns()["t1"], "status": "running"},
                   "t2": _turns()["t2"]}
        unpaired = _history()
        unpaired.pop(3)
        self.assertEqual(build_interactive_messages(history), history)
        self.assertEqual(build_interactive_messages(history, completed), history)
        self.assertEqual(build_interactive_messages(history, failed), history)
        self.assertEqual(build_interactive_messages(history, running), history)
        self.assertEqual(build_interactive_messages(unpaired, _turns()), unpaired)
        self.assertEqual([message["role"] for message in
                          build_interactive_messages(history[:2], _turns())],
                         ["system", "user"])

    def test_details_receipt_counts_by_call_error_not_body(self):
        history = [
            {"role": "system", "content": "prefix"},
            {"role": "assistant", "turnId": "t1", "content": "",
             "toolCalls": [
                 {"callRef": "stop-json", "id": "a", "name": "echo",
                  "arguments": "{}"},
                 {"callRef": "stop-text", "id": "b", "name": "echo",
                  "arguments": "{}"},
                 {"callRef": "other", "id": "c", "name": "echo",
                  "arguments": "{}"},
                 {"callRef": "ok", "id": "d", "name": "echo",
                  "arguments": "{}"},
                 {"callRef": "orphan", "id": "e", "name": "echo",
                  "arguments": "{}"},
             ]},
            {"role": "tool", "turnId": "t1", "callRef": "stop-json",
             "callId": "a", "name": "echo", "isError": True,
             "content": ("{\"error\":{\"code\":\"cancelled\","
                         "\"details\":{\"why\":\"x\"}}}")},
            {"role": "tool", "turnId": "t1", "callRef": "stop-text",
             "callId": "b", "name": "echo", "isError": True,
             "content": "Tool error: cancelled."},
            {"role": "tool", "turnId": "t1", "callRef": "other",
             "callId": "c", "name": "echo", "isError": True,
             "content": ("{\"error\":{\"code\":\"cancelled\","
                         "\"details\":{\"why\":\"x\"}}}")},
            {"role": "tool", "turnId": "t1", "callRef": "ok",
             "callId": "d", "name": "echo", "isError": False,
             "content": "ok"},
            {"role": "tool", "turnId": "t1", "callRef": "orphan",
             "callId": "e", "name": "echo", "isError": True,
             "content": ("{\"error\":{\"code\":\"cancelled\","
                         "\"details\":{\"why\":\"x\"}}}")},
            {"role": "user", "turnId": "t2", "content": "next"},
        ]
        calls = {
            "stop-json": {"callRef": "stop-json",
                          "error": {"code": "cancelled",
                                    "details": {"why": "x"}}},
            "stop-text": {"callRef": "stop-text",
                          "error": {"code": "cancelled"}},
            "other": {"callRef": "other",
                      "error": {"code": "tool-failed",
                                "details": {"why": "x"}}},
            "ok": {"callRef": "ok", "error": {"code": "cancelled"}},
        }
        turns = {"t1": {"turnId": "t1", "status": "cancelled"},
                 "t2": {"turnId": "t2", "status": "running"}}
        projected = build_interactive_messages(history, turns, calls)
        note = next(message for message in projected[1:]
                    if message["role"] == "system")
        self.assertEqual(note["content"],
                         "停止说明 turnId=t1 code=cancelled stopReceipts=2")

    def test_only_the_adjacent_cancelled_turn_is_explained(self):
        history = [
            {"role": "system", "content": "prefix"},
            {"role": "user", "content": "old", "turnId": "t0"},
            {"role": "user", "content": "mid", "turnId": "t1"},
            {"role": "user", "content": "new", "turnId": "t2"},
        ]
        turns = {
            "t0": {"turnId": "t0", "status": "cancelled"},
            "t1": {"turnId": "t1", "status": "cancelled"},
            "t2": {"turnId": "t2", "status": "running"},
        }
        projected = build_interactive_messages(history, turns)
        notes = [message for message in projected[1:]
                 if message["role"] == "system"]
        self.assertEqual([message["content"] for message in notes],
                         ["停止说明 turnId=t1 code=cancelled stopReceipts=0"])
        turns["t1"] = {"turnId": "t1", "status": "completed"}
        self.assertEqual(build_interactive_messages(history, turns), history)

    def test_rebuilding_the_same_history_is_byte_identical(self):
        history = _history()
        turns = _turns()
        first = build_interactive_messages(history, turns, _calls())
        second = build_interactive_messages(history, turns, _calls())
        self.assertEqual(_bytes(first), _bytes(second))
        self.assertIsNot(first, second)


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


def _tool_result():
    return {"type": "result", "text": "", "stop": "tools",
            "toolCalls": [{"id": "call_0", "name": "echo",
                           "arguments": '{"word": "hi"}'}]}


class _Script:
    def __init__(self, results):
        self.calls = 0
        self.requests = []
        self._results = list(results)

    def stream(self, request):
        self.calls += 1
        self.requests.append(request)
        return self._stream()

    async def _stream(self):
        yield dict(self._results.pop(0))


class ColdStopExplanationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-stop-note-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.holding = _Holding()

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _tool(self):
        return define_tool(name="echo", description="Echo one word.",
                           parameters=_SCHEMA, execute=self.holding,
                           sources=["notes"], replay="safe")

    def _open(self, protocol, session_id):
        self.server = make_interactive_server(
            self.data_dir, protocol, tools=["echo"], registered=[self._tool()])
        return self.server.create_session(channel="chat", session_id=session_id,
                                          principal=PRINCIPAL)

    async def test_cold_reopen_projects_the_same_stop_note(self):
        session_id = str(uuid4())
        session = self._open(_Script([_tool_result(),
                                      {"type": "result", "text": "CANDIDATE-ANSWER",
                                       "stop": "stop"}]), session_id)
        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(self.holding.started.wait(), 1)
        queued = await session.submit(request_id="r2", content="DISCARDED-INPUT")
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.holding.release.set()
        self.assertEqual(await first.wait(), {"status": "cancelled"})
        self.assertEqual(await queued.wait(), {"status": "discarded",
                                               "code": "cancelled"})
        await self.server.close()
        self.server = None
        protocol = FakeProtocol(text="fresh")
        restored = self._open(protocol, session_id)
        done = await restored.submit(request_id="r3", content="question-3")
        self.assertEqual(await done.wait(), {"status": "completed",
                                             "output": "fresh"})
        payload = protocol.requests[0]["payload"]["messages"]
        notes = [message for message in payload
                 if message.get("role") == "system" and message is not payload[0]]
        self.assertEqual(len(notes), 1)
        turn_id = restored._journal.records["input:r1"]["turnId"]
        self.assertEqual(notes[0]["content"],
                         f"停止说明 turnId={turn_id} code=cancelled "
                         "stopReceipts=1")
        self.assertNotIn("responseRef", notes[0])
        body = _bytes(payload).decode()
        self.assertNotIn("DISCARDED-INPUT", body)
        self.assertNotIn("CANDIDATE-ANSWER", body)
        self.assertNotIn("question-1", notes[0]["content"])
        public = "\n".join(message.get("content", "")
                           for message in restored.messages()["messages"])
        self.assertNotIn(turn_id, public)
        self.assertNotIn("DISCARDED-INPUT", public)
        frozen = next(value for key, value in restored._journal.records.items()
                      if key.startswith("request:")
                      and value.get("owner", {}).get("submissionId") == "r3"
                      and value.get("purpose") == "answer")
        self.assertEqual(frozen["messages"], payload)
        await self.server.close()
        self.server = None
        reopened = self._open(FakeProtocol(), session_id)
        source = frozen["historySource"]
        view = snapshot(reopened, until_commit=source["untilCommit"])
        prepared = context(reopened, view=view)
        turns = {value["turnId"]: value for key, value in view.records.items()
                 if key.startswith("turn:") and isinstance(value, dict)
                 and isinstance(value.get("turnId"), str)}
        calls = {value["callRef"]: value
                 for key, value in view.records.items()
                 if key.startswith("call:") and isinstance(value, dict)
                 and isinstance(value.get("callRef"), str)}
        rebuilt = build_interactive_messages(prepared.messages, turns, calls)
        self.assertEqual(_bytes(rebuilt), _bytes(frozen["messages"]))
        self.assertEqual(_bytes(build_interactive_messages(
            prepared.messages, turns, calls)), _bytes(rebuilt))
