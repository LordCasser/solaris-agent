"""Interactive channel tests: history, followUp queue, messages, stop cascades."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ModelError, ServiceError, define_interactive_channel
from solaris_agent.core.surface import activity

from .fakes import (FakeProtocol, PRINCIPAL, make_interactive_server, make_server)


class GatedProtocol:
    """Protocol double holding each call until released, yielding queued texts."""

    def __init__(self, texts):
        self.calls = 0
        self.requests = []
        self._texts = list(texts)
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    def stream(self, request):
        self.calls += 1
        self.requests.append(request)
        return self._stream()

    async def _stream(self):
        self.started.set()
        await self.release.wait()
        yield {"type": "result", "text": self._texts.pop(0), "stop": "stop"}


async def _crash_during_interrupt(directory, session_id, cut):
    """Child-process writer; exit without running any Session cleanup."""
    import os
    from solaris_agent import define_tool
    from .test_interrupt_in_turn import HeldAnswer
    calls = [{"id": ident, "name": "echo", "arguments": "{}"} for ident in ("a", "b")]
    protocol = HeldAnswer([{"type": "result", "text": "", "stop": "tools", "toolCalls": calls}])
    tool = define_tool(name="echo", description="Echo.", parameters={"type": "object"}, execute=lambda _: "ok")
    session = make_interactive_server(Path(directory), protocol, tools=["echo"], registered=[tool]).create_session(
        channel="chat", session_id=session_id, principal=PRINCIPAL)
    await session.submit(request_id="root", content="question")
    await protocol.started.wait()
    journal = session._journal
    append = journal.append
    def boundary(batch):
        point = None
        for change in batch:
            key, value = change["id"], change["value"]
            if key == "input:fix":
                point = "effect" if value["status"] == "pending" else "claimed"
            elif key.startswith("request:"):
                point = "candidates" if "result" in value else "frozen"
            elif key.startswith("attempt:") and value["status"] == "pending" and point is None:
                point = "registered"
        if point and cut == "half-" + point:
            with journal.path.open("ab", buffering=0) as writer:
                writer.write(b'{"version":1,"seq":')
                os.fsync(writer.fileno())
            os._exit(71)
        seq = append(batch)
        if point == cut:
            os._exit(71)
        return seq
    journal.append = boundary
    await session.submit(request_id="fix", content="correct", mode="interrupt", turn_id=session._inputs["root"]["turnId"])
    protocol.release.set()
    await session.when_idle()


class InteractiveTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-interactive-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _server(self, protocol, **assembly):
        self.server = make_interactive_server(self.data_dir, protocol, **assembly)
        return self.server

    def _create(self, protocol, **assembly):
        server = self._server(protocol, **assembly)
        return server.create_session(channel="chat", session_id=str(uuid4()),
                                     principal=PRINCIPAL)

    def _changes(self, session):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        self.assertTrue(path.exists())
        return [change for line in path.read_text(encoding="utf-8").splitlines()
                for change in json.loads(line)["changes"]]

    def _batches(self, session):
        """The committed journal rows of one session, each as its change list."""
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [json.loads(line)["changes"]
                for line in path.read_text(encoding="utf-8").splitlines()]

    @staticmethod
    def _values(changes, identifier):
        return [change["value"] for change in changes if change["id"] == identifier]

    @staticmethod
    def _turns(changes, request_id):
        return [change["value"] for change in changes
                if change["id"].startswith("turn:")
                and change["value"]["requestId"] == request_id]

    async def test_hard_process_exit_at_each_interrupt_commit(self):
        import sys
        from solaris_agent import define_tool
        writer = ("import asyncio, sys; from tests.test_interactive import _crash_during_interrupt; "
                  "asyncio.run(_crash_during_interrupt(*sys.argv[1:]))")
        for cut in ("half-effect", "effect", "half-claimed", "claimed", "frozen", "registered", "candidates"):
            with self.subTest(cut=cut):
                session_id = str(uuid4())
                child = await asyncio.create_subprocess_exec(sys.executable, "-c", writer,
                    str(self.data_dir), session_id, cut, cwd=Path(__file__).resolve().parents[1],
                    stderr=asyncio.subprocess.PIPE)
                _, stderr = await asyncio.wait_for(child.communicate(), 10)
                self.assertEqual(child.returncode, 71, stderr.decode())
                calls = []
                tool = define_tool(name="echo", description="Echo.", parameters={"type": "object"},
                                   execute=lambda ctx: calls.append(ctx) or "ok")
                protocol = FakeProtocol()
                server = self._server(protocol, tools=["echo"], registered=[tool])
                session = server.open_session(channel="chat", session_id=session_id, principal=PRINCIPAL)
                seq = session._journal.seq
                if cut == "half-effect":
                    self.assertIsNone(session.find_input("fix"))
                    handle = await session.submit(request_id="root", content="retry")
                else:
                    handle = await session.submit(request_id="fix", content="retry")
                self.assertEqual((session._journal.seq, protocol.calls), (seq, 0))
                session.recover()
                session.recover()
                result = await asyncio.wait_for(handle.wait(), 2)
                if cut in ("registered", "half-effect"):
                    self.assertEqual(result["code"], "result-unknown")
                    self.assertEqual(protocol.calls, 0)
                else:
                    self.assertEqual(result, {"status": "completed", "output": "answer"})
                    self.assertEqual(protocol.calls, 1)
                self.assertEqual(len(calls), 2 if cut == "candidates" else 0)
                await server.close()
                self.server = None

    async def test_two_rounds_keep_history_in_the_request_payload(self):
        protocol = FakeProtocol(texts=["reply-1", "reply-2"])
        session = self._create(protocol)
        first = await session.submit(request_id="r1", content="question-1")
        self.assertEqual(await first.wait(), {"status": "completed", "output": "reply-1"})
        second = await session.submit(request_id="r2", content="question-2")
        self.assertEqual(await second.wait(), {"status": "completed", "output": "reply-2"})
        self.assertEqual(protocol.calls, 2)
        payload = protocol.requests[1]["payload"]["messages"]
        self.assertEqual([message["role"] for message in payload],
                         ["system", "user", "assistant", "user"])
        self.assertEqual([message["content"] for message in payload[1:]],
                         ["question-1", "reply-1", "question-2"])
        self.assertEqual(sum("Chat briefly." in message["content"]
                             for message in payload), 1)
        view = session.view()
        self.assertEqual((view["kind"], view["status"]), ("interactive", "completed"))

    async def test_creation_writes_the_conversation_prefix_in_the_first_batch(self):
        session = self._create(FakeProtocol())
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        records = [json.loads(line)
                   for line in path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual([record["seq"] for record in records], [1])
        ids = [change["id"] for change in records[0]["changes"]]
        self.assertEqual(ids[0], "session")
        self.assertEqual(len([key for key in ids if key.startswith("message:")]), 1)
        prefix = records[0]["changes"][2]["value"]
        self.assertEqual((prefix["index"], prefix["role"]), (0, "system"))
        self.assertIn("<baseline_conduct>", prefix["content"])

    async def test_followup_queues_and_runs_in_fifo_order(self):
        protocol = GatedProtocol(["reply-1", "reply-2"])
        session = self._create(protocol)
        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        second = await session.submit(request_id="r2", content="question-2")
        mid = self._values(self._changes(session), "input:r2")
        self.assertEqual([value["status"] for value in mid], ["queued"])
        self.assertEqual(protocol.calls, 1)
        protocol.release.set()
        self.assertEqual(await first.wait(), {"status": "completed", "output": "reply-1"})
        self.assertEqual(await second.wait(), {"status": "completed", "output": "reply-2"})
        changes = self._changes(session)
        # 终态归 turn:排队输入只留投递态,完成结果写在它启动时新建的 turn 上。
        self.assertEqual([value["status"] for value in self._values(changes, "input:r2")],
                         ["queued", "accepted"])
        self.assertEqual(self._turns(changes, "r2")[-1]["status"], "completed")
        ended = self._turns(changes, "r1")[-1]["endedAt"]
        started = self._turns(changes, "r2")[-1]["startedAt"]
        self.assertLessEqual(ended, started)
        page = session.messages()
        self.assertEqual([message["content"] for message in page["messages"]],
                         ["question-1", "reply-1", "question-2", "reply-2"])
        payload = protocol.requests[1]["payload"]["messages"]
        self.assertEqual([message["role"] for message in payload],
                         ["system", "user", "assistant", "user"])

    async def test_a_queued_input_has_no_turn_and_discarding_it_creates_none(self):
        """D2-1: queueing is a delivery state; only inclusion opens a turn."""
        protocol = GatedProtocol(["hold"])
        session = self._create(protocol)
        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        second = await session.submit(request_id="r2", content="question-2")
        changes = self._changes(session)
        queued = self._values(changes, "input:r2")[-1]
        self.assertEqual(queued["status"], "queued")
        self.assertNotIn("turnId", queued)
        self.assertEqual(self._turns(changes, "r2"), [])
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        await first.wait()
        self.assertEqual(await second.wait(), {"status": "discarded",
                                               "code": "cancelled"})
        changes = self._changes(session)
        self.assertEqual(self._values(changes, "input:r2")[-1]["status"], "discarded")
        self.assertEqual(self._turns(changes, "r2"), [],
                         "丢弃未纳入的输入不产生 turn")

    async def test_the_start_batch_creates_the_turn_and_binds_its_input(self):
        """D2-2: the turn, the input binding and its message commit together."""
        protocol = GatedProtocol(["reply-1", "reply-2"])
        session = self._create(protocol)
        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        second = await session.submit(request_id="r2", content="question-2")
        protocol.release.set()
        await first.wait()
        await second.wait()
        start = next(changes for changes in self._batches(session)
                     if any(change["id"] == "input:r2"
                            and change["value"]["status"] == "accepted"
                            for change in changes))
        turn = next(change["value"] for change in start
                    if change["id"].startswith("turn:"))
        bound = next(change["value"] for change in start
                     if change["id"] == "input:r2")
        message = next(change["value"] for change in start
                       if change["id"].startswith("message:"))
        self.assertEqual(turn["status"], "running")
        self.assertEqual(bound["turnId"], turn["turnId"])
        self.assertEqual((message["role"], message["turnId"], message["content"]),
                         ("user", turn["turnId"], "question-2"))

    async def test_the_turn_owns_the_terminal_and_the_input_only_delivers(self):
        """D2-3: no outcome is copied onto the input; the turn states it."""
        session = self._create(FakeProtocol(text="answer-1"))
        done = await session.submit(request_id="r1", content="question-1")
        self.assertEqual(await done.wait(),
                         {"status": "completed", "output": "answer-1"})
        changes = self._changes(session)
        self.assertEqual([value["status"] for value in self._values(changes, "input:r1")],
                         ["accepted"])
        self.assertFalse({"output", "code"} & set(self._values(changes, "input:r1")[-1]))
        turn_id = session._journal.records["input:r1"]["turnId"]
        turn = session._journal.records["turn:" + turn_id]
        self.assertEqual((turn["status"], turn["output"]), ("completed", "answer-1"))
        [request_key] = [key for key, value in session._journal.records.items()
                     if key.startswith("request:")
                     and value.get("purpose") == "answer"
                     and value.get("owner") == {
                         "turnId": turn_id, "submissionId": "r1",
                         "conversationKey": "conversation:main"}
                     and "result" in value]
        reference = request_key.removeprefix("request:")
        self.assertEqual(turn["responseRef"], reference)
        [terminal] = [batch for batch in self._batches(session)
                      if any(change["id"] == "turn:" + turn_id
                             and change["value"]["status"] == "completed"
                             for change in batch)]
        physical_turn = next(change["value"] for change in terminal
                             if change["id"] == "turn:" + turn_id)
        self.assertEqual(physical_turn["responseRef"], reference)
        self.assertNotIn("output", physical_turn)
        self.assertEqual(physical_turn,
                         {key: value for key, value in turn.items()
                          if key != "output"})
        [assistant] = [change for change in terminal
                       if change["id"].startswith("message:")
                       and change["value"]["role"] == "assistant"]
        logical_assistant = session._journal.records[assistant["id"]]
        self.assertEqual(assistant["value"]["responseRef"], reference)
        self.assertEqual(assistant["value"]["turnId"], turn_id)
        self.assertNotIn("content", assistant["value"])
        self.assertNotIn("blocks", assistant["value"])
        self.assertEqual(assistant["value"],
                         {key: value for key, value in logical_assistant.items()
                          if key not in ("content", "blocks")})
        await self.server.close()
        self.server = None
        failed = self._create(FakeProtocol(error=ModelError("model-auth")))
        done = await failed.submit(request_id="r1", content="question-1")
        self.assertEqual(await done.wait(),
                         {"status": "failed", "code": "model-auth", "retryable": False})
        changes = self._changes(failed)
        self.assertEqual({value["status"] for value in self._values(changes, "input:r1")},
                         {"accepted"})
        self.assertNotIn("code", self._values(changes, "input:r1")[-1])
        turn = self._turns(changes, "r1")[-1]
        self.assertEqual((turn["status"], turn["code"]), ("failed", "model-auth"))

    async def test_wait_after_cancel_reads_the_turn_even_after_reopen(self):
        """D2-4: the cancelled outcome lives on the turn, live and replayed."""
        protocol = GatedProtocol(["ignored"])
        session = self._create(protocol)
        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await first.wait(), {"status": "cancelled"})
        changes = self._changes(session)
        self.assertEqual([value["status"] for value in self._values(changes, "input:r1")],
                         ["accepted"])
        self.assertEqual(self._turns(changes, "r1")[-1]["status"], "cancelled")
        listing = activity.session_activity(dict(session._journal.records), 1)["requests"]
        self.assertEqual([item["status"] for item in listing], ["cancelled"],
                         "活动读取按 turn 判定 stop 状态")
        await self.server.close()
        self.server = None
        reopened = self._server(FakeProtocol())
        restored = reopened.create_session(channel="chat",
                                           session_id=session.session_id,
                                           principal=PRINCIPAL)
        self.assertEqual(restored.view()["status"], "cancelled")
        again = await restored.submit(request_id="r1", content="question-1")
        self.assertEqual(await again.wait(), {"status": "cancelled"})
        self.assertFalse(restored.recover())

    async def test_a_reopened_open_turn_can_still_be_cancelled_in_order(self):
        """D2-5: a replayed queue has no turn and follows admission order."""
        protocol = GatedProtocol(["hold"])
        session = self._create(protocol)
        await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        await session.submit(request_id="r2", content="question-2")
        await self.server.close()
        self.server = None
        reopened = self._server(FakeProtocol(text="fresh"))
        restored = reopened.create_session(channel="chat",
                                           session_id=session.session_id,
                                           principal=PRINCIPAL)
        self.assertEqual(restored.view()["status"], "running")
        self.assertEqual(restored._journal.records["input:r2"]["status"], "queued")
        self.assertNotIn("turnId", restored._journal.records["input:r2"])
        self.assertEqual(await restored.cancel(), {"status": "cancelled"})
        second = await restored.submit(request_id="r2", content="question-2")
        self.assertEqual(await second.wait(), {"status": "discarded",
                                               "code": "cancelled"})
        third = await restored.submit(request_id="r3", content="question-3")
        self.assertEqual(await third.wait(), {"status": "completed",
                                              "output": "fresh"})

    async def test_messages_pagination_and_physical_identity(self):
        protocol = FakeProtocol(texts=["reply-1", "reply-2"])
        session = self._create(protocol)
        initial_head = session._journal.records["current"]["head"]
        await (await session.submit(request_id="r1", content="question-1")).wait()
        await (await session.submit(request_id="r2", content="question-2")).wait()
        first_page = session.messages(limit=2)
        self.assertEqual([message["index"] for message in first_page["messages"]],
                         [1, 2])
        self.assertIsInstance(first_page["nextCursor"], str)
        self.assertTrue(all(message["role"] in ("user", "assistant")
                            for message in first_page["messages"]))
        second_page = session.messages(cursor=first_page["nextCursor"])
        self.assertEqual([message["index"] for message in second_page["messages"]],
                         [3, 4])
        self.assertIsNone(second_page["nextCursor"])
        first_turn = first_page["messages"][0]["turnId"]
        self.assertEqual([message["turnId"] for message in second_page["messages"]],
                         [second_page["messages"][0]["turnId"],
                          second_page["messages"][0]["turnId"]])
        self.assertNotEqual(second_page["messages"][0]["turnId"], first_turn)
        self.assertEqual(session.messages(head=initial_head), {
            "messages": [], "nextCursor": None,
            "branchId": first_page["branchId"], "head": initial_head,
            "untilCommit": first_page["untilCommit"]})
        with self.assertRaises(ServiceError) as raised:
            session.messages(cursor=-1)
        self.assertEqual(raised.exception.code, "invalid-cursor")

    async def test_cancel_closes_the_turn_and_discards_queued_inputs(self):
        protocol = GatedProtocol(["after-cancel"])
        session = self._create(protocol)
        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        second = await session.submit(request_id="r2", content="question-2")
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await first.wait(), {"status": "cancelled"})
        self.assertEqual(await second.wait(), {"status": "discarded",
                                               "code": "cancelled"})
        self.assertEqual(protocol.calls, 1)
        changes = self._changes(session)
        self.assertEqual([value["status"] for value in self._values(changes, "stop")],
                         ["cancelled"])
        self.assertEqual(self._values(changes, "input:r2")[-1]["status"], "discarded")
        # 未被纳入的排队输入没有 turn,丢弃只写投递态与原因。
        self.assertEqual(self._turns(changes, "r2"), [])
        self.assertEqual([message["role"] for message in
                          session.messages()["messages"]], ["user"])
        self.assertEqual(session.view()["status"], "cancelled")
        protocol.release.set()
        third = await session.submit(request_id="r3", content="question-3")
        self.assertEqual(await third.wait(), {"status": "completed",
                                              "output": "after-cancel"})
        payload = protocol.requests[1]["payload"]["messages"]
        turn_id = session._journal.records["input:r1"]["turnId"]
        self.assertEqual([message["role"] for message in payload],
                         ["system", "user", "system", "user"])
        self.assertEqual([payload[1]["content"], payload[3]["content"]],
                         ["question-1", "question-3"])
        self.assertEqual(payload[2]["content"],
                         f"停止说明 turnId={turn_id} code=cancelled "
                         "stopReceipts=0")
        self.assertNotIn("question-2", json.dumps(payload, ensure_ascii=False))

    async def test_turn_failure_discards_queued_inputs_with_the_same_cause(self):
        protocol = FakeProtocol(error=ModelError("model-auth"))
        session = self._create(protocol)
        first = await session.submit(request_id="r1", content="question-1")
        second = await session.submit(request_id="r2", content="question-2")
        self.assertEqual(await first.wait(), {"status": "failed", "code": "model-auth", "retryable": False})
        self.assertEqual(await second.wait(), {"status": "discarded",
                                               "code": "model-auth"})
        self.assertEqual(protocol.calls, 1)
        attempts = [change for change in self._changes(session)
                    if change["id"].startswith("attempt:")]
        self.assertEqual([change["value"]["status"] for change in attempts],
                         ["pending", "failed"])
        self.assertEqual(attempts[-1]["value"]["error"]["code"], "model-auth")

    async def test_blocked_head_keeps_the_queue_and_cancel_cascades(self):
        protocol = FakeProtocol()

        def authorize(access):
            return True if access["action"] != "execute" else None

        session = self._create(protocol, authorize=authorize)
        first = await session.submit(request_id="r1", content="question-1")
        self.assertEqual(await first.wait(),
                         {"status": "blocked", "code": "authorization-unavailable"})
        second = await session.submit(request_id="r2", content="question-2")
        self.assertEqual(session.view()["status"], "blocked")
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await second.wait(), {"status": "discarded",
                                               "code": "cancelled"})
        self.assertEqual(protocol.calls, 0)

    async def test_queue_capacity_is_bounded_when_declared(self):
        protocol = GatedProtocol(["reply-1"])
        session = self._create(protocol, limits={"maxQueuedInputs": 1})
        await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        await session.submit(request_id="r2", content="question-2")
        with self.assertRaises(ServiceError) as raised:
            await session.submit(request_id="r3", content="question-3")
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("queue-full", 429))

    async def test_restart_discards_the_queue_with_the_interrupted_turn(self):
        protocol = GatedProtocol(["hold"])
        session = self._create(protocol)
        await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        await session.submit(request_id="r2", content="question-2")
        await self.server.close()
        self.server = None
        second_protocol = FakeProtocol(text="fresh")
        reopened = self._server(second_protocol)
        restored = reopened.create_session(channel="chat",
                                           session_id=session.session_id,
                                           principal=PRINCIPAL)
        # 重开后未收尾 turn 仍以 running 报告,终态由 turn 持有。
        self.assertEqual(restored.view()["status"], "running")
        self.assertEqual(restored.recover(), True)
        second = await restored.submit(request_id="r2", content="question-2")
        self.assertEqual(await second.wait(), {"status": "discarded",
                                               "code": "result-unknown"})
        changes = self._changes(restored)
        turn_id = restored._journal.records["input:r1"]["turnId"]
        terminal = self._values(changes, "turn:" + turn_id)[-1]
        self.assertEqual((terminal["status"], terminal["code"]),
                         ("failed", "result-unknown"))
        self.assertEqual([message["role"] for message in
                          restored.messages()["messages"]], ["user"])
        third = await restored.submit(request_id="r3", content="question-3")
        self.assertEqual(await third.wait(), {"status": "completed", "output": "fresh"})
        payload = second_protocol.requests[0]["payload"]["messages"]
        self.assertEqual([message["content"] for message in payload[1:]],
                         ["question-1", "question-3"])

    async def test_generation_sessions_reject_message_reads(self):
        self.server = make_server(self.data_dir, FakeProtocol())
        session = self.server.create_session(channel="gen", session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        with self.assertRaises(ServiceError) as raised:
            session.messages()
        self.assertEqual(raised.exception.code, "unsupported-capability")

    def test_interactive_channel_declaration_validation(self):
        with self.assertRaises(ServiceError) as raised:
            define_interactive_channel(name="bad name", version="1",
                                       model="prov/text", instructions="x")
        self.assertEqual(raised.exception.code, "invalid-channel-id")
        with self.assertRaises(ServiceError) as raised:
            define_interactive_channel(name="chat", version="1", model="prov/text",
                                       instructions="x", limits={"maxQueuedInputs": 0})
        self.assertEqual(raised.exception.code, "invalid-limits")
        channel = define_interactive_channel(name="chat", version="1",
                                             model="prov/text", instructions="x",
                                             limits={"timeoutMs": 5, "maxQueuedInputs": 2})
        self.assertEqual((channel.kind, channel.limits),
                         ("interactive", {"timeoutMs": 5, "maxQueuedInputs": 2}))


if __name__ == "__main__":
    unittest.main()
