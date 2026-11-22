"""Real preview: delta observation, partials, retention windows, authorization."""

import asyncio
import json
import unittest

from solaris_agent import ModelError, ServiceError
from solaris_agent.core.model import AttemptObservation

from . import test_session_activity as activity_helpers
from . import test_session_usage as helpers
from .test_compaction_trigger import PROVIDER as COMPACT_PROVIDER
from .test_compaction_trigger import QUESTION, REPLY, SUMMARY
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER,
                              RouterProtocol, create_call, message_call,
                              observe_child, tool_result)


class StreamProtocol:
    """Protocol double playing one (chunks, outcome, gate) script per dispatch.

    Every chunk yields after an event-loop turn, so parallel consumers
    interleave; `gate` holds the stream before its outcome. The outcome is a
    result text, a result event dict (or one built per request), or an
    exception.
    """

    def __init__(self, scripts, default=None):
        self.calls = 0
        self.requests = []
        self.scripts = list(scripts)
        self.default = default

    def stream(self, request):
        self.calls += 1
        self.requests.append(request)
        play = self.scripts.pop(0) if self.scripts else self.default
        return self._stream(play, request)

    async def _stream(self, play, request):
        if isinstance(play, Exception):
            raise play
        chunks, outcome, gate = play
        for chunk in chunks:
            await asyncio.sleep(0)
            yield dict(chunk)
        if gate is not None:
            await gate.wait()
        if callable(outcome):
            outcome = outcome(request)
        if isinstance(outcome, Exception):
            raise outcome
        if isinstance(outcome, dict):
            yield dict(outcome)
        else:
            yield {"type": "result", "text": outcome, "stop": "stop"}


def delta(kind, text, index=None):
    """One protocol chunk event; blockIndex stays missing when not given."""
    event = {"type": "delta", "kind": kind, "text": text}
    if index is not None:
        event["blockIndex"] = index
    return event


def script(chunks, outcome="done", gate=None):
    return (list(chunks), outcome, gate)


class WatchPreviewTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = helpers.SessionUsageTests.asyncSetUp
    asyncTearDown = helpers.SessionUsageTests.asyncTearDown
    create = helpers.SessionUsageTests.create
    generation = helpers.SessionUsageTests.generation
    interactive = helpers.SessionUsageTests.interactive
    program = helpers.SessionUsageTests.program
    until = activity_helpers.SessionActivityTests.until

    async def error(self, code, status, operation):
        with self.assertRaises(ServiceError) as caught:
            await operation
        self.assertEqual((caught.exception.code, caught.exception.status),
                         (code, status))

    async def exhausted(self, observer):
        with self.assertRaises(StopAsyncIteration):
            await anext(observer)

    async def collect(self, observer, predicate, limit=300):
        items = []
        while len(items) < limit:
            item = await asyncio.wait_for(anext(observer), 2)
            items.append(item)
            if predicate(item):
                return items
        raise AssertionError("collection predicate never matched")

    async def test_generation_delta_identity_reasoning_order_and_clearing(self):
        chunks = [delta("reasoning", "plan ", 0), delta("reasoning", "hard", 0),
                  delta("text", "Hel", 1), delta("text", "lo", 1)]
        protocol = StreamProtocol([script(chunks, "Hello")])
        session = self.create(self.generation(), protocol)
        observer = session.watch()
        initial = await anext(observer)
        self.assertEqual((initial["type"], initial["partials"]), ("snapshot", []))
        submission = await session.submit(request_id="r1", content="go")

        def done(item):
            return (item["type"] == "activity" and item["requests"]
                    and item["requests"][0]["status"] == "completed")

        events = await self.collect(observer, done)
        self.assertEqual((await submission.wait())["status"], "completed")
        ref = next(key[len("request:"):] for key in session._journal.records
                   if key.startswith("request:"))
        deltas = [item for item in events if item["type"] == "delta"]
        self.assertEqual([item["delta"]["sequence"] for item in deltas],
                         [1, 2, 3, 4])
        self.assertEqual([(item["delta"]["kind"], item["delta"]["blockIndex"])
                          for item in deltas],
                         [("reasoning", 0), ("reasoning", 0),
                          ("text", 1), ("text", 1)])
        self.assertEqual([item["delta"]["text"] for item in deltas],
                         ["plan ", "hard", "Hel", "lo"])
        for item in deltas:
            self.assertEqual(set(item), {"type", "sessionId", "commitSeq",
                                         "conversationId", "turnId", "delta"})
            self.assertEqual(set(item["delta"]),
                             {"requestRef", "attempt", "kind", "blockIndex",
                              "text", "sequence"})
            # 无 conversation 的直接请求显式 null,不创建占位会话。
            self.assertIsNone(item["conversationId"])
            self.assertIsNone(item["turnId"])
            self.assertEqual(item["sessionId"], session.session_id)
            self.assertEqual((item["delta"]["requestRef"],
                              item["delta"]["attempt"]), (ref, 1))
            self.assertGreater(item["commitSeq"], 0)
        # 每个成功批显式携 partials;终态批的草稿已在通知前丢弃。
        activities = [item for item in events if item["type"] == "activity"]
        self.assertTrue(all("partials" in item for item in activities))
        self.assertEqual(activities[-1]["partials"], [])
        # 完成后读取与冷开 partials 为空。
        self.assertNotIn("partials", session.activity())
        cold = session.watch()
        self.assertEqual((await anext(cold))["partials"], [])
        await cold.aclose()
        await observer.aclose()

    async def test_input_delta_partial_clears_after_its_message(self):
        protocol = StreamProtocol([script([delta("text", "do"),
                                           delta("text", "ne")], "done")])
        session = self.create(self.interactive(), protocol)
        watched = session.watch()
        await anext(watched)
        submission = await session.submit(request_id="r1", content="go")
        inputs = session.watch(request_id="r1")
        # 同步接纳批先于注册提交:首个事件是注册边界的 snapshot,不补发历史。
        initial = await asyncio.wait_for(anext(inputs), 2)
        self.assertEqual(initial["type"], "snapshot")
        self.assertIsNone(initial["partial"])
        turn_id = initial["input"]["turnId"]
        input_items = await self.collect(inputs,
                                         lambda item: item["type"] == "result")

        def turn_done(item):
            return (item["type"] == "activity"
                    and item["conversations"][0]["status"] == "completed")

        session_items = await self.collect(watched, turn_done)
        await submission.wait()
        deltas = [item for item in input_items if item["type"] == "delta"]
        self.assertEqual(len(deltas), 2)
        ref = deltas[0]["delta"]["requestRef"]
        for index, item in enumerate(deltas):
            self.assertEqual(set(item), {"type", "input", "delta"})
            self.assertEqual(item["input"]["requestId"], "r1")
            self.assertEqual(item["input"]["turnId"], turn_id)
            self.assertEqual(item["delta"],
                             {"requestRef": ref, "attempt": 1, "kind": "text",
                              "blockIndex": 0,
                              "text": "done"[index * 2:index * 2 + 2],
                              "sequence": index + 1})
        # 采纳已写但消息未提交的保留窗口对重连的 input watch 可见
        # (由保留窗口测试确定性覆盖;已连接观察者的交付时序不在此断言)。
        message = [item for item in input_items if item["type"] == "message"][-1]
        self.assertEqual(message["message"]["role"], "assistant")
        self.assertEqual(message["message"]["blocks"],
                         [{"type": "text", "text": "done"}])
        self.assertEqual(message["message"]["responseRef"], ref)
        # 消息批先交原 message,再交清除草稿的 snapshot,最后才是 result。
        cleared = [item for item in input_items
                   if item["type"] == "snapshot"][-1]
        self.assertIsNone(cleared["partial"])
        self.assertLess(input_items.index(message), input_items.index(cleared))
        session_deltas = [item for item in session_items
                          if item["type"] == "delta"]
        self.assertEqual([item["delta"]["sequence"] for item in session_deltas],
                         [1, 2])
        cid = session_items[-1]["conversations"][0]["conversationId"]
        for item in session_deltas:
            self.assertEqual(item["conversationId"], cid)
            self.assertEqual(item["turnId"], turn_id)
        final = [item for item in session_items if item["type"] == "activity"][-1]
        self.assertEqual(final["partials"], [])
        await watched.aclose()

    async def test_merge_rules_invalid_fields_and_late_stream(self):
        handle = AttemptObservation()
        wakeups = []
        handle.bind_preview("req", 1, lambda: wakeups.append(1))
        # 缺 blockIndex:只合并连续同 kind 块,切换 kind 开新块。
        handle.observe_delta(delta("text", "a"))
        handle.observe_delta(delta("text", "b"))
        handle.observe_delta(delta("reasoning", "r"))
        handle.observe_delta(delta("text", "c"))
        self.assertEqual(handle.preview, [{"type": "text", "text": "ab"},
                                          {"type": "reasoning", "text": "r"},
                                          {"type": "text", "text": "c"}])
        self.assertEqual(wakeups, [1, 1, 1, 1])
        self.assertEqual(handle.last_delta,
                         {"requestRef": "req", "attempt": 1, "kind": "text",
                          "blockIndex": 2, "text": "c", "sequence": 4})
        # 显式 blockIndex:续写最后一块;更早块、kind 不符与空洞均失败。
        handle.observe_delta({"type": "delta", "kind": "text",
                              "blockIndex": 2, "text": "d"})
        self.assertEqual(handle.preview[2]["text"], "cd")
        for bad in ({"type": "delta", "kind": "text", "blockIndex": 0,
                     "text": "x"},
                    {"type": "delta", "kind": "reasoning", "blockIndex": 2,
                     "text": "x"},
                    {"type": "delta", "kind": "text", "blockIndex": 9,
                     "text": "x"},
                    {"type": "delta", "kind": "side", "text": "x"},
                    {"type": "delta", "kind": "text", "text": ""},
                    {"type": "delta", "kind": "text", "text": 3},
                    {"type": "delta", "kind": "text", "blockIndex": True,
                     "text": "x"}):
            with self.assertRaises(ModelError):
                handle.observe_delta(bad)
        self.assertEqual(handle.last_delta["sequence"], 5)
        # opaque 字段不展示。
        handle.observe_delta({"type": "delta", "kind": "text", "blockIndex": 2,
                              "text": "e", "opaque": {"x": 1}})
        self.assertEqual(set(handle.last_delta),
                         {"requestRef", "attempt", "kind", "blockIndex",
                          "text", "sequence"})
        # 迟到流不能复活已冻结或已丢弃的 handle。
        frozen = handle.preview
        handle.seal()
        handle.observe_delta(delta("text", "late"))
        self.assertEqual(handle.preview, frozen)
        handle.observe_delta({"type": "delta", "kind": "bogus", "text": "late"})
        discarded = AttemptObservation()
        discarded.bind_preview("req", 2, lambda: None)
        discarded.observe_delta(delta("text", "x"))
        discarded.discard()
        self.assertIsNone(discarded.preview)
        discarded.observe_delta(delta("text", "y"))
        self.assertIsNone(discarded.preview)

        # 非法已知字段沿原 invalid-stream 失败语义结束 attempt。
        protocol = StreamProtocol([script([delta("text", "a"),
                                           delta("bogus", "x")], "never")])
        session = self.create(self.generation(), protocol)
        observer = session.watch()
        await anext(observer)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual((await submission.wait()),
                         {"status": "failed", "code": "invalid-stream", "retryable": False})

        def failed(item):
            return (item["type"] == "activity" and item["requests"]
                    and item["requests"][0]["status"] == "failed")

        events = await self.collect(observer, failed)
        self.assertEqual([item for item in events
                          if item["type"] == "delta"][0]["delta"]["text"], "a")
        self.assertEqual(events[-1]["partials"], [])
        self.assertNotIn("partials", session.activity())
        await observer.aclose()

    async def test_partials_flow_through_activity_and_steer_invalidation(self):
        gate = asyncio.Event()
        protocol = StreamProtocol([
            script([delta("text", "first")], "first", gate),
            script([delta("text", "second")], "second")])
        session = self.create(self.interactive(), protocol)
        watched = session.watch()
        await anext(watched)
        submission = await session.submit(request_id="r1", content="go")
        turn_id = session._inputs["r1"]["turnId"]
        watched_items = await self.collect(
            watched, lambda item: item["type"] == "delta")
        self.assertEqual(watched_items[-1]["delta"]["text"], "first")
        # 提交一个无关批:活动事件携带当前进程真实持有的草稿。
        session._append([{"id": "watch-marker", "value": 1}])
        items = await self.collect(
            watched, lambda item: item["type"] == "activity")
        partial = items[-1]["partials"][0]
        self.assertEqual(partial["blocks"], [{"type": "text", "text": "first"}])
        self.assertEqual((partial["attempt"], partial["turnId"]), (1, turn_id))
        # 有效 steer 使原完成候选失效:claim 同批丢弃其草稿,第二轮新块新序号。
        await session.submit(request_id="s1", content="new", mode="steer")
        queued = session.watch(request_id="s1")
        queued_initial = await asyncio.wait_for(anext(queued), 2)
        self.assertEqual(queued_initial["input"]["progress"]["phase"], "queued")
        self.assertIsNone(queued_initial["partial"])
        gate.set()
        queued_items = await self.collect(queued,
                                          lambda item: item["type"] == "result")
        # 排队未纳入的输入不获运行中主 turn 预览;claim 后才纳入并收到 delta。
        included = [item for item in queued_items if item["type"] == "delta"]
        self.assertEqual([(item["delta"]["sequence"],
                           item["delta"]["text"]) for item in included],
                         [(1, "second")])
        self.assertNotEqual(included[0]["delta"]["requestRef"],
                            watched_items[-1]["delta"]["requestRef"])
        claim = next(item for item in queued_items
                     if item["type"] == "snapshot"
                     and item["input"]["progress"]["phase"] == "conversation")
        self.assertIsNone(claim["partial"])
        # claim 批的活动事件 partials 为空(候选已失效);新轮请求的尝试从 1 重新计序。
        second = await self.collect(
            watched, lambda item: item["type"] == "delta"
            and item["delta"]["text"] == "second")
        self.assertEqual(second[-1]["delta"]["sequence"], 1)
        final = await self.collect(
            watched, lambda item: item["type"] == "activity"
            and item["conversations"][0]["status"] == "completed")
        self.assertEqual(final[-1]["partials"], [])
        self.assertEqual(session._attempt_observations, {})
        await submission.wait()
        await queued.aclose()
        await watched.aclose()

    async def test_parallel_child_interleaving_keeps_block_identity(self):
        one = [delta("reasoning", "r1", 0), delta("text", "a1", 1),
               delta("text", "a2", 1)]
        two = [delta("reasoning", "r2", 0), delta("text", "b1", 1),
               delta("text", "b2", 1)]

        async def parallel(_state, ctx):
            ctx.finish(await asyncio.gather(
                ctx.investigate("one", "probe", "one"),
                ctx.investigate("two", "probe", "two")))

        protocol = StreamProtocol([
            script(one, tool_result(("end", '{"answer":"one"}'))),
            script(two, tool_result(("end", '{"answer":"two"}')))])
        session = self.create(self.program(parallel), protocol)
        watched = session.watch()
        await anext(watched)
        submission = await session.submit(request_id="roots", content="go")
        inputs = session.watch(request_id="roots")
        input_items = await self.collect(inputs,
                                         lambda item: item["type"] == "result")

        def done(item):
            return (item["type"] == "activity" and item["requests"]
                    and all(row["status"] == "completed"
                            for row in item["requests"]))

        events = await self.collect(watched, done)
        self.assertEqual((await submission.wait())["status"], "completed")
        deltas = [item for item in events if item["type"] == "delta"]
        self.assertEqual(len(deltas), 6)
        refs = [item["delta"]["requestRef"] for item in deltas]
        self.assertEqual(len(set(refs)), 2)
        self.assertEqual([item["delta"]["sequence"] for item in deltas
                          if item["delta"]["requestRef"] == refs[0]], [1, 2, 3])
        self.assertEqual([item["delta"]["sequence"] for item in deltas
                          if item["delta"]["requestRef"] == refs[1]], [1, 2, 3])
        self.assertEqual(
            [(item["delta"]["kind"], item["delta"]["text"]) for item in deltas
             if item["delta"]["requestRef"] == refs[0]],
            [("reasoning", "r1"), ("text", "a1"), ("text", "a2")])
        self.assertEqual(
            [(item["delta"]["kind"], item["delta"]["text"]) for item in deltas
             if item["delta"]["requestRef"] == refs[1]],
            [("reasoning", "r2"), ("text", "b1"), ("text", "b2")])
        # 交错到达:两个请求的内容不拼接成一条流。
        switches = sum(1 for index in range(1, len(refs))
                       if refs[index] != refs[index - 1])
        self.assertGreaterEqual(switches, 2)
        # 每个 child delta 携自己的真实 conversationId/turnId。
        rows = {row["conversationId"]: row["turnId"]
                for row in events[-1]["conversations"]}
        identities = {item["delta"]["requestRef"]: (item["conversationId"],
                                                    item["turnId"])
                      for item in deltas}
        self.assertEqual(len(identities), 2)
        for cid, turn in identities.values():
            self.assertIn(cid, rows)
            self.assertEqual(turn, rows[cid])
        # child 正文不进入 input watch。
        self.assertEqual([item["type"] for item in input_items].count("delta"), 0)
        self.assertEqual(session._attempt_observations, {})
        await inputs.aclose()
        await watched.aclose()

    async def test_summary_retry_clears_failed_attempt_and_restarts_sequence(self):
        protocol = StreamProtocol([
            script([], REPLY),
            script([delta("text", "draft")], ModelError("transport")),
            script([delta("text", "fine ")], SUMMARY),
            script([], "done")])
        session = self.create(self.interactive(), protocol,
                              providers=[COMPACT_PROVIDER])
        watched = session.watch()
        await anext(watched)
        # 首轮短输入使摘要范围只携带 REPLY;QUESTION 留作保留尾部并触发预算。
        await (await session.submit(request_id="r1", content="q1")).wait()
        await session.when_idle()
        submission = await session.submit(request_id="r2", content=QUESTION)
        inputs = session.watch(request_id="r2")
        input_items = await self.collect(inputs,
                                         lambda item: item["type"] == "result")
        self.assertEqual((await submission.wait())["status"], "completed")

        def completed_requests(item):
            return (item["type"] == "activity"
                    and any(row["status"] == "completed"
                            for row in item["requests"]))

        deltas = []
        item = None
        # 先收齐 summary 的两个 chunk,再排干到 r2 完成(首轮完成不算)。
        while len(deltas) < 2:
            item = await asyncio.wait_for(anext(watched), 2)
            if item["type"] == "delta":
                deltas.append(item["delta"])
        while not completed_requests(item):
            item = await asyncio.wait_for(anext(watched), 2)
        # summary 尝试失败即丢草稿;重试的第二次尝试从 1 重新计序。
        self.assertEqual([(delta_["attempt"], delta_["sequence"])
                          for delta_ in deltas], [(1, 1), (2, 1)])
        self.assertEqual([delta_["text"] for delta_ in deltas],
                         ["draft", "fine "])
        # summary 无对应 assistant 消息:采用后即清除,input watch 无 delta。
        self.assertEqual([item["type"] for item in input_items].count("delta"), 0)
        self.assertNotIn("partials", session.activity())
        self.assertEqual(session._attempt_observations, {})
        await inputs.aclose()
        await watched.aclose()

    async def test_cancel_clears_draft_and_retained_window_before_settlement(self):
        gate = asyncio.Event()
        protocol = StreamProtocol([script([delta("text", "kept")],
                                          "late", gate)])
        session = self.create(self.interactive(), protocol)
        watched = session.watch()
        await anext(watched)
        submission = await session.submit(request_id="r1", content="go")
        inputs = session.watch(request_id="r1")
        claim = await asyncio.wait_for(anext(inputs), 2)
        kept = await self.collect(inputs, lambda item: item["type"] == "delta")
        self.assertEqual(kept[-1]["delta"]["text"], "kept")
        stopping = asyncio.create_task(session.cancel())
        turn_id = session._inputs["r1"]["turnId"]
        await self.until(lambda: session._turns[turn_id]["status"] == "cancelled")
        gate.set()
        # 消费退出但尚未结算:重连仍读到合法草稿(保留窗口一)。
        await self.until(lambda: submission._task.done())
        reconnect = session.watch()
        snapshot = await anext(reconnect)
        self.assertEqual(len(snapshot["partials"]), 1)
        self.assertEqual(snapshot["partials"][0]["blocks"],
                         [{"type": "text", "text": "kept"}])
        await stopping
        # 停止结算 pending attempt 后草稿移除;迟到流不能复活已失效 handle。
        await self.collect(reconnect, lambda item: item["partials"] == [])
        self.assertEqual(session._attempt_observations, {})
        input_items = await self.collect(inputs,
                                         lambda item: item["type"] == "result")
        self.assertEqual((await submission.wait())["status"], "cancelled")
        cleared_input = [item for item in input_items
                         if item["type"] == "snapshot"][-1]
        self.assertIsNone(cleared_input["partial"])
        await inputs.aclose()
        await reconnect.aclose()
        await watched.aclose()

    async def test_retained_window_reconnect_before_message_commit(self):
        child_gate, parent_gate = asyncio.Event(), asyncio.Event()
        parent = StreamProtocol([
            script([], create_call("a")),
            script([delta("text", "done-draft")], "done", parent_gate)])
        child = StreamProtocol([
            script([delta("text", "child-draft")],
                   tool_result(("end", '{"answer":"found"}')), child_gate)])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self.create(self.interactive(delegation=DELEGATION), protocol)
        watched = session.watch()
        await anext(watched)
        submission = await session.submit(request_id="r1", content="go")
        parent_ref = None
        while parent_ref is None:
            item = await asyncio.wait_for(anext(watched), 2)
            if item["type"] == "delta" and item["delta"]["text"] == "done-draft":
                parent_ref = item["delta"]["requestRef"]
        # 两个会话的草稿都由本进程实际持有(child 的 chunk 可能稍后一拍折入)。
        await self.until(lambda: len(session.activity()["partials"]) == 2)
        # 释放 parent:plain 回答已采用但 child 未收束,消息未写(保留窗口二)。
        parent_gate.set()
        await self.until(lambda: any(observed.retained for observed
                                     in session._attempt_observations.values()))
        retained_handle = next(observed for observed
                               in session._attempt_observations.values()
                               if observed.retained)
        self.assertEqual(retained_handle.preview,
                         [{"type": "text", "text": "done-draft"}])
        reconnected = session.watch()
        snapshot = await anext(reconnected)
        retained = [item for item in snapshot["partials"]
                    if item["requestRef"] == parent_ref]
        self.assertEqual(len(retained), 1)
        self.assertEqual(retained[0]["blocks"],
                         [{"type": "text", "text": "done-draft"}])
        inputs = session.watch(request_id="r1")
        input_snapshot = await anext(inputs)
        # 主 conversation 正文不混入 child 草稿。
        self.assertEqual(input_snapshot["partial"],
                         [{"type": "text", "text": "done-draft"}])
        # child 收束后消息提交:先 message,再清除 partial 的 snapshot,后 result。
        child_gate.set()
        input_items = await self.collect(inputs,
                                         lambda item: item["type"] == "result")
        cleared = [item for item in input_items
                   if item["type"] == "snapshot"][-1]
        self.assertIsNone(cleared["partial"])
        message = next(item for item in input_items if item["type"] == "message")
        self.assertEqual(message["message"]["responseRef"], parent_ref)
        self.assertLess(input_items.index(message), input_items.index(cleared))
        self.assertEqual((await submission.wait())["status"], "completed")
        self.assertEqual(session._attempt_observations, {})
        self.assertNotIn("partials", session.activity())
        await inputs.aclose()
        await reconnected.aclose()
        await watched.aclose()

    async def test_pending_ask_authorizes_its_original_material(self):
        accesses = []

        def record(access):
            if access.get("action") == "read":
                accesses.append({key: access[key]
                                 for key in ("model", "tool", "sources")
                                 if key in access})
            return True

        child = StreamProtocol([
            script([], tool_result(("end", '{"answer":"found"}'))),
            script([delta("text", "ask-draft")], "from evidence")])
        parent = StreamProtocol([
            script([], create_call("a")),
            script([], observe_child(wait=True)),
            script([], message_call("ask", "what?")),
            script([], "done")])
        session = self.create(self.interactive(delegation=DELEGATION),
                              RouterProtocol({PARENT_MARKER: parent,
                                              CHILD_MARKER: child}))
        session.authorize = record
        watched = session.watch()
        await anext(watched)
        submission = await session.submit(request_id="r1", content="go")
        ask_ref = None
        while ask_ref is None:
            item = await asyncio.wait_for(anext(watched), 2)
            if item["type"] == "delta" and item["delta"]["text"] == "ask-draft":
                ask_ref = item["delta"]["requestRef"]
        # pending ask 的草稿按其原模型与原材料闭包授权,不等未来回执。
        self.assertTrue(any("model" in access for access in accesses))
        self.assertTrue(any("tool" in access for access in accesses))
        inputs = session.watch(request_id="r1")
        input_items = await self.collect(inputs,
                                         lambda item: item["type"] == "result")
        self.assertEqual((await submission.wait())["status"], "completed")
        # ask 无对应 assistant 消息:采用后清除,input watch 不获 ask 预览。
        self.assertEqual([item["type"] for item in input_items].count("delta"), 0)
        self.assertNotIn("partials", session.activity())
        self.assertEqual(session._attempt_observations, {})
        await inputs.aclose()
        await watched.aclose()

        # 业务完成后撤销 end 调用的材料读取权:排队中的 ask 预览在交付时按
        # 原 producer 闭包拒绝,已提交业务不变。
        child = StreamProtocol([
            script([], tool_result(("end", '{"answer":"found"}'))),
            script([delta("text", "ask-draft")], "from evidence")])
        parent = StreamProtocol([
            script([], create_call("a")),
            script([], observe_child(wait=True)),
            script([], message_call("ask", "what?")),
            script([], "done")])

        def deny_end_reads(access):
            if (access.get("action") == "read"
                    and isinstance(access.get("tool"), dict)
                    and access["tool"].get("name") == "end"):
                return False
            return True

        session = self.create(self.interactive(delegation=DELEGATION),
                              RouterProtocol({PARENT_MARKER: parent,
                                              CHILD_MARKER: child}))
        watched = session.watch()
        await anext(watched)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual((await submission.wait())["status"], "completed")
        session.authorize = deny_end_reads
        while True:
            try:
                item = await asyncio.wait_for(anext(watched), 2)
            except ServiceError as caught:
                self.assertEqual((caught.code, caught.status),
                                 ("forbidden", 403))
                break
            self.assertFalse(item["type"] == "delta")
        await self.exhausted(watched)

    async def test_delta_delivery_revocation_unknown_and_principal_change(self):
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            with self.subTest(decision=decision):
                gate = asyncio.Event()
                protocol = StreamProtocol([script([delta("text", "secret")],
                                                  "done", gate)])
                session = self.create(self.generation(), protocol)
                observer = session.watch()
                await anext(observer)
                submission = await session.submit(request_id="r1", content="go")
                session.authorize = lambda access: (
                    decision if (access.get("action") == "read"
                                 and ("model" in access or access.get("sources")))
                    else True)
                while True:
                    try:
                        item = await asyncio.wait_for(anext(observer), 2)
                    except ServiceError as caught:
                        self.assertEqual((caught.code, caught.status),
                                         (code, status))
                        break
                    self.assertFalse(item["type"] == "delta")
                gate.set()
                self.assertEqual((await submission.wait())["status"], "completed")
                await self.exhausted(observer)
                self.assertFalse(session._watchers)
        gate = asyncio.Event()
        protocol = StreamProtocol([script([delta("text", "secret")], "done", gate)])
        session = self.create(self.generation(), protocol)
        observer = session.watch()
        await anext(observer)
        submission = await session.submit(request_id="r1", content="go")
        session.principal["id"] = "different"
        await self.error("forbidden", 403, anext(observer))
        gate.set()
        self.assertEqual((await submission.wait())["status"], "completed")
        self.assertFalse(session._watchers)

    async def test_thirty_two_notice_budget_counts_deltas_without_blocking(self):
        chunks = [delta("text", f"c{index:02d}") for index in range(40)]
        protocol = StreamProtocol([script(chunks, "done")])
        session = self.create(self.generation(), protocol)
        observer = session.watch()
        await anext(observer)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual((await submission.wait())["status"], "completed")
        await self.error("slow-observer", 503, anext(observer))
        await self.exhausted(observer)
        self.assertFalse(session._watchers)
        # 正文预算同样一次结束:1MiB 草稿后再来一小块即溢出,业务不阻塞。
        protocol = StreamProtocol([script([delta("text", "x" * (1024 * 1024)),
                                           delta("text", "y")],
                                          ModelError("transport"))])
        session = self.create(self.generation(), protocol)
        observer = session.watch()
        await anext(observer)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual((await submission.wait())["status"], "failed")
        await self.error("slow-observer", 503, anext(observer))
        await self.exhausted(observer)
        self.assertFalse(session._watchers)
