"""Implementation fingerprint and explicit rebind (session-service C item).

Everything drives the real public entries: `create_session` records the
creation-time binding in the initial batch; `view()` projects
`implementation:{boundHash, availableHash, compatible}` for every bound
session; the hash covers only the channel's own declared execution surface,
so an unrelated channel's change never breaks another session. Recovery
refuses to resume work recorded under a drifted binding (settlement first,
queries and generic cancel untouched), and `AgentServer.rebind_session` is
the explicit acceptance entry: configure permission, `{expectedHead,
implementationHash}` confirmations answered with 409 on mismatch, the same
quiescence criterion delete reads, interactive-only, append-only binding
records that leave every input, message, frozen request and branch head
untouched while later inputs run under the new binding.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel, define_interactive_channel,
                           define_loop_channel, define_workflow_channel)

from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER

OUTDATED = "0" * 64


def gen_channel(name="gen", instructions="Answer."):
    return define_generation_channel(
        name=name, version="1", model="prov/text", instructions=instructions,
        read_output=lambda text, _content: {"text": text.upper()})


def chat_channel(instructions="Chat briefly."):
    return define_interactive_channel(
        name="chat", version="1", model="prov/text", instructions=instructions)


class SessionRebindTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-session-rebind-")
        self.data_dir = Path(self.temp.name)
        self.server = None
        self.actions = []
        self.decisions = {}

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await asyncio.wait_for(self.server.close(), 5)
        finally:
            self.temp.cleanup()

    def authorize(self, access):
        self.actions.append(access["action"])
        return self.decisions.get(access["action"], True)

    def make_server(self, protocol=None, channels=None):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=channels or [chat_channel()],
            providers=[PROVIDER],
            protocol=protocol if protocol is not None else FakeProtocol(text="reply"),
            authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server

    async def close_server(self):
        await asyncio.wait_for(self.server.close(), 5)
        self.server = None

    def path(self, session_id, channel="chat"):
        return self.data_dir / channel / (session_id + ".jsonl")

    def _line(self, record) -> bytes:
        return (json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8")

    def _write_drifted_interrupted(self, session_id, channel="gen",
                                   deadline=None) -> None:
        """Hand-write one crash-left generation input bound to an outdated hash."""
        path = self.path(session_id, channel)
        path.parent.mkdir(parents=True, exist_ok=True)
        session_value = {"sessionId": session_id, "channel": channel,
                         "kind": "generation", "owner": PRINCIPAL,
                         "createdAt": "2026-01-01T00:00:00Z"}
        input_value = {"requestId": "r1", "content": "hello",
                       "status": "accepted", "acceptedAt": "2026-01-01T00:00:01Z"}
        if deadline is not None:
            input_value["deadlineAt"] = deadline
        path.write_bytes(
            self._line({"version": 1, "seq": 1, "changes": [
                {"id": "session", "value": session_value}]})
            + self._line({"version": 1, "seq": 2, "changes": [
                {"id": "binding",
                 "value": {"boundHash": OUTDATED, "availableHash": OUTDATED,
                           "boundAt": "2026-01-01T00:00:00Z"}}]})
            + self._line({"version": 1, "seq": 3, "changes": [
                {"id": "input:r1", "value": input_value}]}))

    def _binding_versions(self, session) -> list:
        return [value for _seq, value in session.journal.versions("binding")]

    async def test_view_triple_and_hash_restart_stability(self):
        server = self.make_server()
        sid = str(uuid4())
        session = server.create_session(channel="chat", session_id=sid,
                                        principal=PRINCIPAL)
        implementation = session.view()["implementation"]
        # 创建时的绑定:bound 即当时部署,视图三元组恒在且兼容。
        self.assertEqual(implementation["boundHash"],
                         implementation["availableHash"])
        self.assertTrue(implementation["compatible"])
        available = implementation["availableHash"]
        # 初始批原子首存:binding 记录与 session 身份同一批提交。
        batch = json.loads(self.path(sid).read_text(encoding="utf-8").splitlines()[0])
        saved = next(change["value"] for change in batch["changes"]
                     if change["id"] == "binding")
        self.assertEqual(saved, {"boundHash": available,
                                 "availableHash": available,
                                 "boundAt": saved["boundAt"]})
        # 同 channel 的两个 session 共享同一部署标识。
        other = server.create_session(channel="chat", session_id=str(uuid4()),
                                      principal=PRINCIPAL)
        self.assertEqual(other.view()["implementation"]["availableHash"], available)
        # 同声明重启:哈希逐字节稳定,冷开仍兼容。
        await self.close_server()
        server = self.make_server()
        reopened = server.open_session(channel="chat", session_id=sid,
                                       principal=PRINCIPAL)
        implementation = reopened.view()["implementation"]
        self.assertEqual(implementation["availableHash"], available)
        self.assertEqual(implementation["boundHash"], available)
        self.assertTrue(implementation["compatible"])
        # 哈希输入随声明变化:改 instructions 即得不同 availableHash。
        await self.close_server()
        server = self.make_server(channels=[chat_channel("Chat v2.")])
        reopened = server.open_session(channel="chat", session_id=sid,
                                       principal=PRINCIPAL)
        implementation = reopened.view()["implementation"]
        self.assertNotEqual(implementation["availableHash"], available)
        self.assertEqual(implementation["boundHash"], available)
        self.assertFalse(implementation["compatible"])

    async def test_unrelated_channel_change_does_not_break_compatibility(self):
        server = self.make_server(channels=[gen_channel(), gen_channel("gen-b")])
        kept = server.create_session(channel="gen", session_id=str(uuid4()),
                                     principal=PRINCIPAL)
        drifted = server.create_session(channel="gen-b", session_id=str(uuid4()),
                                        principal=PRINCIPAL)
        kept_hash = kept.view()["implementation"]["availableHash"]
        drifted_old = drifted.view()["implementation"]["availableHash"]
        await self.close_server()
        # 只有 gen-b 的声明变化;gen-a 与装配其余保持原样。
        server = self.make_server(channels=[gen_channel(),
                                            gen_channel("gen-b", "Answer v2.")])
        kept = server.open_session(channel="gen", session_id=kept.session_id,
                                   principal=PRINCIPAL)
        drifted = server.open_session(channel="gen-b",
                                      session_id=drifted.session_id,
                                      principal=PRINCIPAL)
        implementation = kept.view()["implementation"]
        # 无关 channel 变化不触发:gen-a 的标识与兼容性不变,恢复照常。
        self.assertEqual(implementation["availableHash"], kept_hash)
        self.assertTrue(implementation["compatible"])
        self.assertFalse(kept.recover())
        implementation = drifted.view()["implementation"]
        # 依赖实现变化:仅该 channel 自己的 session 判不兼容。
        self.assertNotEqual(implementation["availableHash"], drifted_old)
        self.assertEqual(implementation["boundHash"], drifted_old)
        self.assertFalse(implementation["compatible"])
        with self.assertRaises(ServiceError) as raised:
            drifted.recover()
        self.assertEqual(raised.exception.code, "implementation-incompatible")

    async def test_recovery_refuses_under_drift_query_cancel_work(self):
        protocol = FakeProtocol(text="must-not-run")
        server = self.make_server(protocol=protocol,
                                  channels=[gen_channel(), chat_channel()])
        probe = server.create_session(channel="gen", session_id=str(uuid4()),
                                      principal=PRINCIPAL)
        available = probe.view()["implementation"]["availableHash"]
        self._write_drifted_interrupted(sid := str(uuid4()))
        session = server.open_session(channel="gen", session_id=sid,
                                      principal=PRINCIPAL)
        implementation = session.view()["implementation"]
        self.assertEqual(implementation, {"boundHash": OUTDATED,
                                          "availableHash": available,
                                          "compatible": False})
        # 查询照常:视图读取不因漂移拒绝。
        self.assertEqual(session.view()["status"], "accepted")
        # 通用取消照常:停止决定照常提交,provider 零调用(先于任何恢复尝试)。
        handle = session._submissions["r1"]
        await session.cancel()
        self.assertEqual(await handle.wait(), {"status": "cancelled"})
        self.assertIsNotNone(session.journal.records.get("stop"))
        self.assertEqual(protocol.calls, 0)
        # 恢复拒绝:实现门先于 execute 门,零续行;漂移未解除前保持拒绝
        # (重绑才解除;generation 不在首版 rebind 范围)。
        self.actions.clear()
        with self.assertRaises(ServiceError) as raised:
            session.recover()
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("implementation-incompatible", 409))
        self.assertNotIn("execute", self.actions)
        with self.assertRaises(ServiceError) as raised:
            session.recover()
        self.assertEqual(raised.exception.code, "implementation-incompatible")

    async def test_recovery_settles_expired_interruption_before_refusing(self):
        server = self.make_server(protocol=FakeProtocol(text="must-not-run"),
                                  channels=[gen_channel()])
        self._write_drifted_interrupted(sid := str(uuid4()),
                                        deadline="2026-01-01T00:00:02Z")
        session = server.open_session(channel="gen", session_id=sid,
                                      principal=PRINCIPAL)
        self.actions.clear()
        # 先按共享停止顺序收尾已到期的中断(deadline 终态),再抛实现门。
        with self.assertRaises(ServiceError) as raised:
            session.recover()
        self.assertEqual(raised.exception.code, "implementation-incompatible")
        self.assertEqual(session.journal.records["input:r1"]["status"], "failed")
        self.assertEqual(await session._submissions["r1"].wait(),
                         {"status": "failed", "code": "deadline"})
        self.assertNotIn("execute", self.actions)

    async def test_rebind_configure_authorization_three_states(self):
        server = self.make_server()
        sid = str(uuid4())
        session = server.create_session(channel="chat", session_id=sid,
                                        principal=PRINCIPAL)
        branch = session.view()["branch"]
        available = session.view()["implementation"]["availableHash"]
        await self.close_server()
        server = self.make_server(channels=[chat_channel("Chat v2.")])
        session = server.open_session(channel="chat", session_id=sid,
                                      principal=PRINCIPAL)
        available = session.view()["implementation"]["availableHash"]
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            self.decisions["configure"] = decision
            before = self.path(sid).read_bytes()
            try:
                with self.assertRaises(ServiceError) as raised:
                    server.rebind_session(
                        channel="chat", session_id=sid,
                        expected_head=branch, implementation_hash=available)
                self.assertEqual((raised.exception.code, raised.exception.status),
                                 (code, status))
            finally:
                self.decisions.pop("configure", None)
            self.assertEqual(self.path(sid).read_bytes(), before)
            self.assertFalse(session.view()["implementation"]["compatible"])
        # 放行:追加绑定快照,视图转为兼容。
        self.actions.clear()
        view = server.rebind_session(channel="chat", session_id=sid,
                                     expected_head=branch,
                                     implementation_hash=available)
        self.assertEqual(self.actions, ["configure"])
        self.assertTrue(view["implementation"]["compatible"])
        self.assertEqual(view["implementation"]["boundHash"], available)
        self.assertEqual(len(self._binding_versions(session)), 2)

    async def test_rebind_head_and_hash_conflicts_refuse(self):
        server = self.make_server()
        sid = str(uuid4())
        session = server.create_session(channel="chat", session_id=sid,
                                        principal=PRINCIPAL)
        branch = session.view()["branch"]
        available = session.view()["implementation"]["availableHash"]
        await self.close_server()
        server = self.make_server(channels=[chat_channel("Chat v2.")])
        session = server.open_session(channel="chat", session_id=sid,
                                      principal=PRINCIPAL)
        available = session.view()["implementation"]["availableHash"]
        before = self.path(sid).read_bytes()
        # 分支头不匹配(过时 head / 未知 branch):409,零追加。
        stale = {"branchId": branch["branchId"], "head": "stale-node"}
        unknown = {"branchId": "no-such-branch", "head": branch["head"]}
        for head in (stale, unknown):
            with self.assertRaises(ServiceError) as raised:
                server.rebind_session(channel="chat", session_id=sid,
                                      expected_head=head,
                                      implementation_hash=available)
            self.assertEqual((raised.exception.code, raised.exception.status),
                             ("stale-branch", 409))
        # 部署标识不匹配:409,零追加。
        with self.assertRaises(ServiceError) as raised:
            server.rebind_session(channel="chat", session_id=sid,
                                  expected_head=branch,
                                  implementation_hash="f" * 64)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("implementation-mismatch", 409))
        # 请求形状非法:400(invalid-input),零追加。
        for bad_head in (None, {}, {"branchId": branch["branchId"]},
                         {"branchId": branch["branchId"], "head": branch["head"],
                          "extra": 1},
                         {"branchId": "", "head": branch["head"]}):
            with self.assertRaises(ServiceError) as raised:
                server.rebind_session(channel="chat", session_id=sid,
                                      expected_head=bad_head,
                                      implementation_hash=available)
            # 空 branchId/head 沿既有身份校验各自的 400 码。
            self.assertIn(raised.exception.code,
                          ("invalid-input", "invalid-branch-id", "invalid-head"))
            self.assertEqual(raised.exception.status, 400)
        for bad_hash in (None, "", 42):
            with self.assertRaises(ServiceError) as raised:
                server.rebind_session(channel="chat", session_id=sid,
                                      expected_head=branch,
                                      implementation_hash=bad_hash)
            self.assertEqual(raised.exception.code, "invalid-input")
        self.assertEqual(self.path(sid).read_bytes(), before)
        self.assertFalse(session.view()["implementation"]["compatible"])

    async def test_rebind_busy_refuses_without_implicit_cancel(self):
        protocol = PendingProtocol()
        server = self.make_server(protocol)
        sid = str(uuid4())
        session = server.create_session(channel="chat", session_id=sid,
                                        principal=PRINCIPAL)
        branch = session.view()["branch"]
        available = session.view()["implementation"]["availableHash"]
        owner = await session.submit(request_id="o1", content="q")
        await asyncio.wait_for(protocol.started.wait(), 2)
        branch = session.view()["branch"]
        # 在途 turn:409,不隐式取消、不等待、不迁移。
        with self.assertRaises(ServiceError) as raised:
            server.rebind_session(channel="chat", session_id=sid,
                                  expected_head=branch,
                                  implementation_hash=available)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("session-busy", 409))
        self.assertFalse(protocol.cancelled)
        self.assertIsNone(session.journal.records.get("stop"))
        self.assertEqual(session.journal.records["input:o1"]["status"], "accepted")
        # 排队输入同样忙碌(q1 接纳批推进了分支头,按当前标记确认)。
        await session.submit(request_id="q1", content="hint")
        self.assertEqual(session.journal.records["input:q1"]["status"], "queued")
        branch = session.view()["branch"]
        with self.assertRaises(ServiceError) as raised:
            server.rebind_session(channel="chat", session_id=sid,
                                  expected_head=branch,
                                  implementation_hash=available)
        self.assertEqual(raised.exception.code, "session-busy")
        self.assertEqual(session.journal.records["input:q1"]["status"], "queued")
        protocol.release.set()
        self.assertEqual(await owner.wait(), {"status": "completed",
                                              "output": "late"})
        await asyncio.wait_for(session._submissions["q1"].wait(), 2)
        await self.close_server()
        # 静止后(换部署产生漂移):同一确认被接受。
        server = self.make_server(protocol=FakeProtocol(text="fresh"),
                                  channels=[chat_channel("Chat v2.")])
        session = server.open_session(channel="chat", session_id=sid,
                                      principal=PRINCIPAL)
        branch = session.view()["branch"]
        available = session.view()["implementation"]["availableHash"]
        view = server.rebind_session(channel="chat", session_id=sid,
                                     expected_head=branch,
                                     implementation_hash=available)
        self.assertTrue(view["implementation"]["compatible"])

    async def test_rebind_only_interactive_other_kinds_unsupported(self):
        configuration = {"model": "prov/text", "instructions": "Investigate.",
                         "end": {"type": "object"}}
        execute = {"configurations": {"main": configuration}}
        channels = [
            gen_channel(),
            define_workflow_channel(name="flow", version="1", execute=execute,
                                    initial=lambda content=None: {"n": 0},
                                    advance=lambda checkpoint, ctx: None),
            define_loop_channel(name="tick", version="1", interval_ms=3600000,
                                execute=execute,
                                initial=lambda content=None: {"n": 0},
                                advance=lambda checkpoint, ctx: None),
        ]
        server = self.make_server(channels=channels)
        for channel in ("gen", "flow", "tick"):
            sid = str(uuid4())
            server.create_session(channel=channel, session_id=sid,
                                  principal=PRINCIPAL)
            self.actions.clear()
            with self.assertRaises(ServiceError) as raised:
                server.rebind_session(channel=channel, session_id=sid,
                                      expected_head={"branchId": "b", "head": "h"},
                                      implementation_hash="f" * 64)
            # kind 门先于授权:unsupported-capability 400,零 configure 回调。
            self.assertEqual((raised.exception.code, raised.exception.status),
                             ("unsupported-capability", 400))
            self.assertEqual(self.actions, [])

    async def test_rebind_success_new_binding_new_inputs_old_facts_unchanged(self):
        server = self.make_server(protocol=FakeProtocol(text="old"))
        sid = str(uuid4())
        session = server.create_session(channel="chat", session_id=sid,
                                        principal=PRINCIPAL)
        branch = session.view()["branch"]
        old_available = session.view()["implementation"]["availableHash"]
        old_binding = self._binding_versions(session)
        handle = await session.submit(request_id="q1", content="question")
        self.assertEqual(await handle.wait(), {"status": "completed",
                                               "output": "old"})
        branch = session.view()["branch"]
        old_history = session.messages()
        prefix = self.path(sid).read_bytes()
        await self.close_server()
        # 依赖实现变化:新部署下视图判不兼容。
        server = self.make_server(protocol=FakeProtocol(text="new"),
                                  channels=[chat_channel("Chat v2.")])
        session = server.open_session(channel="chat", session_id=sid,
                                      principal=PRINCIPAL)
        new_available = session.view()["implementation"]["availableHash"]
        self.assertNotEqual(new_available, old_available)
        self.assertFalse(session.view()["implementation"]["compatible"])
        self.assertEqual(session.messages(), old_history)
        # 显式 rebind:确认原分支头与当前部署标识。
        view = server.rebind_session(channel="chat", session_id=sid,
                                     expected_head=branch,
                                     implementation_hash=new_available)
        implementation = view["implementation"]
        self.assertEqual(implementation, {"boundHash": new_available,
                                          "availableHash": new_available,
                                          "compatible": True})
        # rebind 不动分支头、不改既有事实:文件只追加,历史逐字节相同
        # (untilCommit 随绑定批前进,消息列表本身不变)。
        self.assertEqual(view["branch"], branch)
        self.assertEqual(session.messages()["messages"], old_history["messages"])
        self.assertTrue(self.path(sid).read_bytes().startswith(prefix))
        # 初始绑定记录保留,追加当前部署快照。
        versions = self._binding_versions(session)
        self.assertEqual(len(versions), 2)
        self.assertEqual(versions[0], old_binding[0])
        self.assertEqual(versions[1]["boundHash"], new_available)
        # 之后新接纳的输入用新实现;旧输入事实不变。
        handle = await session.submit(request_id="q2", content="follow-up")
        self.assertEqual(await handle.wait(), {"status": "completed",
                                               "output": "new"})
        self.assertEqual(server._protocol.calls, 1)
        history = session.messages()["messages"]
        self.assertEqual([m["role"] for m in history],
                         ["user", "assistant", "user", "assistant"])
        self.assertEqual(history[-2]["content"], "follow-up")
        self.assertEqual(history[-1]["content"], "new")

    async def test_rebind_idempotent_repeat_and_cold_persistence(self):
        server = self.make_server()
        live = str(uuid4())
        cold_id = str(uuid4())
        first = server.create_session(channel="chat", session_id=live,
                                      principal=PRINCIPAL)
        cold = server.create_session(channel="chat", session_id=cold_id,
                                     principal=PRINCIPAL)
        branch = first.view()["branch"]
        cold_branch = cold.view()["branch"]
        available = first.view()["implementation"]["availableHash"]
        await self.close_server()
        server = self.make_server(channels=[chat_channel("Chat v2.")])
        session = server.open_session(channel="chat", session_id=live,
                                      principal=PRINCIPAL)
        branch = session.view()["branch"]
        available = session.view()["implementation"]["availableHash"]
        # 冷 rebind:不经 open,直接在磁盘日志上接受新绑定,不进 registry。
        view = server.rebind_session(channel="chat", session_id=cold_id,
                                     expected_head=cold_branch,
                                     implementation_hash=available)
        self.assertEqual(view["implementation"]["compatible"], True)
        self.assertEqual(view["sessionId"], cold_id)
        self.assertNotIn(("chat", cold_id), server._sessions)
        view = server.rebind_session(channel="chat", session_id=live,
                                     expected_head=branch,
                                     implementation_hash=available)
        self.assertTrue(view["implementation"]["compatible"])
        seq = session.journal.seq
        # 幂等:同参重复 rebind 成功且零追加。
        again = server.rebind_session(channel="chat", session_id=live,
                                      expected_head=branch,
                                      implementation_hash=available)
        self.assertEqual(again["implementation"], view["implementation"])
        self.assertEqual(session.journal.seq, seq)
        # 冷重开保持:绑定已持久,重启后仍兼容。
        await self.close_server()
        server = self.make_server(channels=[chat_channel("Chat v2.")])
        session = server.open_session(channel="chat", session_id=live,
                                      principal=PRINCIPAL)
        implementation = session.view()["implementation"]
        self.assertTrue(implementation["compatible"])
        self.assertEqual(implementation["boundHash"], available)
        self.assertEqual(len(self._binding_versions(session)), 2)
