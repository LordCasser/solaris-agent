"""Session management plane: metadata create, explicit open, list, quiescent delete.

Everything drives the real public entries of `AgentServer`. `create_session`
carries an optional JSON object metadata saved atomically inside the first
initialization batch; idempotent retries keep the first-saved value and an
explicit non-object refuses before anything persists. `open_session` only
opens an existing session — missing, uninitialized, torn or already-removed
journals refuse with session-not-found/404 and nothing is created — and never
schedules work. `list_sessions` is an authorized read-only view of the
currently readable sessions with their saved metadata; enumeration registers
nothing and delivers no entry whose current read is refused or unavailable.
`delete_session` checks the `delete` decision, refuses busy work with
session-busy/409 without implicit cancellation, removes the session from the
visible set (tombstone commit) before clearing its journal and artifact files,
so an interrupted cleanup cannot resurrect the removed session through list,
open, recover or a same-id create.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel, define_interactive_channel,
                           define_loop_channel)

from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER

BOB = {"namespace": "test", "id": "bob"}


class SessionManagementTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-session-mgmt-")
        self.data_dir = Path(self.temp.name)
        self.server = None
        self.actions = []
        self.decisions = {}
        self.denied_sessions = set()

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await asyncio.wait_for(self.server.close(), 5)
        finally:
            self.temp.cleanup()

    def authorize(self, access):
        self.actions.append(access["action"])
        if access.get("sessionId") in self.denied_sessions:
            return False
        return self.decisions.get(access["action"], True)

    def make_server(self, protocol=None, channel=None):
        channel = channel or define_generation_channel(
            name="gen", version="1", model="prov/text", instructions="Answer.",
            read_output=lambda text, _content: {"text": text.upper()})
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            protocol=protocol if protocol is not None else FakeProtocol(text="answer"),
            authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server

    async def close_server(self):
        await asyncio.wait_for(self.server.close(), 5)
        self.server = None

    def path(self, session_id, channel="gen"):
        return self.data_dir / channel / (session_id + ".jsonl")

    @staticmethod
    def _line(record) -> bytes:
        return (json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8")

    def _write_interrupted(self, session_id) -> None:
        """Hand-write one crash-left generation input: accepted, unsettled."""
        path = self.path(session_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(
            self._line({"version": 1, "seq": 1, "changes": [{
                "id": "session",
                "value": {"sessionId": session_id, "channel": "gen",
                          "kind": "generation",
                          "createdAt": "2026-01-01T00:00:00Z"}}]})
            + self._line({"version": 1, "seq": 2, "changes": [
                {"id": "input:r1",
                 "value": {"requestId": "r1", "content": "hello",
                           "status": "accepted",
                           "acceptedAt": "2026-01-01T00:00:01Z"}}]}))

    def _saved_session_record(self, session_id, channel="gen") -> dict:
        batch = json.loads(self.path(session_id, channel)
                           .read_text(encoding="utf-8").splitlines()[0])
        return next(change["value"] for change in batch["changes"]
                    if change["id"] == "session")

    async def test_create_metadata_three_states(self):
        server = self.make_server()
        first = str(uuid4())
        session = server.create_session(channel="gen", session_id=first,
                                        principal=PRINCIPAL,
                                        metadata={"job": "audit", "n": 1})
        self.assertEqual(session.view()["metadata"], {"job": "audit", "n": 1})
        # 原子首存:session 身份、归属与 metadata 在同一初始批持久提交。
        saved = self._saved_session_record(first)
        self.assertEqual(saved["metadata"], {"job": "audit", "n": 1})
        self.assertEqual(saved["sessionId"], first)
        self.assertEqual(saved["owner"], PRINCIPAL)
        # 省略保持缺省:记录与视图都不携带 metadata 键。
        bare = server.create_session(channel="gen", session_id=str(uuid4()),
                                     principal=PRINCIPAL)
        self.assertNotIn("metadata", bare.view())
        self.assertNotIn("metadata", self._saved_session_record(bare.session_id))
        # 显式 None 与省略同形。
        explicit = server.create_session(channel="gen", session_id=str(uuid4()),
                                         principal=PRINCIPAL, metadata=None)
        self.assertNotIn("metadata", explicit.view())
        # 显式非 object:持久化前拒绝,零文件、零 session。
        for bad in ("meta", [], 42, True):
            missing = str(uuid4())
            with self.assertRaises(ServiceError) as raised:
                server.create_session(channel="gen", session_id=missing,
                                      principal=PRINCIPAL, metadata=bad)
            self.assertEqual((raised.exception.code, raised.exception.status),
                             ("invalid-metadata", 400))
            self.assertFalse(self.path(missing).exists())
        # 已存在 session 的幂等重试带非法 metadata 同样拒绝,零追加。
        before = self.path(first).read_bytes()
        with self.assertRaises(ServiceError) as raised:
            server.create_session(channel="gen", session_id=first,
                                  principal=PRINCIPAL, metadata="bad")
        self.assertEqual(raised.exception.code, "invalid-metadata")
        self.assertEqual(self.path(first).read_bytes(), before)

    async def test_create_idempotent_returns_first_metadata(self):
        server = self.make_server()
        sid = str(uuid4())
        first = server.create_session(channel="gen", session_id=sid,
                                      principal=PRINCIPAL, metadata={"v": 1})
        before = self.path(sid).read_bytes()
        again = server.create_session(channel="gen", session_id=sid,
                                      principal=PRINCIPAL, metadata={"v": 2})
        self.assertIs(again, first)
        self.assertEqual(again.view()["metadata"], {"v": 1})
        self.assertEqual(self.path(sid).read_bytes(), before)
        # 冷重开也返回首存 metadata,重试参数不覆盖。
        await self.close_server()
        server = self.make_server()
        reopened = server.create_session(channel="gen", session_id=sid,
                                         principal=PRINCIPAL, metadata={"v": 3})
        self.assertEqual(reopened.view()["metadata"], {"v": 1})
        self.assertNotIn("metadata", {"v": 3})

    async def test_open_missing_refuses_without_creating(self):
        server = self.make_server()
        sid = str(uuid4())
        with self.assertRaises(ServiceError) as raised:
            server.open_session(channel="gen", session_id=sid, principal=PRINCIPAL)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("session-not-found", 404))
        self.assertFalse(self.path(sid).exists())
        self.assertFalse((self.data_dir / "gen").exists())
        # 创建写入中断:撕裂的初始批不暴露半成品,也不是有效 session。
        torn = str(uuid4())
        self.path(torn).parent.mkdir(parents=True, exist_ok=True)
        record = self._line({"version": 1, "seq": 1, "changes": [{
            "id": "session",
            "value": {"sessionId": torn, "channel": "gen", "kind": "generation",
                      "createdAt": "2026-01-01T00:00:00Z"}}]})
        self.path(torn).write_bytes(record[:len(record) // 2])
        with self.assertRaises(ServiceError) as raised:
            server.open_session(channel="gen", session_id=torn, principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "session-not-found")
        # 撕裂尾修后文件为空:半成品初始化记录从未暴露。
        self.assertEqual(self.path(torn).read_bytes(), b"")
        # 已存在但为空的日志文件同样不是 session,且不新建任何内容。
        empty = str(uuid4())
        self.path(empty).parent.mkdir(parents=True, exist_ok=True)
        self.path(empty).write_bytes(b"")
        with self.assertRaises(ServiceError) as raised:
            server.open_session(channel="gen", session_id=empty, principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "session-not-found")
        self.assertEqual(self.path(empty).read_bytes(), b"")
        # 未知 channel 与非法 session id。
        with self.assertRaises(ServiceError) as raised:
            server.open_session(channel="nope", session_id=str(uuid4()),
                                principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "unknown-channel")
        with self.assertRaises(ServiceError) as raised:
            server.open_session(channel="gen", session_id="not-a-uuid",
                                principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "invalid-session-id")

    async def test_open_cold_session_does_not_schedule(self):
        protocol = FakeProtocol(text="answer")
        server = self.make_server(protocol)
        sid = str(uuid4())
        session = server.create_session(channel="gen", session_id=sid,
                                        principal=PRINCIPAL)
        handle = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await handle.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        seq = session._journal.seq
        await self.close_server()
        protocol = FakeProtocol(text="must-not-run")
        server = self.make_server(protocol)
        reopened = server.open_session(channel="gen", session_id=sid,
                                       principal=PRINCIPAL)
        self.assertEqual(reopened.view()["status"], "completed")
        self.assertEqual(protocol.calls, 0)
        self.assertEqual(reopened._journal.seq, seq)
        self.assertIsNone(reopened._recovering)
        # 打开不存在的 ID 之外的幂等形态:活句柄重复 open 返回同一对象。
        self.assertIs(server.open_session(channel="gen", session_id=sid,
                                          principal=PRINCIPAL), reopened)
        await self.close_server()
        # 有待恢复工作的 session:open 只读取不派发;显式 recover 才收尾。
        interrupted = str(uuid4())
        self._write_interrupted(interrupted)
        protocol = FakeProtocol(text="must-not-run")
        server = self.make_server(protocol)
        pending = server.open_session(channel="gen", session_id=interrupted,
                                      principal=PRINCIPAL)
        self.assertIsNotNone(pending._recovering)
        self.assertEqual(protocol.calls, 0)
        self.assertTrue(pending.recover())
        self.assertEqual(protocol.calls, 0)
        self.assertEqual(await pending._submissions["r1"].wait(),
                         {"status": "failed", "code": "result-unknown"})

    async def test_open_authorization_three_states(self):
        server = self.make_server()
        sid = str(uuid4())
        server.create_session(channel="gen", session_id=sid, principal=PRINCIPAL)
        missing = str(uuid4())
        # 授权先于存在性:拒绝/不明时未知 ID 与已知 ID 得到同一拒绝。
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            self.decisions["read"] = decision
            try:
                for target in (sid, missing):
                    with self.assertRaises(ServiceError) as raised:
                        server.open_session(channel="gen", session_id=target,
                                            principal=PRINCIPAL)
                    self.assertEqual((raised.exception.code,
                                      raised.exception.status), (code, status))
            finally:
                self.decisions.pop("read", None)
        self.assertFalse(self.path(missing).exists())
        self.actions.clear()
        opened = server.open_session(channel="gen", session_id=sid,
                                     principal=PRINCIPAL)
        self.assertEqual(self.actions, ["read"])
        self.assertEqual(opened.session_id, sid)

    async def test_list_scopes_authorization_and_stops_revoked_items(self):
        server = self.make_server()
        a, b = str(uuid4()), str(uuid4())
        server.create_session(channel="gen", session_id=a, principal=PRINCIPAL,
                              metadata={"name": "a"})
        server.create_session(channel="gen", session_id=b, principal=PRINCIPAL,
                              metadata={"name": "b"})
        # 入口三态:拒绝/不明在列举开始前拒绝。
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            self.decisions["read"] = decision
            try:
                with self.assertRaises(ServiceError) as raised:
                    server.list_sessions(channel="gen", principal=PRINCIPAL)
                self.assertEqual((raised.exception.code, raised.exception.status),
                                 (code, status))
            finally:
                self.decisions.pop("read", None)
        self.actions.clear()
        listed = server.list_sessions(channel="gen", principal=PRINCIPAL)
        self.assertEqual([item["sessionId"] for item in listed], sorted([a, b]))
        by_id = {item["sessionId"]: item for item in listed}
        self.assertEqual(by_id[a]["metadata"], {"name": "a"})
        self.assertEqual(by_id[b]["metadata"], {"name": "b"})
        self.assertEqual(by_id[a]["channel"], "gen")
        self.assertEqual(by_id[a]["kind"], "generation")
        self.assertEqual(by_id[a]["status"], "open")
        # 入口 read 一次,每个交付项再各复核一次当前 read。
        self.assertEqual(self.actions, ["read", "read", "read"])
        # 枚举期权限变化:受限条目停止交付,其余照常(受限项仍被逐项复核)。
        self.denied_sessions.add(b)
        self.actions.clear()
        listed = server.list_sessions(channel="gen", principal=PRINCIPAL)
        self.assertEqual([item["sessionId"] for item in listed], [a])
        self.assertEqual(self.actions, ["read", "read", "read"])
        self.denied_sessions.discard(b)
        # 主体隔离:他人 session 不出现,存在性不泄露。
        self.assertEqual(server.list_sessions(channel="gen", principal=BOB), [])
        bob_session = server.create_session(channel="gen", session_id=str(uuid4()),
                                            principal=BOB)
        listed = server.list_sessions(channel="gen", principal=BOB)
        self.assertEqual([item["sessionId"] for item in listed],
                         [bob_session.session_id])
        # 只读:不创建、不恢复、不调度。
        with self.assertRaises(ServiceError) as raised:
            server.list_sessions(channel="nope", principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "unknown-channel")

    async def test_list_reads_cold_sessions_without_registering(self):
        server = self.make_server(FakeProtocol(text="answer"))
        sid = str(uuid4())
        session = server.create_session(channel="gen", session_id=sid,
                                        principal=PRINCIPAL,
                                        metadata={"cold": True})
        handle = await session.submit(request_id="r1", content="hello")
        await handle.wait()
        await self.close_server()
        protocol = FakeProtocol(text="must-not-run")
        server = self.make_server(protocol)
        listed = server.list_sessions(channel="gen", principal=PRINCIPAL)
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0]["sessionId"], sid)
        self.assertEqual(listed[0]["metadata"], {"cold": True})
        self.assertEqual(listed[0]["status"], "completed")
        self.assertEqual(server._sessions, {})
        self.assertEqual(protocol.calls, 0)
        # 未初始化的孤立日志不是 session,跳过;损坏日志如实报告不静默。
        orphan = str(uuid4())
        self.path(orphan).parent.mkdir(parents=True, exist_ok=True)
        self.path(orphan).write_bytes(self._line({"version": 1, "seq": 1, "changes": [
            {"id": "input:x",
             "value": {"requestId": "x", "content": "c", "status": "accepted"}}]}))
        listed = server.list_sessions(channel="gen", principal=PRINCIPAL)
        self.assertEqual([item["sessionId"] for item in listed], [sid])
        stray = str(uuid4())
        self.path(stray).write_text("not-json\n", encoding="utf-8")
        with self.assertRaises(ServiceError) as raised:
            server.list_sessions(channel="gen", principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "corrupt-session")

    async def test_delete_permission_three_states(self):
        server = self.make_server()
        sid = str(uuid4())
        session = server.create_session(channel="gen", session_id=sid,
                                        principal=PRINCIPAL)
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            self.decisions["delete"] = decision
            try:
                with self.assertRaises(ServiceError) as raised:
                    server.delete_session(channel="gen", session_id=sid)
                self.assertEqual((raised.exception.code, raised.exception.status),
                                 (code, status))
            finally:
                self.decisions.pop("delete", None)
        self.assertIn(("gen", sid), server._sessions)
        self.assertTrue(self.path(sid).exists())
        self.actions.clear()
        self.assertIsNone(server.delete_session(channel="gen", session_id=sid))
        self.assertEqual(self.actions, ["delete"])
        self.assertNotIn(("gen", sid), server._sessions)
        self.assertFalse(self.path(sid).exists())
        # 不存在:404,且无 delete 授权回调(无归属主体可查)。
        self.actions.clear()
        with self.assertRaises(ServiceError) as raised:
            server.delete_session(channel="gen", session_id=str(uuid4()))
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("session-not-found", 404))
        self.assertEqual(self.actions, [])
        with self.assertRaises(ServiceError) as raised:
            server.delete_session(channel="nope", session_id=str(uuid4()))
        self.assertEqual(raised.exception.code, "unknown-channel")
        with self.assertRaises(ServiceError) as raised:
            server.delete_session(channel="gen", session_id="not-a-uuid")
        self.assertEqual(raised.exception.code, "invalid-session-id")

    async def test_delete_busy_refuses_without_implicit_cancel(self):
        protocol = PendingProtocol()
        server = self.make_server(protocol)
        sid = str(uuid4())
        session = server.create_session(channel="gen", session_id=sid,
                                        principal=PRINCIPAL)
        handle = await session.submit(request_id="r1", content="hello")
        await asyncio.wait_for(protocol.started.wait(), 2)
        with self.assertRaises(ServiceError) as raised:
            server.delete_session(channel="gen", session_id=sid)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("session-busy", 409))
        # 不隐式取消:在途调用未被打扰,无停止决定,session 仍然可见。
        self.assertFalse(protocol.cancelled)
        self.assertIsNone(session._journal.records.get("stop"))
        self.assertIn(("gen", sid), server._sessions)
        self.assertEqual(session._journal.records["input:r1"]["status"], "accepted")
        protocol.release.set()
        self.assertEqual(await handle.wait(),
                         {"status": "completed", "output": {"text": "LATE"}})
        self.assertIsNone(server.delete_session(channel="gen", session_id=sid))
        self.assertFalse(self.path(sid).exists())
        await self.close_server()
        # 排队输入同样使 session 忙碌。
        protocol = PendingProtocol()
        chat = define_interactive_channel(name="chat", version="1",
                                          model="prov/text", instructions="Chat.")
        server = self.make_server(protocol, channel=chat)
        cid = str(uuid4())
        session = server.create_session(channel="chat", session_id=cid,
                                        principal=PRINCIPAL)
        owner = await session.submit(request_id="o1", content="q")
        await asyncio.wait_for(protocol.started.wait(), 2)
        await session.submit(request_id="q1", content="hint")
        self.assertEqual(session._journal.records["input:q1"]["status"], "queued")
        with self.assertRaises(ServiceError) as raised:
            server.delete_session(channel="chat", session_id=cid)
        self.assertEqual(raised.exception.code, "session-busy")
        self.assertEqual(session._journal.records["input:q1"]["status"], "queued")
        protocol.release.set()
        self.assertEqual((await owner.wait())["status"], "completed")
        self.assertEqual(
            (await asyncio.wait_for(session._submissions["q1"].wait(), 2))["status"],
            "completed")
        self.assertIsNone(server.delete_session(channel="chat", session_id=cid))

    async def test_loop_schedule_blocks_delete_until_stopped(self):
        """活动 loop 调度是忙碌;显式停止未来触发后才可删除(已停止 loop 删除)。"""
        async def advance(state, ctx):
            ctx.finish({"done": True})

        channel = define_loop_channel(
            name="tick", version="1", interval_ms=3600000,
            initial=lambda content: {"job": content}, advance=advance,
            execute={"configurations": {"unused": {
                "model": "prov/text", "instructions": "Idle."}}})
        server = self.make_server(FakeProtocol(), channel=channel)
        sid = str(uuid4())
        session = server.create_session(channel="tick", session_id=sid,
                                        principal=PRINCIPAL)
        handle = await session.submit(request_id="r1", content="daily")
        self.assertEqual(await handle.wait(),
                         {"status": "completed", "output": {"done": True}})
        # 等待下一时点的 loop 仍持未来触发:busy,不隐式停止调度。
        self.assertIsNone(session.view()["loop"]["active"])
        with self.assertRaises(ServiceError) as raised:
            server.delete_session(channel="tick", session_id=sid)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("session-busy", 409))
        self.assertTrue(self.path(sid, "tick").exists())
        self.assertIn(("tick", sid), server._sessions)
        # 显式取消(缺省 scope=session)停止未来触发后,静止 loop 可删除。
        await session.cancel()
        self.assertEqual(session.view()["loop"]["status"], "stopped")
        self.assertIsNone(server.delete_session(channel="tick", session_id=sid))
        self.assertFalse(self.path(sid, "tick").exists())

    async def test_delete_quiescent_clears_files_and_does_not_revive(self):
        server = self.make_server(FakeProtocol(text="x" * 20000))
        sid = str(uuid4())
        session = server.create_session(channel="gen", session_id=sid,
                                        principal=PRINCIPAL,
                                        metadata={"keep": False})
        handle = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await handle.wait(),
                         {"status": "completed", "output": {"text": "X" * 20000}})
        artifacts = self.data_dir / "gen" / (sid + ".artifacts")
        self.assertTrue(artifacts.is_dir())
        self.assertIsNone(server.delete_session(channel="gen", session_id=sid))
        self.assertFalse(self.path(sid).exists())
        self.assertFalse(artifacts.exists())
        self.assertNotIn(("gen", sid), server._sessions)
        self.assertEqual(server.list_sessions(channel="gen", principal=PRINCIPAL), [])
        with self.assertRaises(ServiceError) as raised:
            server.open_session(channel="gen", session_id=sid, principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "session-not-found")
        # recover 不复活:registry 里已无此对象,文件不重现。
        server.recover()
        self.assertFalse(self.path(sid).exists())
        self.assertEqual(server.list_sessions(channel="gen", principal=PRINCIPAL), [])
        # 删除后显式重建同一 ID:全新 session 对象。
        fresh = server.create_session(channel="gen", session_id=sid,
                                      principal=PRINCIPAL, metadata={"fresh": True})
        self.assertEqual(fresh._journal.seq, 1)
        self.assertEqual(fresh.view()["metadata"], {"fresh": True})
        self.assertEqual(fresh.view()["status"], "open")
        self.assertIsNone(fresh.find_input("r1"))
        self.assertIs(self.path(sid).exists(), True)

    async def test_delete_interrupted_cleanup_does_not_revive(self):
        server = self.make_server()
        sid = str(uuid4())
        session = server.create_session(channel="gen", session_id=sid,
                                        principal=PRINCIPAL)
        # 文件清理中断:可见集合已移除,墓碑已落盘,残件不再有效。
        with mock.patch.object(Path, "unlink", side_effect=OSError("busy")):
            with self.assertRaises(ServiceError) as raised:
                server.delete_session(channel="gen", session_id=sid)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("storage-failed", 503))
        self.assertNotIn(("gen", sid), server._sessions)
        tombstone = json.loads(
            self.path(sid).read_text(encoding="utf-8").splitlines()[-1])
        self.assertIn("deleted", [change["id"] for change in tombstone["changes"]])
        with self.assertRaises(ServiceError) as raised:
            server.open_session(channel="gen", session_id=sid, principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "session-not-found")
        self.assertTrue(self.path(sid).exists())  # open 只读,不代清理
        self.assertEqual(server.list_sessions(channel="gen", principal=PRINCIPAL), [])
        server.recover()
        self.assertTrue(self.path(sid).exists())
        # 重复 delete:补完残件清理,对象以 404 报告。
        with self.assertRaises(ServiceError) as raised:
            server.delete_session(channel="gen", session_id=sid)
        self.assertEqual(raised.exception.code, "session-not-found")
        self.assertFalse(self.path(sid).exists())
        # 同 ID create:补完清理后建立全新对象,墓碑消失。
        fresh = server.create_session(channel="gen", session_id=sid,
                                      principal=PRINCIPAL)
        self.assertEqual(fresh._journal.seq, 1)
        self.assertNotIn("deleted", fresh._journal.records)
        self.assertEqual(fresh.view()["status"], "open")
        listed = server.list_sessions(channel="gen", principal=PRINCIPAL)
        self.assertEqual([item["sessionId"] for item in listed], [sid])


if __name__ == "__main__":
    unittest.main()
