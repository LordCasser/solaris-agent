"""Delegation birth tool ceiling (D8): a child's face is fixed at creation.

The birth face is the channel's user-tool upper bound ∩ the target
configuration's tools ∩ the original input's frozen selection ∩ the
authorization in force at creation. It is saved in the child record, so a
later widened declaration, configuration or authorization cannot extend an
existing child, and a cold reopen rebuilds the same face from the record.
Current read/execute authorization keeps governing every dispatch; the birth
ceiling only limits the tool face and never replaces an authorization.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel, define_tool

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, END_SCHEMA, Lane, PARENT_MARKER,
                              RouterProtocol, create_call, observe_child,
                              text_result, tool_result)

TOOL_SCHEMA = {"type": "object", "properties": {"note": {"type": "string"}}}
DEEP_MARKER = "Deeper still."


def _target(tools, instructions=CHILD_MARKER):
    """One delegation target declaring its own user tools."""
    return {"model": "prov/text", "instructions": instructions, "tools": tools,
            "end": END_SCHEMA}


def _user_tools(request):
    """The ordinary user tools of one frozen model request, in declared order."""
    return [spec["name"] for spec in request["payload"]["tools"]
            if not spec["name"].startswith("conversation_")
            and spec["name"] not in ("read_artifact", "end")]


def _tool_names(request):
    return [spec["name"] for spec in request["payload"]["tools"]]


class DelegationBirthToolTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-birth-tools-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.executed = []
        self.widened = False
        self.revoked = False
        self.tools = {name: self._tool(name) for name in ("a", "b", "c", "d")}

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _tool(self, name):
        def execute(_context):
            self.executed.append(name)
            return {"note": name}
        return define_tool(name=name, description=f"Tool {name}.",
                           parameters=TOOL_SCHEMA, execute=execute)

    def _open(self, protocol, *, channel_tools, targets, authorize=None,
              session_id=None):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, tools=channel_tools,
            delegation={"maxGeneration": 2, "maxChildren": 4,
                        "targets": targets})
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _reference: "secret",
            protocol=protocol, registered_tools=list(self.tools.values()))
        return self.server.create_session(channel="chat",
                                          session_id=session_id or str(uuid4()),
                                          principal=PRINCIPAL)

    def _rows(self, session):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [json.loads(line) for line in path.read_text(encoding="utf-8")
                .splitlines()]

    def _records(self, session, prefix):
        latest = {}
        for row in self._rows(session):
            for change in row["changes"]:
                if change["id"].startswith(prefix):
                    latest[change["id"]] = change["value"]
        return latest

    def _child_requests(self, protocol):
        return [request for request in protocol.requests
                if CHILD_MARKER in request["payload"]["messages"][0]["content"]]

    def _freeze_selection(self, session, request_id, selection):
        """Commit one input's frozen selection the way admission does (D3)."""
        record = dict(session._inputs[request_id])
        record["selection"] = selection
        batch = [{"id": "input:" + request_id, "value": record}]
        session._append(batch)
        session._apply_batch(batch)

    async def _started(self, lane, count=1):
        """Wait until one lane really issued its next model request."""
        for _attempt in range(200):
            if lane.streams >= count:
                return
            await asyncio.sleep(0.01)
        self.fail("the scripted conversation never reached its request")

    async def test_birth_face_is_the_declared_intersection(self):
        # 父 channel [a,b] ∩ 目标配置 [b,c] ∩ 输入冻结选择 [b] → 出生面 [b]
        parent = Lane([create_call("child"), text_result("done")])
        child = Lane([tool_result(("end", '{"answer": "found"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._open(protocol, channel_tools=["a", "b"],
                             targets={"probe": _target(["b", "c"])})
        submission = await session.submit(request_id="r1", content="go")
        # 接纳批的冻结选择:在父级首个模型轮派发 create 之前已提交。
        self._freeze_selection(session, "r1",
                               {"conversations": {"delegate:probe":
                                                  {"tools": ["b"]}}})
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual(_user_tools(self._child_requests(protocol)[0]), ["b"])
        records = self._records(session, "conversation:child:")
        record = next(iter(records.values()))
        self.assertEqual(record["birthTools"], ["b"])

    async def test_frozen_selection_narrows_a_wider_intersection(self):
        # 同一 channel/目标配置都为 [a,b,c] 时,冻结选择仍是决定性的一侧
        parent = Lane([create_call("child"), text_result("done")])
        child = Lane([tool_result(("end", '{"answer": "found"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._open(protocol, channel_tools=["a", "b", "c"],
                             targets={"probe": _target(["a", "b", "c"])})
        submission = await session.submit(request_id="r1", content="go")
        self._freeze_selection(session, "r1",
                               {"conversations": {"delegate:probe":
                                                  {"tools": ["b"]}}})
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual(_user_tools(self._child_requests(protocol)[0]), ["b"])

    async def test_widening_after_creation_does_not_reach_an_existing_child(self):
        # 创建时 c 未获当前授权 → 出生面 [b];之后授权、channel 上限与目标面
        # 全部扩宽(装配刷新整体替换),已在的 child 仍是 [b],新 child 才取得。
        gate = asyncio.Event()
        parent = Lane([create_call("child"), observe_child(),
                       create_call("later"), observe_child(),
                       text_result("done")])
        child = Lane([(gate, text_result("thinking")),
                      tool_result(("end", '{"answer": "first"}')),
                      tool_result(("end", '{"answer": "later"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})

        def authorize(access):
            if access["action"] != "execute":
                return True
            if (access.get("tool") or {}).get("name") == "c" and not self.widened:
                return False
            return True

        session = self._open(protocol, channel_tools=["a", "b", "c"],
                             targets={"probe": _target(["b", "c"])},
                             authorize=authorize)
        submission = await session.submit(request_id="r1", content="go")
        await self._started(child)
        config, entry, provider, face = session.delegation["targets"]["probe"]
        self.widened = True
        session.channel.tools = ["a", "b", "c", "d"]
        session.delegation = {
            **session.delegation,
            "targets": {"probe": (config, entry, provider,
                                  [*face, self.tools["d"]])}}
        gate.set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        requests = self._child_requests(protocol)
        self.assertEqual(_user_tools(requests[0]), ["b"])
        self.assertEqual(_user_tools(requests[1]), ["b"])
        self.assertEqual(_user_tools(requests[2]), ["b", "c", "d"])

    async def test_cold_reopen_restores_the_recorded_face(self):
        # 中断后重开:子项载体按记录重建,同样 [b];恢复的请求不因当前
        # 授权放宽而取得 c。
        gate = asyncio.Event()
        session_id = str(uuid4())
        parent = Lane([create_call("child"),
                       tool_result(("conversation_observe", '{"wait": true}'))])
        child = Lane([tool_result(("conversation_create",
                                   '{"key": "g", "target": "deep"}')),
                      observe_child(),
                      (gate, text_result("never"))])
        grandchild = Lane([(gate, text_result("never"))])
        targets = {"probe": _target(["b", "c"]),
                   "deep": _target(["b"], instructions=DEEP_MARKER)}
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child,
                                   DEEP_MARKER: grandchild})

        def denying(access):
            if access["action"] != "execute":
                return True
            return (access.get("tool") or {}).get("name") != "c"

        session = self._open(protocol, channel_tools=["a", "b", "c"],
                             targets=targets, authorize=denying,
                             session_id=session_id)
        await session.submit(request_id="r1", content="go")
        await asyncio.sleep(0.05)
        await self.server.close()
        self.server = None
        before = self._records(session, "conversation:child:")
        self.assertEqual(len(before), 2)
        resumed_parent = Lane([text_result("resumed")])
        resumed_child = Lane([tool_result(("end", '{"answer": "late"}'))])
        reopened = self._open(
            RouterProtocol({PARENT_MARKER: resumed_parent,
                            CHILD_MARKER: resumed_child,
                            DEEP_MARKER: Lane([text_result("never")])}),
            channel_tools=["a", "b", "c"], targets=targets,
            session_id=session_id)
        # 载体按记录重建:当前 probe 面仍声明 [b,c],记录的出生面仍是 [b]
        probe = next(carrier for key, carrier in reopened._children.items()
                     if key in before
                     and carrier.conversation["target"] == "probe")
        self.assertEqual([tool.name for tool in probe.tools], ["b"])
        self.assertTrue(reopened.recover())
        replayed = await reopened.submit(request_id="r1", content="go")
        self.assertEqual(await replayed.wait(),
                         {"status": "completed", "output": "resumed"})
        self.assertEqual(_user_tools(self._child_requests(reopened.protocol)
                                     [-1]), ["b"])

    def _parent_turn(self, session):
        turns = self._records(session, "turn:")
        return next(value["turnId"] for value in turns.values()
                    if value.get("status") == "running")

    async def test_empty_birth_face_keeps_system_tools(self):
        # channel [a] ∩ 目标配置 [c] = ∅ → 无用户工具,系统工具照常
        parent = Lane([create_call("child"), text_result("done")])
        child = Lane([tool_result(("end", '{"answer": "found"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._open(protocol, channel_tools=["a"],
                             targets={"probe": _target(["c"])})
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        request = self._child_requests(protocol)[0]
        self.assertEqual(_user_tools(request), [])
        self.assertEqual(_tool_names(request),
                         ["conversation_create", "conversation_observe",
                          "conversation_cancel", "conversation_message",
                          "read_artifact", "end"])
        records = self._records(session, "conversation:child:")
        record = next(iter(records.values()))
        self.assertEqual(record["birthTools"], [])
        self.assertEqual(record["status"], "completed")

    async def test_birth_ceiling_does_not_replace_current_authorization(self):
        # 出生面含 b 不等于获得许可:创建后撤销 execute,b 的派发被拒绝,
        # 工具不执行、child 照常推进。
        gate = asyncio.Event()
        parent = Lane([create_call("child"), observe_child(), text_result("done")])
        child = Lane([(gate, tool_result(("b", '{"note": "x"}'))),
                      tool_result(("end", '{"answer": "ok"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})

        def authorize(access):
            if access["action"] != "execute":
                return True
            if (access.get("tool") or {}).get("name") == "b" and self.revoked:
                return False
            return True

        session = self._open(protocol, channel_tools=["a", "b"],
                             targets={"probe": _target(["b"])},
                             authorize=authorize)
        submission = await session.submit(request_id="r1", content="go")
        await self._started(child)
        self.revoked = True
        gate.set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual(self.executed, [])
        calls = self._records(session, "call:")
        rejected = next(call for call in calls.values()
                        if call["name"] == "b")
        self.assertEqual((rejected["status"],
                          rejected["error"]["code"]),
                         ("not-executed", "forbidden"))


if __name__ == "__main__":
    unittest.main()
