"""A restart never rewrites a child that already reached its terminal.

``resume_after_restart`` rebuilds the children of one interrupted turn: a
child suspended in an admitted observe wait continues, while a child
interrupted mid-round (model sampling or tool execution) closes as
``result-unknown`` with its subtree. A child that already committed
completed/failed/cancelled is none of those positions — it keeps the terminal
it recorded. The defect this file pins closed *every* child of the turn:
``stage_cascade`` stages nothing for a terminal child, so the batch stayed
empty and ``session._append([])`` rejected it as ``invalid-change``, failing
the whole ``recover()`` even though the suspended parent could have resumed.

Scripted lanes, the protocol double and the two-target create batch come from
the delegation fixtures; the local copies exist so this file keeps its own
crash position instead of editing a fixture shared with a parallel change.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel
from solaris_agent.core.conversation.delegation import child as delegation_child

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, Lane, PARENT_MARKER, RouterProtocol,
                              _last_created_id, text_result, tool_result)

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
# 两个 child 需要各自的指令前缀,RouterProtocol 才能按真实对话分流脚本。
AUDIT_MARKER = "Audit the second path."
DELEGATION = {"maxGeneration": 1, "maxChildren": 4,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": CHILD_MARKER,
                                    "end": END_SCHEMA},
                          "audit": {"model": "prov/text",
                                    "instructions": AUDIT_MARKER,
                                    "end": END_SCHEMA}}}
END = tool_result(("end", '{"answer": "ok"}'))


def create_pair():
    """One parallel batch creating A (probe) and B (audit) in the same turn.

    Receipts keep call order, so ``_last_created_id`` yields B's id: the
    child a suspended parent waits on while A finishes on its own.
    """
    return tool_result(
        ("conversation_create",
         json.dumps({"key": "a", "target": "probe", "material": "probe"})),
        ("conversation_create",
         json.dumps({"key": "b", "target": "audit", "material": "audit"})))


def observe_last(wait=True):
    """A scripted observe call on the newest created child (B)."""
    def build(request):
        return tool_result(("conversation_observe",
                            json.dumps({
                                "conversationIds": [_last_created_id(request)],
                                "wait": wait})))
    return build


class ChildRestartCompletedSiblingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(
            prefix="solaris-child-restart-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _create(self, protocol, session_id=None):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(channel="chat",
                                          session_id=session_id or str(uuid4()),
                                          principal=PRINCIPAL)

    def _journal(self, session):
        """The committed journal rows of one session."""
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [json.loads(line) for line in path.read_text(encoding="utf-8")
                .splitlines()]

    def _records(self, session, prefix):
        """The latest record values under one journal id prefix."""
        latest = {}
        for row in self._journal(session):
            for change in row["changes"]:
                if change["id"].startswith(prefix):
                    latest[change["id"]] = change["value"]
        return latest

    def _commits(self, session, identifier):
        """How many committed rows carry one record id."""
        return sum(1 for row in self._journal(session)
                   for change in row["changes"] if change["id"] == identifier)

    @staticmethod
    async def _eventually(predicate, timeout=3.0):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.01)
        raise AssertionError("condition not reached")

    async def test_recovery_closes_only_the_still_working_sibling(self):
        gate = asyncio.Event()
        session_id = str(uuid4())
        parent = Lane([create_pair(), observe_last()])
        probe = Lane([END])
        audit = Lane([(gate, END)])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: probe,
                                               AUDIT_MARKER: audit}),
                               session_id=session_id)
        await session.submit(request_id="r1", content="go")

        def parked():
            """A committed its end, B is still mid-round, parent waits on B."""
            statuses = sorted(record["status"] for record in self._records(
                session, "conversation:child:").values())
            return statuses == ["completed", "working"] and bool(
                session._waiters)

        await self._eventually(parked)
        before = self._records(session, "conversation:child:")
        done_key = next(key for key, value in before.items()
                        if value["status"] == "completed")
        done_record = before[done_key]
        done_commits = self._commits(session, done_key)
        # 崩溃位置:父级挂在已接纳的 observe(wait) 上,A 的终态已提交。
        await self.server.close()
        self.server = None

        resumed = Lane([text_result("resumed")])
        reopened = self._create(RouterProtocol({PARENT_MARKER: resumed}),
                                session_id=session_id)
        # 收束只应针对 B;把 A 也交给 close_subtree 会得到空批次,
        # journal 以 invalid-change 拒绝,整个恢复在此失败。
        self.assertTrue(reopened.recover())
        replayed = await reopened.submit(request_id="r1", content="go")
        self.assertEqual(await replayed.wait(),
                         {"status": "completed", "output": "resumed"})
        after = self._records(reopened, "conversation:child:")
        # A 的终态与写入次数都不变:恢复没有重写任何已终结的 child。
        self.assertEqual(after[done_key], done_record)
        self.assertEqual(self._commits(reopened, done_key), done_commits)
        working_key = next(key for key in after if key != done_key)
        self.assertEqual((after[working_key]["status"],
                          after[working_key].get("code")),
                         ("failed", "result-unknown"))

    async def test_a_turn_of_terminal_children_stages_no_closure(self):
        session_id = str(uuid4())
        parent = Lane([create_pair(), text_result("done")])
        probe = Lane([END])
        audit = Lane([END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: probe,
                                               AUDIT_MARKER: audit}),
                               session_id=session_id)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        await self.server.close()
        self.server = None

        # 这里没有挂起的父等待,恢复不会自动到达这个函数;重放已保留两个
        # child 的终态,故直接调用它以核对收束面:终态 child 既不该进
        # close_subtree,也不该产生任何批次。
        reopened = self._create(RouterProtocol({PARENT_MARKER: Lane([])}),
                                session_id=session_id)
        before = self._records(reopened, "conversation:child:")
        self.assertEqual(sorted(record["status"] for record in before.values()),
                         ["completed", "completed"])
        turn_id = next(iter(before.values()))["parent"]["turnId"]
        carriers = delegation_child.state.children_of(reopened, turn_id)
        self.assertEqual(len(carriers), 2)
        batches = []
        append = reopened._append

        def record(changes, **kwargs):
            batches.append(list(changes))
            return append(changes, **kwargs)

        with mock.patch.object(delegation_child, "close_subtree",
                               wraps=delegation_child.close_subtree) as closed, \
                mock.patch.object(reopened, "_append", side_effect=record):
            delegation_child.resume_after_restart(reopened, turn_id)
        # 零收束调用、零批次(尤其没有空批次)、零驱动任务。
        self.assertEqual(closed.call_count, 0)
        self.assertEqual(batches, [])
        self.assertEqual([carrier.task for carrier in carriers], [None, None])
        self.assertEqual(self._records(reopened, "conversation:child:"), before)


if __name__ == "__main__":
    unittest.main()
