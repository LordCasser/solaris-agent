"""Timeline commands (F9-2): the safe-point query and the rewind command.

The timeline records here are appended as one commit batch, which is the shape
the business layers write them in: F9-2 delivers the query over committed
records and the command that forks at one of them, not the node/point writing
of a business commit. Every case therefore reads the same projections a live
append produces.

Scenarios cover the four contract requirements this increment owns: the
complete parent/child boundary (only a closed snapshot offers a point, and
`blocked`/close are not closure), the switch after the current branch settled
(busy refusal, expected-head comparison, no implicit cancel), persistent
atomicity and idempotency (one batch, `created` three states, one winner per
head), and preparation being separate from admission (rewind admits nothing).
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
                           define_loop_channel, define_workflow_channel)
from solaris_agent.records import timeline
from solaris_agent.session import branches

from .fakes import PROVIDER, PRINCIPAL, FakeProtocol, PendingProtocol

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}


# --------------------------------------------------------------- 记录构造


def node(node_id, parent, seq, depth):
    """One node commit record: the producing batch's seq and the path depth."""
    return {"id": "node:" + node_id,
            "value": {"nodeId": node_id, "parent": parent, "seq": seq,
                      "depth": depth}}


def branch(branch_id, head, base_head, created_seq, frozen=None):
    """One branch record; `frozen` appears only when the branch is read-only."""
    value = {"branchId": branch_id, "head": head, "baseHead": base_head,
             "createdSeq": created_seq}
    if frozen is not None:
        value["frozen"] = frozen
    return {"id": "branch:" + branch_id, "value": value}


def point(point_id, node_id, kind="interactive-turn"):
    """One safe-point record on a node."""
    return {"id": "point:" + point_id,
            "value": {"pointId": point_id, "nodeId": node_id, "kind": kind}}


def current(branch_id, head):
    """The current marker: writing it is the switch."""
    return {"id": "current", "value": {"branchId": branch_id, "head": head}}


def _append(session, changes) -> int:
    """Commit one batch the way a business commit would, and return its seq."""
    return session._journal.append(changes)


def grow(session, branch_id="b1", steps=4, prefix="n", kind="interactive-turn",
         base_node=None):
    """Append `steps` business commits under an existing path root.

    Interactive sessions already committed a root node, its main conversation,
    and an `interactive-start` point. The synthetic alias branch forks from
    that root so History retains those initialization facts while each added
    node still matches its physical commit seq.
    """
    branches = _branch_ids(session)
    existing = branch_id in branches
    current_record = timeline.checked_timeline(session._journal.records)["current"]
    if not existing and base_node is None and current_record is not None:
        base_node = current_record["head"]
    if existing and base_node is None:
        base_node = _branch(session, branch_id)["head"]
    head = base_node
    depth = 1 if head is None else _node(session, head)["depth"] + 1
    for step in range(1, steps + 1):
        node_id = prefix + str(step)
        seq = session._journal.seq + 1
        batch = [node(node_id, head, seq, depth),
                 point("p" + node_id, node_id, kind)]
        if branch_id in _branch_ids(session):
            base = _branch(session, branch_id)
            batch.append(branch(branch_id, node_id, base["baseHead"],
                                base["createdSeq"]))
        else:
            base_head = node_id if head is None else head
            batch.append(branch(branch_id, node_id, base_head, seq))
            if current_record is not None and current_record["branchId"] != branch_id:
                original = _branch(session, current_record["branchId"])
                batch.append({"id": "branch:" + current_record["branchId"],
                              "value": timeline.freeze(original)})
        batch.append(current(branch_id, node_id))
        _append(session, batch)
        head, depth = node_id, depth + 1
        current_record = None
    return head


def _node(session, node_id) -> dict:
    """One committed node record."""
    return session._journal.records["node:" + node_id]


def _branch_ids(session) -> set:
    """The branch ids this session's committed records already carry."""
    return {key[len("branch:"):] for key in session._journal.records
            if key.startswith("branch:")}


def _branch(session, branch_id) -> dict:
    """One committed branch record."""
    return session._journal.records["branch:" + branch_id]


def split(session, branch_id, at=None, frozen_branch="b1"):
    """Freeze one branch and continue on a second one forked from `at`.

    Both branches share the prefix the second one forked from, which is the
    A3 → B picture: the sibling's node stays in the journal but out of the
    second branch's path. Freezing a branch while `current` still names it is
    damage, so the same batch selects the new branch — exactly what `rewind`
    writes. A branch that starts at its own fork node records that node's
    commit as `createdSeq`, the last commit it inherits.
    """
    base = _branch(session, frozen_branch)["head"] if at is None else at
    _append(session, [{"id": "branch:" + frozen_branch,
                       "value": timeline.freeze(_branch(session, frozen_branch))},
                      branch(branch_id, base, base, _node(session, base)["seq"]),
                      current(branch_id, base)])
    return base


def linear(session) -> None:
    """A1..A4 on one interactive branch, one commit each."""
    grow(session, branch_id="b1", steps=4)


async def workflow_timeline(session) -> dict:
    """Create the workflow start and checkpoint through the real API."""
    submission = await session.submit(request_id="workflow", content="{}")
    return await submission.wait()


def _ids(page) -> list:
    """The point ids of one page, in the order the page publishes them."""
    return [item["pointId"] for item in page["items"]]


def _start_point_id(session) -> str:
    """The committed interactive root point preserved by the alias branch."""
    return next(value["pointId"] for key, value in session._journal.records.items()
                if key.startswith("point:") and value["kind"] == "interactive-start")


def _interactive_ids(session, *point_ids) -> list:
    """Expected point order, including the real initialization boundary."""
    return [_start_point_id(session), *point_ids]


def _root_node_id(session) -> str:
    """The real or synthetic path root used by the current timeline fixture."""
    return next(value["nodeId"] for key, value in session._journal.records.items()
                if key.startswith("node:") and value["parent"] is None)


class TimelineCommandTestCase(unittest.IsolatedAsyncioTestCase):
    """Shared assembly: one server carrying every channel kind."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-timeline-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.protocol = FakeProtocol(text="answer")

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _server(self, authorize=None, protocol=None):
        def advance_workflow(state, ctx):
            if not state["saved"]:
                ctx.save({"phase": 1})
            else:
                ctx.finish({"done": True})

        self.server = create_agent_server(
            data_dir=self.data_dir,
            channels=[
                define_generation_channel(name="gen", version="1", model="prov/text",
                                          instructions="Answer."),
                define_interactive_channel(name="chat", version="1", model="prov/text",
                                           instructions="Chat."),
                define_workflow_channel(
                    name="flow", version="1",
                    execute={"configurations": {"probe": {
                        "model": "prov/text", "instructions": "Probe.",
                        "end": END_SCHEMA}}},
                    initial=lambda content: json.loads(content),
                    advance=advance_workflow),
                define_loop_channel(name="tick", version="1", interval_ms=3600000,
                                    execute={"configurations": {"probe": {
                                        "model": "prov/text", "instructions": "Probe.",
                                        "end": END_SCHEMA}}},
                                    initial=lambda content: json.loads(content),
                                    advance=lambda checkpoint, ctx: None),
            ],
            providers=[PROVIDER], authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol or self.protocol)
        return self.server

    def _create(self, channel="chat", **assembly):
        """Create one session of the named channel on a fresh server."""
        server = self.server if self.server is not None else self._server(**assembly)
        return server.create_session(channel=channel, session_id=str(uuid4()),
                                     principal=PRINCIPAL)

    def _lines(self, session) -> list:
        """The journal's persisted batches as parsed rows."""
        path = self.data_dir / session.channel.name / (session.session_id + ".jsonl")
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]

    def _channels(self, session) -> list:
        """Every persisted change of one session, in commit order."""
        return [change for row in self._lines(session) for change in row["changes"]]

    def _prefixes(self, session) -> dict:
        """Which record prefixes exist, so a test can say what a command added."""
        return {change["id"].split(":")[0] for change in self._channels(session)}

    async def _assert_code(self, code, status, call, *args, **kwargs):
        """Assert one call fails with exactly this public code and status."""
        with self.assertRaises(ServiceError) as raised:
            call(*args, **kwargs)
        self.assertEqual((raised.exception.code, raised.exception.status), (code, status))


# ------------------------------------------------------------- 安全点查询


class SafePointQueryTests(TimelineCommandTestCase):
    """safePoints is a read: a fixed snapshot of one branch path."""

    async def test_a_new_interactive_session_lists_its_committed_start(self):
        session = self._create()
        before = len(self._lines(session))
        page = session.safe_points()
        self.assertEqual([item["kind"] for item in page["items"]],
                         ["interactive-start"])
        self.assertEqual(page["branch"], session._journal.records["current"])
        self.assertIsNone(page["cursor"])
        self.assertEqual(page["untilCommit"], session._journal.seq)
        self.assertEqual(len(self._lines(session)), before, "查询不写日志")
        self.assertEqual(self.protocol.calls, 0, "查询不派发模型")

    async def test_the_page_lists_the_path_points_and_repeats_identically(self):
        session = self._create()
        linear(session)
        stored = {change["id"]: change["value"] for change in self._channels(session)
                  if change["id"].startswith("point:")}
        before = self._lines(session)
        first = session.safe_points()
        second = session.safe_points()
        self.assertEqual(_ids(first), _interactive_ids(
            session, "pn1", "pn2", "pn3", "pn4"), "根在前的路径顺序")
        self.assertEqual(first, second, "固定快照:重复查询结果相同")
        self.assertEqual(first["branch"], {"branchId": "b1", "head": "n4"})
        self.assertEqual(first["untilCommit"], session._journal.seq)
        for item in first["items"]:
            stored_point = stored["point:" + item["pointId"]]
            self.assertEqual({key: item[key] for key in stored_point}, stored_point,
                             "已提交字段保持原记录")
            node = session._journal.records["node:" + item["nodeId"]]
            self.assertEqual(item["commitSeq"], node["seq"])
            if item["kind"] == "interactive-start":
                root = _root_node_id(session)
                owner = next(value["branchId"]
                             for key, value in session._journal.records.items()
                             if key.startswith("branch:") and value["head"] == root)
                self.assertEqual(item["branchId"], owner)
                self.assertNotEqual(item["branchId"], "b1")
            else:
                self.assertEqual(item["branchId"], "b1")
        seqs = [item["commitSeq"] for item in first["items"]]
        self.assertNotEqual(seqs[0], seqs[1])
        self.assertNotEqual(seqs[0], first["untilCommit"])
        self.assertEqual(self._lines(session), before, "只读:查询不改日志一个字节")

    async def test_a_query_covers_one_branch_path_at_a_time(self):
        session = self._create()
        linear(session)
        split(session, "b2", at="n3")
        grow(session, branch_id="b2", steps=1, prefix="m", base_node="n3")
        page = session.safe_points()
        self.assertEqual(_ids(page), _interactive_ids(
            session, "pn1", "pn2", "pn3", "pm1"), "B 的链不含 n4")
        self.assertEqual(page["branch"], {"branchId": "b2", "head": "m1"})
        frozen = session.safe_points(branch="b1")
        self.assertEqual(_ids(frozen), _interactive_ids(
            session, "pn1", "pn2", "pn3", "pn4"),
                         "冻结分支只读但仍可列点")
        self.assertEqual(frozen["branch"], {"branchId": "b1", "head": "n4"})

    def test_items_carry_the_fixed_snapshot_branch_and_commit(self):
        session = self._create()
        linear(session)
        page = session.safe_points()
        branch = session.view()["branch"]
        self.assertEqual(page["branch"], branch)
        self.assertEqual(page["untilCommit"], session._journal.seq)
        self.assertTrue(page["items"])
        for item in page["items"]:
            node = session._journal.records["node:" + item["nodeId"]]
            self.assertEqual(item["commitSeq"], node["seq"])
            if item["kind"] == "interactive-start":
                root = _root_node_id(session)
                owner = next(value["branchId"]
                             for key, value in session._journal.records.items()
                             if key.startswith("branch:") and value["head"] == root)
                self.assertEqual(item["branchId"], owner)
            else:
                self.assertEqual(item["branchId"], branch["branchId"])
        seqs = [item["commitSeq"] for item in page["items"]]
        self.assertNotEqual(seqs[0], seqs[1])
        self.assertNotEqual(seqs[0], page["untilCommit"])

    def test_a_named_branch_stamps_the_requested_branch_not_current(self):
        session = self._create()
        linear(session)
        split(session, "b2", at="n3")
        self.assertEqual(session.view()["branch"]["branchId"], "b2")
        frozen = session.safe_points(branch="b1")
        self.assertEqual(frozen["branch"]["branchId"], "b1")
        self.assertTrue(frozen["items"])
        for item in frozen["items"]:
            node = session._journal.records["node:" + item["nodeId"]]
            self.assertEqual(item["commitSeq"], node["seq"])
            self.assertNotEqual(item["commitSeq"], frozen["untilCommit"])
            if item["kind"] == "interactive-start":
                root = _root_node_id(session)
                owner = next(value["branchId"]
                             for key, value in session._journal.records.items()
                             if key.startswith("branch:") and value["head"] == root)
                self.assertEqual(item["branchId"], owner)
            else:
                self.assertEqual(item["branchId"], "b1")
            self.assertNotEqual(item["branchId"],
                                session.view()["branch"]["branchId"])

    async def test_reopening_repeats_the_same_item_branch_and_commit(self):
        session = self._create()
        linear(session)
        page = session.safe_points(branch="b1", limit=2)
        session_id = session.session_id
        await self.server.close()
        self.server = None
        reopened = self._server().create_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        again = reopened.safe_points(branch="b1", limit=2)
        self.assertEqual(again, page)
        seqs = [item["commitSeq"] for item in again["items"]]
        self.assertEqual(seqs, [
            reopened._journal.records["node:" + item["nodeId"]]["seq"]
            for item in again["items"]])
        self.assertNotEqual(seqs[0], seqs[1])
        self.assertNotEqual(seqs[0], page["untilCommit"])
        root = _root_node_id(reopened)
        owner = next(value["branchId"]
                     for key, value in reopened._journal.records.items()
                     if key.startswith("branch:") and value["head"] == root)
        self.assertEqual(again["items"][0]["branchId"], owner)
        self.assertNotEqual(again["items"][0]["branchId"], "b1")
        self.assertEqual(again["items"][1]["branchId"], page["branch"]["branchId"])

    def test_a_cursor_page_keeps_the_captured_branch_and_commit(self):
        session = self._create()
        linear(session)
        first = session.safe_points(limit=2)
        bound = (first["branch"]["branchId"], first["untilCommit"])
        self.assertIsInstance(first["cursor"], str)
        split(session, "b2", at="n3")
        self.assertGreater(session._journal.seq, first["untilCommit"])
        self.assertNotEqual(session.view()["branch"]["branchId"], bound[0])
        second = session.safe_points(cursor=first["cursor"], limit=2)
        self.assertTrue(second["items"])
        self.assertEqual(second["branch"], first["branch"])
        self.assertEqual(second["untilCommit"], first["untilCommit"])
        for item in second["items"]:
            node = session._journal.records["node:" + item["nodeId"]]
            self.assertEqual(item["commitSeq"], node["seq"])
            self.assertEqual(item["branchId"], bound[0])
            self.assertNotEqual(item["commitSeq"], bound[1])
            self.assertNotEqual(item["commitSeq"], session._journal.seq)
            self.assertNotEqual(item["branchId"],
                                session.view()["branch"]["branchId"])
        self.assertNotEqual(second["items"][0]["commitSeq"],
                            second["items"][1]["commitSeq"])

    async def test_an_unknown_or_malformed_branch_is_rejected(self):
        session = self._create()
        linear(session)
        split(session, "b2")
        await self._assert_code("invalid-branch-id", 400,
                                session.safe_points, branch="nope")
        for value in ("", 1, 1.0, True, ["b1"]):
            with self.subTest(branch=value):
                await self._assert_code("invalid-branch-id", 400,
                                        session.safe_points, branch=value)

    async def test_a_damaged_timeline_is_damage_not_an_empty_page(self):
        session = self._create()
        linear(session)
        _append(session, [point("p9", "n-gone")])
        await self._assert_code("corrupt-session", 503, session.safe_points)

    async def test_the_page_is_bounded_and_the_cursor_moves_forward(self):
        session = self._create()
        linear(session)
        first = session.safe_points(limit=2)
        self.assertEqual(_ids(first), _interactive_ids(session, "pn1"))
        self.assertIsInstance(first["cursor"], str, "分页游标不透明")
        second = session.safe_points(cursor=first["cursor"], limit=2)
        self.assertEqual(_ids(second), ["pn2", "pn3"])
        self.assertIsInstance(second["cursor"], str, "第二页仍有下一页")
        third = session.safe_points(cursor=second["cursor"], limit=2)
        self.assertEqual((_ids(third), third["cursor"]), (["pn4"], None))
        repeated = session.safe_points(cursor=first["cursor"], limit=2)
        self.assertEqual(repeated, second, "续页固定同一快照与位置")
        self.assertEqual(len(session.safe_points(limit=200)["items"]), 5)
        self.assertEqual(len(session.safe_points()["items"]), 5, "缺省页大小 50")
        for limit in (0, 201, 1.0, "2", True):
            with self.subTest(limit=limit):
                await self._assert_code("invalid-input", 400,
                                        session.safe_points, limit=limit)
        for cursor in (-1, 1.0, "2", True):
            with self.subTest(cursor=cursor):
                await self._assert_code("invalid-cursor", 400,
                                        session.safe_points, cursor=cursor)

    async def test_the_query_passes_read_authorization(self):
        seen = []

        def authorize(access):
            seen.append(access)
            return True

        session = self._create(authorize=authorize)
        linear(session)
        session.safe_points()
        self.assertEqual([access["action"] for access in seen], ["create", "read"])
        self.assertEqual(seen[-1]["sessionId"], session.session_id)
        self.assertEqual(seen[-1]["principal"], PRINCIPAL)

    async def test_runtime_only_closing_state_does_not_hide_points_or_reread_history(self):
        session = self._create()
        linear(session)
        saved_points = _ids(session.safe_points())
        session._closing = True
        try:
            self.assertTrue(branches.open_work(session)["closing"])
            with mock.patch.object(branches.history, "snapshot",
                                   wraps=branches.history.snapshot) as snapshot:
                page = session.safe_points()
            self.assertEqual(_ids(page), saved_points,
                             "runtime-only closing state 不改变已持久点")
            snapshot.assert_called_once_with(session, None, None, None)
        finally:
            session._closing = False

    async def test_generation_and_loop_do_not_support_branching(self):
        seen = []

        def authorize(access):
            seen.append(access)
            return True

        server = self._server(authorize=authorize)
        for channel in ("gen", "tick"):
            with self.subTest(channel=channel):
                seen.clear()
                session = self._create(channel=channel)
                linear(session)
                seen.clear()
                await self._assert_code("unsupported-capability", 400, session.safe_points)
                await self._assert_code("unsupported-capability", 400, session.rewind,
                                        operation_id="op1", point_id="pn3",
                                        expected_head={"branchId": "b1", "head": "n4"})
                self.assertEqual(seen, [], "kind 先判,不发起 read/rewind 授权问询")
                self.assertFalse(session.view()["capabilities"]["rewind"])

    async def test_capabilities_declare_rewind_by_kind(self):
        server = self._server()
        for channel, kind, expected in (("chat", "interactive", True),
                                        ("flow", "workflow", True),
                                        ("gen", "generation", False),
                                        ("tick", "loop", False)):
            with self.subTest(channel=channel):
                session = server.create_session(channel=channel,
                                                session_id=str(uuid4()),
                                                principal=PRINCIPAL)
                view = session.view()
                self.assertEqual(view["kind"], kind)
                self.assertEqual(view["capabilities"], {
                    "manualCompact": kind == "interactive", "rewind": expected,
                    "interruptInTurn": kind == "interactive",
                }, "按 kind 判,不按是否已有分支记录")
                if kind != "interactive":
                    with self.assertRaises(ServiceError) as error:
                        await session.compact({"operationId": "", "expectedHead": {}})
                    self.assertEqual((error.exception.code, error.exception.status), ("unsupported-capability", 400))


# --------------------------------------------------------------- rewind 命令


class RewindCommandTests(TimelineCommandTestCase):
    """rewind prepares a branch in one commit and admits nothing."""

    def _forked(self, **assembly):
        """One interactive session whose committed timeline is A1..A4."""
        session = self._create(**assembly)
        linear(session)
        return session

    async def test_rewind_freezes_the_old_branch_and_selects_the_new_one(self):
        session = self._forked()
        before = self._lines(session)
        receipt = session.rewind(operation_id="op1", point_id="pn3",
                                 expected_head={"branchId": "b1", "head": "n4"})
        self.assertTrue(receipt["created"])
        self.assertEqual((receipt["operationId"], receipt["pointId"]),
                         ("op1", "pn3"))
        self.assertEqual(receipt["from"], {"branchId": "b1", "head": "n4"})
        self.assertEqual(receipt["branch"]["head"], "n3", "起点是 point 的 node")
        self.assertNotEqual(receipt["branch"]["branchId"], "b1")
        rows = self._lines(session)
        self.assertEqual(len(rows), len(before) + 1, "一次持久提交")
        self.assertEqual(receipt["commitSeq"], rows[-1]["seq"])
        added = rows[-1]["changes"]
        self.assertEqual([change["id"].split(":")[0] for change in added],
                         ["branch", "branch", "current", "rewind"])
        record = session._journal.records
        self.assertEqual(record["branch:b1"]["frozen"], True)
        self.assertEqual(record["branch:b1"]["head"], "n4", "冻结不改写 head")
        new_id = receipt["branch"]["branchId"]
        self.assertEqual(record["branch:" + new_id],
                         {"branchId": new_id, "head": "n3", "baseHead": "n3",
                          "createdSeq": receipt["commitSeq"]},
                         "createdSeq is the creating commit, not the inherited head's seq")
        self.assertEqual(record["current"],
                         {"branchId": new_id, "head": "n3"})
        self.assertEqual(record["rewind:op1"]["expectedHead"],
                         {"branchId": "b1", "head": "n4"})

    async def test_rewind_prepares_a_starting_point_and_admits_nothing(self):
        session = self._forked()
        before = self._prefixes(session)
        session.rewind(operation_id="op1", point_id="pn2",
                       expected_head={"branchId": "b1", "head": "n4"})
        self.assertEqual(self._prefixes(session) - before, {"rewind"},
                         "不写 input/turn/message/request/attempt")
        self.assertEqual(self.protocol.calls, 0, "不派发模型")
        self.assertEqual(session._submissions, {}, "没有接纳任何输入")
        self.assertIsNone(session._input_record)
        self.assertEqual(_ids(session.safe_points()), _interactive_ids(
            session, "pn1", "pn2"),
                         "新分支只有自己路径上的点")

    async def test_the_same_operation_replays_its_receipt(self):
        session = self._forked()
        first = session.rewind(operation_id="op1", point_id="pn3",
                               expected_head={"branchId": "b1", "head": "n4"})
        committed = len(self._lines(session))
        again = session.rewind(operation_id="op1", point_id="pn3",
                               expected_head={"branchId": "b1", "head": "n4"})
        self.assertFalse(again["created"], "同参重试不再切换")
        self.assertEqual(again, {**first, "created": False})
        self.assertEqual(len(self._lines(session)), committed, "重试不新增提交")
        self.assertEqual(session._journal.records["current"], first["branch"])

    async def test_a_replayed_receipt_does_not_follow_later_switches(self):
        session = self._forked()
        first = session.rewind(operation_id="op1", point_id="pn3",
                               expected_head={"branchId": "b1", "head": "n4"})
        second = session.rewind(operation_id="op2", point_id="pn1",
                                expected_head=first["branch"])
        self.assertNotEqual(second["branch"]["branchId"], first["branch"]["branchId"])
        again = session.rewind(operation_id="op1", point_id="pn3",
                               expected_head={"branchId": "b1", "head": "n4"})
        self.assertEqual((again["branch"], again["created"]),
                         (first["branch"], False), "回执说的是原提交")
        self.assertEqual(session._journal.records["current"], second["branch"],
                         "不把 current 回退到 B")

    async def test_the_same_id_with_other_arguments_conflicts(self):
        session = self._forked()
        session.rewind(operation_id="op1", point_id="pn3",
                       expected_head={"branchId": "b1", "head": "n4"})
        committed = self._lines(session)
        for change in ({"point_id": "pn2"},
                       {"expected_head": {"branchId": "b1", "head": "n3"}}):
            with self.subTest(change=change):
                arguments = {"operation_id": "op1", "point_id": "pn3",
                             "expected_head": {"branchId": "b1", "head": "n4"},
                             **change}
                await self._assert_code("rewind-id-conflict", 409,
                                        session.rewind, **arguments)
        self.assertEqual(self._lines(session), committed, "冲突不写任何事实")

    async def test_two_operations_on_one_head_let_only_one_win(self):
        session = self._forked()
        original_branches = _branch_ids(session)
        calls = [{"operation_id": "op" + str(index), "point_id": "pn3",
                  "expected_head": {"branchId": "b1", "head": "n4"}}
                 for index in (1, 2)]

        async def attempt(**call):
            return session.rewind(**call)

        results = await asyncio.gather(*(attempt(**call) for call in calls),
                                       return_exceptions=True)
        codes = [result.code if isinstance(result, ServiceError) else "ok"
                 for result in results]
        self.assertEqual(sorted(codes), ["ok", "stale-branch"], "至多一个成功")
        records = session._journal.records
        new_branches = _branch_ids(session) - original_branches
        self.assertEqual(len(new_branches), 1, "只建一个分支")
        self.assertEqual(len([key for key in records if key.startswith("rewind:")]), 1)

    async def test_a_concurrent_retry_of_one_operation_commits_once(self):
        session = self._forked()
        original_branches = _branch_ids(session)
        call = {"operation_id": "op1", "point_id": "pn3",
                "expected_head": {"branchId": "b1", "head": "n4"}}

        async def attempt():
            return session.rewind(**call)

        results = await asyncio.gather(attempt(), attempt())
        self.assertEqual(results[0]["branch"], results[1]["branch"],
                         "同 id 同参是同一操作,两协程拿到同一分支")
        self.assertEqual(sorted(result["created"] for result in results),
                         [False, True], "恰一个首次、恰一个重放")
        records = session._journal.records
        self.assertEqual(len([key for key in records if key.startswith("rewind:")]), 1,
                         "幂等键持久:并发至多一个提交")
        self.assertEqual(len(_branch_ids(session) - original_branches), 1)

    async def test_a_frozen_branch_stays_readable_and_can_fork_again(self):
        session = self._forked()
        second = session.rewind(operation_id="op1", point_id="pn3",
                                expected_head={"branchId": "b1", "head": "n4"})
        self.assertEqual(_ids(session.safe_points(branch="b1")), _interactive_ids(
            session, "pn1", "pn2", "pn3", "pn4"),
                         "冻结分支仍可列点")
        third = session.rewind(operation_id="op2", point_id="pn2",
                              expected_head=second["branch"])
        self.assertEqual(third["branch"]["head"], "n2")
        records = session._journal.records
        self.assertEqual(records["branch:b1"]["frozen"], True, "A 保持冻结")
        self.assertEqual(records["branch:" + second["branch"]["branchId"]]["frozen"], True)
        self.assertNotIn("frozen", records["branch:" + third["branch"]["branchId"]])
        self.assertEqual(records["current"], third["branch"])

    async def test_the_a4_scenario_keeps_a4_out_of_b(self):
        session = self._forked()
        receipt = session.rewind(operation_id="op1", point_id="pn3",
                                 expected_head={"branchId": "b1", "head": "n4"})
        new_id = receipt["branch"]["branchId"]
        grow(session, branch_id=new_id, steps=1, prefix="b", base_node="n3")
        index = timeline.checked_timeline(session._journal.records)
        range_ = timeline.visible(index, new_id)
        seqs = {_node(session, node_id)["seq"] for node_id in range_["nodes"]}
        self.assertEqual(range_["nodes"], (_root_node_id(session), "n1", "n2", "n3", "b1"))
        self.assertNotIn("n4", range_["nodes"], "B 的链不含 A4")
        a4 = _node(session, "n4")["seq"]
        self.assertTrue(range_["baseSeq"] <= a4 <= range_["untilSeq"],
                        "连续窗口会把 A4 夹进来")
        self.assertNotIn(a4, seqs, "seq 集合排除 A4")
        self.assertEqual(_ids(session.safe_points()), _interactive_ids(
            session, "pn1", "pn2", "pn3", "pb1"),
                         "A4 的点不在 B 的路径上")
        self.assertEqual(_ids(session.safe_points(branch="b1")),
                         _interactive_ids(session, "pn1", "pn2", "pn3", "pn4"),
                         "A 的原路径仍完整可读")

    async def test_a_workflow_branch_uses_the_workflow_vocabulary(self):
        session = self._create(channel="flow")
        self.assertEqual(await workflow_timeline(session),
                         {"status": "completed", "output": {"done": True}})
        page = session.safe_points()
        self.assertEqual(len(page["items"]), 2)
        kinds = [item["kind"] for item in page["items"]]
        self.assertEqual(kinds, ["workflow-start", "workflow-checkpoint"])
        checkpoint = page["items"][-1]
        receipt = session.rewind(operation_id="op1", point_id=checkpoint["pointId"],
                                 expected_head=page["branch"])
        self.assertEqual((receipt["operationId"], receipt["pointId"]),
                         ("op1", checkpoint["pointId"]))
        self.assertEqual(receipt["from"], page["branch"])
        self.assertEqual(receipt["branch"]["head"], checkpoint["nodeId"])
        self.assertTrue(session._journal.records[
            "branch:" + page["branch"]["branchId"]]["frozen"])


# ----------------------------------------------------------- 忙时与收尾判定


class OpenWorkTests(TimelineCommandTestCase):
    """Every open source refuses the switch; closed facts and checks do not."""

    #: 七类未闭合来源各一条:记录形状与真实提交写下的相同,第三列是它抬高的计数。
    #: 模型 attempt 只由仍活着的输入拥有才在途,所以那一条带着它的归属输入。
    SOURCES = (
        ("未终结输入",
         {"input:r9": {"requestId": "r9", "status": "accepted", "content": "hi"}},
         {"unsettled_inputs": 1}),
        ("排队输入",
         {"input:r8": {"requestId": "r8", "status": "queued", "content": "hi"}},
         {"queued_inputs": 1}),
        ("未领取 steer",
         {"input:s": {"requestId": "s", "status": "queued", "delivery": "next-step", "branchId": "b1", "content": "later"}},
         {"queued_inputs": 1}),
        ("在途工具调用",
         {"call:x1": {"callRef": "x1", "status": "running", "turnId": "t1"}},
         {"unpaired_calls": 1}),
        ("在途模型调用",
         {"input:r7": {"requestId": "r7", "status": "accepted", "content": "hi"},
          "request:r7": {"requestRef": "r7", "origin": "interactive-turn",
                         "purpose": "answer", "model": "prov/text",
                         "owner": {"submissionId": "r7"}},
          "attempt:r7:1": {"requestRef": "r7", "number": 1,
                            "status": "pending"}},
         {"unsettled_inputs": 1, "unpaired_calls": 1}),
        ("未收尾 child",
         {"conversation:child:t1:k": {"status": "working"}},
         {"open_children": 1}),
        ("待提交辅助工作",
         {"inbox:m1": {"delivery": "pending", "messageId": "m1"}},
         {"pending_auxiliary": 1}),
        ("活动 loop 调度",
         {"loop": {"anchorAt": "2026-01-01T00:00:00+00:00", "intervalMs": 3600000,
                   "rounds": 1, "first": "loop-1", "active": "loop-1",
                   "nextAt": "2026-01-01T01:00:00+00:00"}},
         {"scheduled_rounds": 1}),
    )

    def _busy(self, records, **assembly):
        """One quiet interactive timeline plus one open source, as one session."""
        session = self._create(**assembly)
        linear(session)
        _append(session, [{"id": key, "value": value}
                          for key, value in records.items()])
        return session

    def _head(self, session):
        """The committed head, including admission/request/attempt batches."""
        return dict(session._journal.records["current"])

    async def test_each_open_source_refuses_the_switch(self):
        for name, records, _expected in self.SOURCES:
            with self.subTest(source=name):
                session = self._busy(records)
                committed = self._lines(session)
                await self._assert_code("rewind-busy", 409, session.rewind,
                                        operation_id="op1", point_id="pn3",
                                        expected_head=self._head(session))
                with self.assertRaises(ServiceError) as error:
                    await session.compact({"operationId": "compact", "expectedHead": self._head(session)})
                self.assertEqual((error.exception.code, error.exception.status), ("compaction-busy", 409))
                self.assertEqual(self._lines(session), committed, "忙时不写任何事实")
                self.assertEqual(_ids(session.safe_points()),
                                 _interactive_ids(session, "pn1", "pn2", "pn3", "pn4"),
                                 "当前忙不隐藏已持久化的点")
                self.assertEqual(session.safe_points()["branch"],
                                 {"branchId": "b1", "head": "n4"},
                                 "分支快照成立")
                await self.server.close()
                self.server = None

    async def test_open_work_counts_read_one_source_each(self):
        """Every open source is visible on its own, and nothing else moves.

        The in-flight model call is the one source that cannot stand alone: a
        pending attempt belongs to the input that dispatched it, and any input
        that is still live is itself unsettled — which is exactly why an
        orphan pending attempt (its input already settled) is not in flight.
        """
        counts = {"unsettled_inputs": 0, "queued_inputs": 0, "unpaired_calls": 0,
                  "open_children": 0, "pending_auxiliary": 0, "scheduled_rounds": 0,
                  "closing": False}
        session = self._create()
        self.assertEqual(branches.open_work(session), counts)
        for name, records, expected in self.SOURCES:
            with self.subTest(source=name):
                session = self._busy(records)
                raised = branches.open_work(session)
                self.assertEqual(raised, {**counts, **expected}, name)
                self.assertTrue(branches.has_open_work(raised))

    async def test_a_pending_attempt_is_in_flight_only_while_an_input_owns_it(self):
        """A stopped dispatch leaves a pending attempt as an orphan fact.

        Every attempt's terminal is written before its input's terminal, so a
        pending attempt under a settled input is a dispatch whose local closure
        is already saved. It must not keep the timeline busy forever: the
        contract has the caller stop first and rewind afterwards.
        """
        session = self._busy({
            "input:r1": {"requestId": "r1", "status": "completed", "content": "hi"},
            "request:r1": {"requestRef": "r1", "origin": "interactive-turn",
                           "purpose": "answer", "model": "prov/text",
                           "owner": {"submissionId": "r1"}},
            "attempt:r1:1": {"requestRef": "r1", "number": 1,
                              "status": "pending"},
        })
        self.assertEqual(branches.open_work(session)["unpaired_calls"], 0)
        receipt = session.rewind(operation_id="op1", point_id="pn4",
                                 expected_head=self._head(session))
        self.assertTrue(receipt["created"])

    async def test_closed_facts_do_not_keep_the_timeline_busy(self):
        session = self._busy({
            "input:r1": {"requestId": "r1", "status": "completed", "content": "hi"},
            "input:r2": {"requestId": "r2", "status": "discarded", "code": "failed",
                         "content": "hi"},
            "input:r3": {"requestId": "r3", "status": "cancelled", "content": "hi"},
            "request:r3": {"requestRef": "r3", "origin": "interactive-turn",
                           "purpose": "answer", "model": "prov/text",
                           "owner": {"submissionId": "r3"}},
            "call:x1": {"callRef": "x1", "status": "succeeded", "turnId": "t1"},
            "attempt:r3:1": {"requestRef": "r3", "number": 1,
                              "status": "failed"},
            "conversation:child:t1:k": {"status": "completed"},
            "inbox:m1": {"delivery": "consumed", "messageId": "m1"},
            "loop": {"anchorAt": "2026-01-01T00:00:00+00:00", "intervalMs": 3600000,
                     "rounds": 2, "first": "loop-1", "active": None,
                     "nextAt": "2026-01-01T02:00:00+00:00"},
        })
        self.assertEqual(_ids(session.safe_points()), _interactive_ids(
            session, "pn1", "pn2", "pn3", "pn4"))
        receipt = session.rewind(operation_id="op1", point_id="pn4",
                                 expected_head=self._head(session))
        self.assertTrue(receipt["created"])

    async def test_a_blocked_checkpoint_is_not_closure(self):
        def authorize(access):
            return None if access["action"] == "execute" else True

        session = self._create(authorize=authorize)
        saved_points = _ids(session.safe_points())
        saved_point_id = saved_points[-1]
        submission = await session.submit(request_id="r1", content="hi")
        self.assertEqual(await submission.wait(),
                         {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(session.view()["status"], "blocked", "查询仍可用")
        self.assertEqual(_ids(session.safe_points()), saved_points,
                         "blocked 不隐藏已持久点，也不新增安全点")
        await self._assert_code("rewind-busy", 409, session.rewind,
                                operation_id="op1", point_id=saved_point_id,
                                expected_head=self._head(session))

    async def test_real_in_flight_work_refuses_the_switch_until_it_settles(self):
        pending = PendingProtocol()
        server = self._server(protocol=pending)
        session = server.create_session(channel="chat", session_id=str(uuid4()),
                                       principal=PRINCIPAL)
        saved_points = _ids(session.safe_points())
        await session.submit(request_id="r1", content="hi")
        await asyncio.wait_for(pending.started.wait(), 1)
        committed = self._lines(session)
        await self._assert_code("rewind-busy", 409, session.rewind,
                                operation_id="op1", point_id=saved_points[-1],
                                expected_head=self._head(session))
        self.assertEqual(self._lines(session), committed, "忙时拒绝不写日志")
        self.assertEqual(_ids(session.safe_points()), saved_points,
                         "在途轮仍列旧点且不新增安全点")
        await session.cancel()
        # 取消终态归 turn;input 只保留它被纳入时的投递态。
        turn_key = "turn:" + session._journal.records["input:r1"]["turnId"]
        self.assertEqual(session._journal.records[turn_key]["status"], "cancelled")
        receipt = session.rewind(operation_id="op1", point_id=saved_points[-1],
                                 expected_head=self._head(session))
        self.assertTrue(receipt["created"], "收尾后可重新请求")

    async def test_a_closing_session_keeps_its_persisted_points(self):
        pending = PendingProtocol()
        server = self._server(protocol=pending)
        session = server.create_session(channel="chat", session_id=str(uuid4()),
                                       principal=PRINCIPAL)
        saved_points = _ids(session.safe_points())
        await session.submit(request_id="r1", content="hi")
        await asyncio.wait_for(pending.started.wait(), 1)
        saved_points = _ids(session.safe_points())
        until = session.safe_points()["untilCommit"]
        [attempt_key] = [key for key in session._journal.records
                         if key.startswith("attempt:")]
        original_attempt = dict(session._journal.records[attempt_key])
        input_before = dict(session._journal.records["input:r1"])
        turn_key = "turn:" + input_before["turnId"]
        turn_before = dict(session._journal.records[turn_key])
        points_before = {key for key in session._journal.records
                         if key.startswith("point:")}
        calls_before = pending.calls
        before_close = self._lines(session)
        closing = asyncio.create_task(session.close())
        await asyncio.sleep(0.01)
        self.assertEqual(_ids(session.safe_points()), saved_points,
                         "关闭期间保留已持久点")
        committed = self._lines(session)
        await self._assert_code("rewind-busy", 409, session.rewind,
                                operation_id="op1", point_id=saved_points[-1],
                                expected_head=self._head(session))
        self.assertEqual(self._lines(session), committed, "忙时拒绝不写日志")
        pending.release.set()
        await asyncio.wait_for(closing, 5)
        self.server = None
        closed = self._lines(session)
        self.assertEqual(len(closed), len(before_close) + 1,
                         "关闭产生一次原 attempt 结算提交")
        closing_row = closed[-1]
        self.assertEqual(closing_row["seq"], until + 1)
        changes = closing_row["changes"]
        by_prefix = {}
        for change in changes:
            by_prefix.setdefault(change["id"].split(":", 1)[0], []).append(change)
        self.assertEqual({prefix: len(rows) for prefix, rows in by_prefix.items()},
                         {"attempt": 1, "node": 1, "branch": 1, "current": 1})
        [attempt_change] = by_prefix["attempt"]
        self.assertEqual(attempt_change["id"], attempt_key)
        settled_attempt = attempt_change["value"]
        self.assertEqual(settled_attempt,
                         {**original_attempt, "status": "failed",
                          "error": {"code": "stop-unknown"},
                          "finishedAt": settled_attempt["finishedAt"]})
        for field in ("requestRef", "number", "startedAt", "usage", "finalFields"):
            if field in original_attempt:
                self.assertEqual(settled_attempt.get(field), original_attempt[field])
        [node_change] = by_prefix["node"]
        [branch_change] = by_prefix["branch"]
        [current_change] = by_prefix["current"]
        self.assertEqual(node_change["value"]["seq"], closing_row["seq"])
        self.assertEqual(branch_change["value"]["head"], node_change["value"]["nodeId"])
        self.assertEqual(branch_change["value"]["createdSeq"], 1)
        self.assertEqual(current_change["value"]["head"], node_change["value"]["nodeId"])
        self.assertEqual(current_change["value"]["branchId"],
                         branch_change["value"]["branchId"])
        self.assertEqual({key for key in session._journal.records
                          if key.startswith("point:")}, points_before,
                         "关闭结算不新增安全点")
        self.assertEqual(session._journal.records["input:r1"], input_before)
        self.assertEqual(session._journal.records[turn_key], turn_before)
        self.assertEqual(pending.calls, calls_before, "关闭结算不重新派发")
        self.assertEqual(_ids(session.safe_points()), saved_points)
        self.assertEqual(session.safe_points()["untilCommit"], until + 1)

    async def test_closing_alone_withholds_the_points(self):
        """Close is not a fold boundary even when every business fact is closed.

        The session below has one completed input and nothing else open, so the
        only thing that can withhold its points is the close itself. It holds
        the close open by delaying the settle it waits for, which is exactly the
        window a host sees between asking to close and getting it.
        """
        session = self._server().create_session(channel="chat",
                                               session_id=str(uuid4()),
                                               principal=PRINCIPAL)
        await (await session.submit(request_id="r1", content="hi")).wait()
        page = session.safe_points()
        self.assertEqual(len(page["items"]), 2)
        self.assertEqual(page["items"][0]["kind"], "interactive-start")
        self.assertEqual(page["items"][-1]["kind"], "interactive-turn")
        self.assertEqual(page["items"][-1]["nodeId"], page["branch"]["head"])
        self.assertEqual(branches.open_work(session)["closing"], False)
        release = asyncio.Event()

        async def held(_self, _timeout):
            await release.wait()
            return True

        with mock.patch.object(type(session._submissions["r1"]), "_join", held):
            closing = asyncio.create_task(session.close())
            await asyncio.sleep(0.01)
            self.assertEqual(branches.open_work(session)["closing"], True)
            self.assertEqual(_ids(session.safe_points()), _ids(page),
                             "单独 closing 不隐藏已有点或新增安全点")
            await self._assert_code("rewind-busy", 409, session.rewind,
                                    operation_id="op1",
                                    point_id=page["items"][-1]["pointId"],
                                    expected_head=self._head(session))
            release.set()
            await asyncio.wait_for(closing, 5)
        self.server = None


def _only(counts) -> str:
    """The one source key a single-source snapshot counted."""
    raised = [key for key, value in counts.items() if value and key != "closing"]
    return raised[0] if raised else ""


# --------------------------------------------------------- 参数与授权拒绝


class RewindArgumentTests(TimelineCommandTestCase):
    """The command's own refusals: expected head, point lookup, authorization."""

    def _session(self, authorize=None):
        session = self._create(authorize=authorize)
        linear(session)
        return session

    async def test_an_unknown_point_is_not_found(self):
        session = self._session()
        committed = self._lines(session)
        await self._assert_code("rewind-point-not-found", 404, session.rewind,
                                operation_id="op1", point_id="nope",
                                expected_head={"branchId": "b1", "head": "n4"})
        for value in ("", None, 1, {"pointId": "pn3"}):
            with self.subTest(point=value):
                await self._assert_code("invalid-input", 400, session.rewind,
                                        operation_id="op1", point_id=value,
                                        expected_head={"branchId": "b1", "head": "n4"})
        self.assertEqual(self._lines(session), committed)

    async def test_the_expected_head_is_compared_as_a_whole_pair(self):
        session = self._session()
        for value in ({}, {"branchId": "b1"}, {"branchId": "b1", "head": "n4",
                                               "extra": 1}, "b1"):
            with self.subTest(expected_head=value):
                await self._assert_code("invalid-input", 400, session.rewind,
                                        operation_id="op1", point_id="pn3",
                                        expected_head=value)
        for value, code in (({"branchId": "", "head": "n4"}, "invalid-branch-id"),
                            ({"branchId": 1, "head": "n4"}, "invalid-branch-id"),
                            ({"branchId": "b1", "head": ""}, "invalid-head"),
                            ({"branchId": "b1", "head": 1}, "invalid-head"),
                            ({"branchId": "nope", "head": "n4"}, "invalid-branch-id")):
            with self.subTest(expected_head=value):
                await self._assert_code(code, 400, session.rewind, operation_id="op1",
                                        point_id="pn3", expected_head=value)

    async def test_a_stale_head_or_branch_is_refused(self):
        session = self._session()
        for value in ({"branchId": "b1", "head": "n3"},
                      {"branchId": "b1", "head": "n1"}):
            with self.subTest(expected_head=value):
                await self._assert_code("stale-branch", 409, session.rewind,
                                        operation_id="op1", point_id="pn3",
                                        expected_head=value)
        receipt = session.rewind(operation_id="op1", point_id="pn3",
                                 expected_head={"branchId": "b1", "head": "n4"})
        await self._assert_code("stale-branch", 409, session.rewind,
                                operation_id="op2", point_id="pn3",
                                expected_head={"branchId": "b1", "head": "n4"})
        shared = {"branchId": receipt["branch"]["branchId"], "head": "n4"}
        await self._assert_code("stale-branch", 409, session.rewind,
                                operation_id="op3", point_id="pn3", expected_head=shared)

    async def test_a_shared_head_still_needs_the_whole_pair(self):
        session = self._session()
        receipt = session.rewind(operation_id="op1", point_id="pn4",
                                 expected_head={"branchId": "b1", "head": "n4"})
        self.assertEqual(receipt["branch"]["head"], "n4", "空分支与截点共享同一 head")
        with self.assertRaises(ServiceError) as raised:
            session.rewind(operation_id="op2", point_id="pn4",
                           expected_head={"branchId": "b1", "head": "n4"})
        self.assertEqual(raised.exception.code, "stale-branch",
                         "branchId 已变化,不能只比 head")
        self.assertEqual(session._journal.records["current"], receipt["branch"])

    async def test_a_bad_operation_id_is_rejected(self):
        session = self._session()
        for value in ("", " ", "op 1", "op/1", "a" * 129, 1, None, ["op1"]):
            with self.subTest(operation_id=value):
                await self._assert_code("invalid-request-id", 400, session.rewind,
                                        operation_id=value, point_id="pn3",
                                        expected_head={"branchId": "b1", "head": "n4"})

    async def test_rewind_checks_its_own_action(self):
        def deny(access):
            return access["action"] != "rewind"

        def unknown(access):
            return None if access["action"] == "rewind" else True

        for authorize, code, status in ((deny, "forbidden", 403),
                                        (unknown, "authorization-unavailable", 503)):
            with self.subTest(code=code):
                session = self._session(authorize=authorize)
                committed = self._lines(session)
                await self._assert_code(code, status, session.rewind,
                                        operation_id="op1", point_id="pn3",
                                        expected_head={"branchId": "b1", "head": "n4"})
                self.assertEqual(self._lines(session), committed, "拒绝不写事实")
                await self.server.close()
                self.server = None


# ------------------------------------------------------------- 写入中断


class RewindInterruptionTests(TimelineCommandTestCase):
    """A failed write publishes nothing; a complete one replays its receipt."""

    def _session(self):
        """Continue the real creation root, so reopening keeps its conversation.

        The created root batch owns the main conversation; a chain that starts
        at a detached node would lose it in the fixed branch snapshot and a
        reopen would report the session as damaged.
        """
        session = self._create()
        root = session._journal.records["current"]["head"]
        grow(session, branch_id="b1", steps=4, base_node=root)
        return session

    async def test_a_failed_write_publishes_no_switch(self):
        session = self._session()
        before = session._journal.records.copy()
        committed = self._lines(session)
        with mock.patch.object(session._journal, "append",
                               side_effect=ServiceError("storage-failed", 503)):
            await self._assert_code("storage-failed", 503, session.rewind,
                                    operation_id="op1", point_id="pn3",
                                    expected_head={"branchId": "b1", "head": "n4"})
        self.assertEqual(session._journal.records, before, "不出现半个事务")
        self.assertEqual(session._journal.records["current"],
                         {"branchId": "b1", "head": "n4"}, "当前标记仍是旧分支")
        self.assertNotIn("rewind:op1", session._journal.records)
        self.assertEqual(self._lines(session), committed, "文件没有新批次")
        receipt = session.rewind(operation_id="op1", point_id="pn3",
                                 expected_head={"branchId": "b1", "head": "n4"})
        self.assertTrue(receipt["created"], "重试仍是首次")

    async def test_a_lost_reply_replays_the_same_branch_after_reopen(self):
        session = self._session()
        first = session.rewind(operation_id="op1", point_id="pn3",
                               expected_head={"branchId": "b1", "head": "n4"})
        session_id = session.session_id
        await self.server.close()
        self.server = None
        reopened = self._server().create_session(channel="chat", session_id=session_id,
                                                principal=PRINCIPAL)
        retried = reopened.rewind(operation_id="op1", point_id="pn3",
                                  expected_head={"branchId": "b1", "head": "n4"})
        self.assertEqual((retried["branch"], retried["commitSeq"], retried["created"]),
                         (first["branch"], first["commitSeq"], False))
        records = reopened._journal.records
        self.assertEqual(records["current"], first["branch"], "重开得到同一新分支")
        self.assertEqual(records["branch:b1"]["frozen"], True)
        self.assertEqual(len([key for key in records if key.startswith("rewind:")]), 1)

    async def test_a_damaged_receipt_is_damage_not_a_replay(self):
        """A receipt is a committed fact, so a bad one is session damage."""
        session = self._session()
        first = session.rewind(operation_id="op1", point_id="pn3",
                               expected_head={"branchId": "b1", "head": "n4"})
        good = session._journal.records["rewind:op1"]
        broken = {
            "缺字段": {key: value for key, value in good.items() if key != "from"},
            "多余字段": {**good, "extra": 1},
            "commitSeq 非整数": {**good, "commitSeq": str(good["commitSeq"])},
            "from 形状坏": {**good, "from": "b1"},
            "branch 缺 head": {**good, "branch": {"branchId": "x"}},
            "operationId 错配": {**good, "operationId": "other"},
        }
        for name, record in broken.items():
            with self.subTest(damage=name):
                _append(session, [{"id": "rewind:op1", "value": record}])
                await self._assert_code("corrupt-session", 503, session.rewind,
                                        operation_id="op1", point_id="pn3",
                                        expected_head={"branchId": "b1", "head": "n4"})
                _append(session, [{"id": "rewind:op1", "value": good}])
                self.assertFalse(session.rewind(
                    operation_id="op1", point_id="pn3",
                    expected_head={"branchId": "b1", "head": "n4"})["created"],
                    "还原后的回执仍可重放")
        self.assertEqual(session._journal.records["current"], first["branch"])


if __name__ == "__main__":
    unittest.main()