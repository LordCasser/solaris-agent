"""Safe-point items keep the branch that created each node, and that node's seq.

`page.branch` stays the branch the query selected. `requestId` is not part of
this derivation.
"""

import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from .fakes import PRINCIPAL, FakeProtocol, make_interactive_server


def _ids(page) -> list:
    return [item["pointId"] for item in page["items"]]


class SafePointFieldTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-point-fields-")
        self.data_dir = Path(self._temp.name)
        self.protocol = FakeProtocol(text="answer")
        self.server = make_interactive_server(self.data_dir, self.protocol)

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _create(self, session_id=None):
        return self.server.create_session(
            channel="chat", session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    async def _turn(self, session, request_id):
        submission = await session.submit(request_id=request_id, content=request_id)
        await submission.wait()

    def _seq(self, session, node_id) -> int:
        return session._journal.records["node:" + node_id]["seq"]

    async def test_one_branch_stamps_each_node_seq_not_the_page_bound(self):
        session = self._create()
        await self._turn(session, "t1")
        await self._turn(session, "t2")
        session._journal.append([{"id": "note:tail", "value": {"ok": True}}])
        page = session.safe_points()
        branch_id = page["branch"]["branchId"]
        self.assertGreaterEqual(len(page["items"]), 3)
        seqs = []
        for item in page["items"]:
            seq = self._seq(session, item["nodeId"])
            self.assertEqual(item["commitSeq"], seq)
            self.assertNotEqual(item["commitSeq"], page["untilCommit"])
            self.assertEqual(item["branchId"], branch_id)
            self.assertNotIn("requestId", item)
            seqs.append(seq)
        self.assertEqual(len(set(seqs)), len(seqs))
        self.assertNotEqual(seqs[0], seqs[-1])

    async def test_a_fork_keeps_the_branch_that_created_each_point(self):
        session = self._create()
        await self._turn(session, "t1")
        await self._turn(session, "t2")
        await self._turn(session, "t3")
        before = session.safe_points()
        self.assertGreaterEqual(len(before["items"]), 4)
        fork_point = before["items"][-2]
        later = before["items"][-1]
        ancestors = before["items"][:-1]
        branch_a = before["branch"]["branchId"]
        receipt = session.rewind(
            operation_id="fork-a3", point_id=fork_point["pointId"],
            expected_head=dict(before["branch"]))
        branch_b = receipt["branch"]["branchId"]
        self.assertNotEqual(branch_b, branch_a)
        await self._turn(session, "on-b")
        page = session.safe_points(branch=branch_b)
        self.assertEqual(page["branch"]["branchId"], branch_b)
        self.assertEqual(_ids(page)[:-1], [item["pointId"] for item in ancestors])
        self.assertNotIn(later["pointId"], _ids(page))
        for item in page["items"][:-1]:
            self.assertEqual(item["branchId"], branch_a)
            self.assertEqual(item["commitSeq"], self._seq(session, item["nodeId"]))
            self.assertNotEqual(item["branchId"], page["branch"]["branchId"])
        fork_item = next(item for item in page["items"]
                         if item["pointId"] == fork_point["pointId"])
        self.assertEqual(fork_item["branchId"], branch_a)
        new = page["items"][-1]
        self.assertEqual(new["branchId"], branch_b)
        self.assertEqual(new["commitSeq"], self._seq(session, new["nodeId"]))
        self.assertNotEqual(new["commitSeq"], fork_item["commitSeq"])
        self.assertGreater(
            session._journal.records["branch:" + branch_b]["createdSeq"],
            fork_item["commitSeq"])

    async def test_later_pages_and_a_cold_open_keep_each_point(self):
        session = self._create()
        await self._turn(session, "t1")
        await self._turn(session, "t2")
        await self._turn(session, "t3")
        full = session.safe_points()
        self.assertGreaterEqual(len(full["items"]), 4)
        for item in full["items"]:
            self.assertEqual(item["commitSeq"], self._seq(session, item["nodeId"]))
        self.assertNotEqual(full["items"][0]["commitSeq"],
                            full["items"][1]["commitSeq"])
        first = session.safe_points(limit=2)
        second = session.safe_points(cursor=first["cursor"], limit=2)
        self.assertEqual(first["items"], full["items"][:2])
        self.assertEqual(second["items"], full["items"][2:4])
        self.assertEqual(second["branch"], first["branch"])
        self.assertEqual(second["untilCommit"], first["untilCommit"])
        walked = []
        cursor = None
        while True:
            page = (session.safe_points(limit=2) if cursor is None else
                    session.safe_points(cursor=cursor, limit=2))
            walked.extend(_ids(page))
            cursor = page["cursor"]
            if cursor is None:
                break
        self.assertEqual(walked, _ids(full))

        receipt = session.rewind(
            operation_id="page-fork", point_id=full["items"][0]["pointId"],
            expected_head=dict(full["branch"]))
        await self._turn(session, "after-page")
        self.assertGreater(session._journal.seq, first["untilCommit"])
        self.assertNotEqual(session.view()["branch"]["branchId"],
                            first["branch"]["branchId"])
        self.assertNotEqual(receipt["branch"]["branchId"],
                            first["branch"]["branchId"])
        again = session.safe_points(cursor=first["cursor"], limit=2)
        self.assertEqual(again["items"], second["items"])
        self.assertEqual(again["branch"], first["branch"])
        self.assertEqual(again["untilCommit"], first["untilCommit"])
        self.assertEqual(
            [(item["branchId"], item["commitSeq"]) for item in again["items"]],
            [(item["branchId"], item["commitSeq"]) for item in second["items"]])

        session_id = session.session_id
        await self.server.close()
        self.server = None
        self.protocol = FakeProtocol(text="answer")
        self.server = make_interactive_server(self.data_dir, self.protocol)
        reopened = self._create(session_id)
        cold = reopened.safe_points(cursor=first["cursor"], limit=2)
        self.assertEqual(cold, again)
