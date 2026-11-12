"""Safe-point pages remain bound to committed path snapshots."""

import base64
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ServiceError

from .fakes import FakeProtocol, PRINCIPAL, make_interactive_server


def _ids(page) -> list[str]:
    return [item["pointId"] for item in page["items"]]


def _at_position(cursor: str, position: int) -> str:
    """Move an unsigned cursor to a valid position beyond its snapshot."""
    data = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
    binding = json.loads(data)
    binding["nextPosition"] = position
    encoded = json.dumps(binding, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(encoded).rstrip(b"=").decode("ascii")


class SafePointPageTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-safe-points-")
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

    async def _assert_code(self, code, call, **kwargs):
        with self.assertRaises(ServiceError) as raised:
            call(**kwargs)
        self.assertEqual(raised.exception.code, code)
        self.assertEqual(raised.exception.status, 400)

    async def test_cursor_keeps_its_snapshot_after_turn_rewind_and_reopen(self):
        session = self._create()
        await (await session.submit(request_id="r1", content="first")).wait()
        await (await session.submit(request_id="r2", content="second")).wait()
        original = session.safe_points()
        first = session.safe_points(limit=1)
        self.assertEqual(first["items"], original["items"][:1])
        cursor = first["cursor"]
        self.assertIsInstance(cursor, str)

        await (await session.submit(request_id="r3", content="later")).wait()
        expected_head = dict(session._journal.records["current"])
        receipt = session.rewind(operation_id="page-rewind",
                                 point_id=first["items"][0]["pointId"],
                                 expected_head=expected_head)
        self.assertEqual(receipt["branch"]["head"],
                         first["items"][0]["nodeId"])
        self.assertEqual(_ids(session.safe_points()), _ids(original)[:1],
                         "current branch 已回退到起点")

        page = session.safe_points(cursor=cursor, limit=1)
        self.assertEqual(page["items"], original["items"][1:2])
        self.assertEqual(page["branch"], original["branch"])
        self.assertEqual(page["untilCommit"], original["untilCommit"])
        self.assertIsInstance(page["cursor"], str)

        session_id = session.session_id
        await self.server.close()
        self.server = None
        self.protocol = FakeProtocol(text="answer")
        self.server = make_interactive_server(self.data_dir, self.protocol)
        reopened = self._create(session_id)
        self.assertEqual(reopened.safe_points(cursor=cursor, limit=1), page,
                         "冷开仍按原 branch/head/untilCommit 续页")

    async def test_cursor_binding_limit_and_exhaustion(self):
        session = self._create()
        await (await session.submit(request_id="r1", content="first")).wait()
        first = session.safe_points(limit=1)
        cursor = first["cursor"]
        self.assertIsInstance(cursor, str)

        other = self._create()
        await self._assert_code("invalid-cursor", other.safe_points,
                                cursor=cursor)
        await self._assert_code("invalid-cursor", session.messages,
                                cursor=cursor)
        other_branch = first["branch"]["branchId"] + "-other"
        await self._assert_code("invalid-cursor", session.safe_points,
                                cursor=cursor, branch=other_branch)
        await self._assert_code("invalid-input", session.safe_points,
                                cursor=cursor, limit=0)

        last = session.safe_points(cursor=cursor, limit=200)
        self.assertEqual(_ids(last), _ids(session.safe_points())[1:])
        self.assertIsNone(last["cursor"], "最后一页不再提供续页游标")
        exhausted = session.safe_points(
            cursor=_at_position(cursor, len(session.safe_points()["items"]) + 1))
        self.assertEqual((_ids(exhausted), exhausted["cursor"]), ([], None))


if __name__ == "__main__":
    unittest.main()
