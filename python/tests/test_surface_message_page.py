"""Public message paging (F11-1 close-out): `history_page` over one snapshot.

Every case builds journal records by hand and calls the projection directly:
the layer under test is pure, so no session, journal or authorization takes
part. Record shapes follow the conversation layer — `conversation:main` carries
its own journal key and physical count, and each message is stored under
`message:<conversationId>:<index>` with that index inside its value.

The session-layer behaviour a generation or workflow session refuses with
`unsupported-capability` stays covered by the end-to-end suites
(`test_interactive.py`, `test_workflow.py`); here the same request shape is
checked against the snapshot, which has no main conversation to read.
"""

import copy
import json
import unittest

from solaris_agent import ServiceError
from solaris_agent.core.conversation import message_key
from solaris_agent.core.surface import views

MAIN_ID = "c-main"
MAIN_KEY = "conversation:main"
BLOB = "y" * 9000
MARKER = json.dumps({"argumentsRef": "a" * 64, "bytes": 9000},
                    ensure_ascii=False, separators=(",", ":"))
BOUNDED = "model view of the result\n[truncated; artifactRef=" + "b" * 64 + "]"


def message(index, role, content, **fields) -> dict:
    """One physically ordered message record."""
    return {"index": index, "role": role, "content": content, **fields}


def public_flow() -> list:
    """Prefix at index 0, then one tool turn and one plain answer turn."""
    return [
        message(0, "system", "guard fence plus declared instructions"),
        message(1, "user", "question-1", turnId="t1"),
        message(2, "assistant", "", turnId="t1",
                toolCalls=[{"callRef": "c1", "id": "call_1", "name": "echo",
                            "arguments": MARKER}]),
        message(3, "tool", BOUNDED, turnId="t1", callRef="c1", callId="call_1",
                name="echo", isError=False),
        message(4, "user", "question-2", turnId="t2"),
        message(5, "assistant", "answer-2", turnId="t2"),
    ]


def snapshot(messages, extra=None) -> dict:
    """One fixed journal snapshot of the main conversation and its history."""
    records = {MAIN_KEY: {"conversationId": MAIN_ID, "messageCount": len(messages),
                          "key": MAIN_KEY}}
    for row in messages:
        records[message_key(MAIN_ID, row["index"])] = row
    records.update(extra or {})
    return records


def flow_records(extra=None) -> dict:
    """The snapshot of a session with two settled turns."""
    return snapshot(public_flow(), extra)


def fill(messages, last_index) -> list:
    """Extend one flow with plain user messages up to `last_index`."""
    return messages + [message(index, "user", "q", turnId="t")
                       for index in range(messages[-1]["index"] + 1, last_index + 1)]


class HistoryPageTests(unittest.TestCase):
    """`history_page` and the physical paging rules it shares with `message_page`."""

    def assert_code(self, code, status, call) -> None:
        """Assert one call fails with the public code and status."""
        with self.assertRaises(ServiceError) as caught:
            call()
        self.assertEqual((caught.exception.code, caught.exception.status),
                         (code, status))

    def page(self, records, **options) -> dict:
        return views.history_page(records, **options)

    def indexes(self, records, **options) -> list:
        return [row["index"] for row in self.page(records, **options)["messages"]]

    # ---- the public flow ------------------------------------------------------

    def test_the_physical_prefix_never_rides_along(self) -> None:
        page = self.page(flow_records())
        self.assertEqual([row["index"] for row in page["messages"]], [1, 2, 3, 4, 5])
        self.assertEqual(set(page), {"messages", "nextCursor"})
        self.assertNotIn("system", [row["role"] for row in page["messages"]])
        self.assertIsNone(page["nextCursor"])

    def test_position_zero_is_private_whatever_role_it_names(self) -> None:
        """The prefix is excluded by its physical position, not only by its role."""
        rows = [message(0, "user", "written at the prefix position", turnId="t0"),
                message(1, "assistant", "answer", turnId="t0")]
        records = snapshot(rows)
        self.assertEqual(self.indexes(records), [1])
        self.assertEqual(self.indexes(records, cursor=0), [1])

    def test_only_the_three_public_roles_widen_the_page(self) -> None:
        """A record outside that vocabulary is not published by a later read."""
        records = snapshot(public_flow() + [
            message(6, "system", "an internal entry at a public position", turnId="t2"),
            message(7, "user", "question-3", turnId="t3")])
        page = self.page(records)
        self.assertEqual([row["index"] for row in page["messages"]], [1, 2, 3, 4, 5, 7])
        self.assertNotIn("internal entry", json.dumps(page))

    def test_items_keep_their_public_identity_and_order(self) -> None:
        rows = self.page(flow_records())["messages"]
        self.assertEqual([row["index"] for row in rows], sorted(row["index"]
                                                                for row in rows))
        first = next(row for row in rows if row["index"] == 1)
        self.assertEqual((first["turnId"], first["content"]), ("t1", "question-1"))

    def test_cursor_continues_the_full_stream(self) -> None:
        """Pages read through the whole flow with no gap and no overlap."""
        rows = []
        page = self.page(flow_records(), limit=2)
        while True:
            rows.extend(page["messages"])
            if page["nextCursor"] is None:
                break
            page = self.page(flow_records(), cursor=page["nextCursor"], limit=2)
        self.assertEqual([row["index"] for row in rows], [1, 2, 3, 4, 5])
        whole = [row["content"] for row in self.page(flow_records())["messages"]]
        self.assertEqual([row["content"] for row in rows], whole)

    def test_a_cursor_at_or_past_the_end_reads_an_empty_page(self) -> None:
        records = flow_records()
        self.assertEqual(self.indexes(records, cursor=5), [5])
        for cursor in (6, 99):
            with self.subTest(cursor=cursor):
                self.assertEqual(self.page(records, cursor=cursor),
                                 {"messages": [], "nextCursor": None})

    def test_a_cursor_naming_an_interior_index_starts_there(self) -> None:
        self.assertEqual(self.indexes(flow_records(), cursor=3), [3, 4, 5])
        self.assertEqual(self.indexes(flow_records(), cursor=0), [1, 2, 3, 4, 5])

    # ---- bounds ---------------------------------------------------------------

    def test_limit_defaults_to_fifty_and_pages_continue(self) -> None:
        records = snapshot(fill(public_flow(), 60))
        page = self.page(records)
        self.assertEqual(views.DEFAULT_LIMIT, 50)
        self.assertEqual([row["index"] for row in page["messages"]],
                         list(range(1, views.DEFAULT_LIMIT + 1)))
        self.assertEqual(page["nextCursor"], views.DEFAULT_LIMIT + 1)
        rest = self.page(records, cursor=page["nextCursor"])
        self.assertEqual([row["index"] for row in rest["messages"]],
                         list(range(views.DEFAULT_LIMIT + 1, 61)))
        self.assertIsNone(rest["nextCursor"])

    def test_the_declared_maximum_is_accepted(self) -> None:
        self.assertEqual(views.MAX_LIMIT, 200)
        self.assertIsNone(self.page(flow_records(), limit=views.MAX_LIMIT)["nextCursor"])
        records = snapshot(fill(public_flow(), 209))
        page = self.page(records, limit=views.MAX_LIMIT)
        self.assertEqual(len(page["messages"]), views.MAX_LIMIT)
        self.assertEqual(page["nextCursor"], views.MAX_LIMIT + 1)

    def test_an_out_of_range_limit_is_refused(self) -> None:
        for limit in (0, -1, views.MAX_LIMIT + 1, "50", 50.0, None, True):
            with self.subTest(limit=limit):
                self.assert_code("invalid-input", 400,
                                 lambda limit=limit: self.page(flow_records(),
                                                               limit=limit))

    def test_an_unusable_request_is_refused_before_the_snapshot_is_read(self) -> None:
        """A bad bound is the caller's error even on a damaged or empty snapshot."""
        for records in ({}, None):
            with self.subTest(records=records):
                self.assert_code("invalid-input", 400,
                                 lambda records=records: self.page(records, limit=0))

    def test_an_out_of_range_cursor_is_refused(self) -> None:
        for cursor in (-1, -100, "1", 1.0, False):
            with self.subTest(cursor=cursor):
                self.assert_code("invalid-input", 400,
                                 lambda cursor=cursor: self.page(flow_records(),
                                                                 cursor=cursor))

    def test_the_list_layer_shares_the_same_bounds(self) -> None:
        """`message_page` is the paging rule, so both entries refuse alike."""
        history = public_flow()
        self.assert_code("invalid-input", 400,
                         lambda: views.message_page(history, 0, views.MAX_LIMIT + 1))
        self.assert_code("invalid-input", 400,
                         lambda: views.message_page(history, -1, 50))

    # ---- bounded tool facts ---------------------------------------------------

    def test_a_tool_receipt_carries_the_bounded_text_not_the_evidence(self) -> None:
        records = flow_records({"call:c1": {
            "callRef": "c1", "name": "echo", "status": "succeeded",
            "evidence": {"value": {"blob": BLOB}}}})
        page = self.page(records)
        receipt = next(row for row in page["messages"] if row["role"] == "tool")
        self.assertEqual(receipt["content"], BOUNDED)
        self.assertEqual((receipt["name"], receipt["isError"]), ("echo", False))
        self.assertNotIn(BLOB, json.dumps(page))

    def test_an_assistant_tool_call_keeps_its_reference_form(self) -> None:
        records = flow_records({"attempt:q1": {
            "requestRef": "q1", "number": 1, "status": "succeeded",
            "toolCalls": [{"id": "call_1", "arguments": BLOB}]}})
        assistant = next(row for row in self.page(records)["messages"]
                         if row["index"] == 2)
        self.assertEqual(assistant["toolCalls"][0]["arguments"], MARKER)
        self.assertNotIn(BLOB, json.dumps(assistant))

    def test_a_child_conversation_stays_off_the_main_page(self) -> None:
        child = {"conversationId": "c-child", "messageCount": 2,
                 "key": "conversation:child:t1:k"}
        records = flow_records({
            "conversation:child:t1:k": child,
            message_key("c-child", 0): message(0, "system", "child prefix"),
            message_key("c-child", 1): message(1, "user", "child material"),
        })
        self.assertEqual(self.indexes(records), [1, 2, 3, 4, 5])
        self.assertNotIn("child material", json.dumps(self.page(records)))

    # ---- purity and damaged snapshots ----------------------------------------

    def test_reading_a_page_leaves_the_snapshot_untouched(self) -> None:
        records = flow_records({"session": {"sessionId": "s1", "channel": "ch"}})
        before = copy.deepcopy(records)
        rows = self.page(records)["messages"]
        self.assertEqual(records, before)
        for row in rows:
            row["content"] = "rewritten"
            row.setdefault("toolCalls", []).append({"callRef": "x"})
        self.assertEqual(records, before)

    def test_two_reads_of_one_snapshot_agree(self) -> None:
        records = flow_records()
        self.assertEqual(self.page(records, limit=2),
                         self.page(records, limit=2))

    def test_a_snapshot_without_a_main_conversation_is_damaged(self) -> None:
        """A generation session never reaches here; a bare snapshot is corrupt."""
        for records in ({}, None, {MAIN_KEY: "not-a-record"}):
            with self.subTest(records=records):
                self.assert_code("corrupt-session", 503,
                                 lambda records=records: self.page(records))

    def test_a_history_that_does_not_match_its_record_is_damaged(self) -> None:
        rows = public_flow()
        longer = snapshot(rows, {MAIN_KEY: {"conversationId": MAIN_ID,
                                            "messageCount": len(rows) + 1,
                                            "key": MAIN_KEY}})
        self.assert_code("corrupt-session", 503, lambda: self.page(longer))
        missing_count = snapshot(rows, {MAIN_KEY: {"conversationId": MAIN_ID,
                                                  "key": MAIN_KEY}})
        self.assert_code("corrupt-session", 503, lambda: self.page(missing_count))
        moved = snapshot(rows)
        moved[message_key(MAIN_ID, 2)] = message(3, "assistant", "wrong index")
        self.assert_code("corrupt-session", 503, lambda: self.page(moved))


if __name__ == "__main__":
    unittest.main()
