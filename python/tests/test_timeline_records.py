"""Timeline record layer (F9-1): shapes, revisions, replay checks, index."""

import copy
import unittest

from solaris_agent import ServiceError
from solaris_agent.records import timeline


def _timeline() -> dict:
    """The design's A1..A4 / B4 example as replayed journal records.

    A runs n1..n4, B forks at n3 and continues with n5, so n4 and n5 share a
    prefix but belong to different branches. The ordinary conversation records
    beside them must be ignored by timeline validation.
    """
    return {
        "node:n1": {"nodeId": "n1", "parent": None, "seq": 1, "depth": 1},
        "node:n2": {"nodeId": "n2", "parent": "n1", "seq": 2, "depth": 2},
        "node:n3": {"nodeId": "n3", "parent": "n2", "seq": 3, "depth": 3},
        "node:n4": {"nodeId": "n4", "parent": "n3", "seq": 4, "depth": 4},
        "node:n5": {"nodeId": "n5", "parent": "n3", "seq": 5, "depth": 4},
        "branch:b1": {"branchId": "b1", "head": "n4", "baseHead": "n1",
                      "createdSeq": 1, "frozen": True},
        "branch:b2": {"branchId": "b2", "head": "n5", "baseHead": "n3",
                      "createdSeq": 5},
        "point:p1": {"pointId": "p1", "nodeId": "n1",
                     "kind": "interactive-start"},
        "point:p2": {"pointId": "p2", "nodeId": "n3",
                     "kind": "interactive-turn"},
        "current": {"branchId": "b2", "head": "n5"},
        "conversation:main": {"conversationId": "c1", "messageCount": 1,
                              "key": "conversation:main"},
        "message:c1:0": {"index": 0, "role": "system", "content": "prefix"},
    }


def _changed(records, key, **values):
    """One record replaced by a copy carrying different field values."""
    return {**records, key: {**records[key], **values}}


def _dropped(records, key, field):
    """One record replaced by a copy without one field."""
    value = {name: item for name, item in records[key].items() if name != field}
    return {**records, key: value}


def _without(records, key):
    """The records without one journal key."""
    return {name: value for name, value in records.items() if name != key}


def _single_node_depth(depth):
    """A one-node timeline, so the root relation stands on its own."""
    return {"node:n1": {"nodeId": "n1", "parent": None, "seq": 1,
                        "depth": depth},
            "branch:b1": {"branchId": "b1", "head": "n1", "baseHead": "n1",
                          "createdSeq": 1},
            "current": {"branchId": "b1", "head": "n1"}}


class _Case(unittest.TestCase):
    def _assert_corrupt(self, records) -> None:
        with self.assertRaises(ServiceError) as caught:
            timeline.checked_timeline(records)
        self.assertEqual((caught.exception.code, caught.exception.status),
                         ("corrupt-session", 503))


class TimelineShapeTest(_Case):
    def test_node_depth_follows_parent(self):
        root = timeline.new_node("n1", None, 1)
        child = timeline.new_node("n2", root, 2)
        self.assertEqual(root, {"nodeId": "n1", "parent": None, "seq": 1,
                                "depth": 1})
        self.assertEqual(child, {"nodeId": "n2", "parent": "n1", "seq": 2,
                                 "depth": 2})

    def test_node_rejects_a_parent_that_is_not_older(self):
        root = timeline.new_node("n1", None, 3)
        with self.assertRaises(ServiceError) as caught:
            timeline.new_node("n2", root, 3)
        self.assertEqual(caught.exception.code, "invalid-change")

    def test_node_rejects_a_non_positive_sequence(self):
        for seq in (0, -1, True, "1"):
            with self.subTest(seq=seq), self.assertRaises(ServiceError):
                timeline.new_node("n1", None, seq)

    def test_branch_and_current_records(self):
        branch = timeline.new_branch("b1", "n1", "n1", 1)
        self.assertEqual(branch, {"branchId": "b1", "head": "n1",
                                  "baseHead": "n1", "createdSeq": 1})
        moved = timeline.with_head(branch, "n2")
        self.assertEqual(moved["head"], "n2")
        self.assertEqual(branch["head"], "n1")
        self.assertEqual(timeline.new_current("b1", "n2"),
                         {"branchId": "b1", "head": "n2"})
        with self.assertRaises(ServiceError) as caught:
            timeline.new_branch("b1", "n1", "n1", 0)
        self.assertEqual(caught.exception.code, "invalid-change")

    def test_frozen_branch_takes_no_revision(self):
        branch = timeline.new_branch("b1", "n1", "n1", 1)
        frozen = timeline.freeze(branch)
        self.assertIs(frozen["frozen"], True)
        self.assertNotIn("frozen", branch)
        with self.assertRaises(ServiceError) as caught:
            timeline.with_head(frozen, "n2")
        self.assertEqual(caught.exception.code, "invalid-change")
        self.assertEqual(frozen["head"], "n1")

    def test_point_kinds_come_from_the_node_and_channel(self):
        self.assertEqual(timeline.point_kind("interactive", True),
                         "interactive-start")
        self.assertEqual(timeline.point_kind("interactive", False),
                         "interactive-turn")
        self.assertEqual(timeline.point_kind("workflow", True),
                         "workflow-start")
        self.assertEqual(timeline.point_kind("workflow", False),
                         "workflow-checkpoint")
        with self.assertRaises(ServiceError) as caught:
            timeline.point_kind("loop", True)
        self.assertEqual(caught.exception.code, "invalid-change")

    def test_point_record_rejects_an_unknown_kind(self):
        self.assertEqual(timeline.new_point("p1", "n1", "workflow-start"),
                         {"pointId": "p1", "nodeId": "n1",
                          "kind": "workflow-start"})
        with self.assertRaises(ServiceError) as caught:
            timeline.new_point("p1", "n1", "generation-start")
        self.assertEqual(caught.exception.code, "invalid-change")

    def test_safe_point_needs_a_settled_and_empty_commit(self):
        closed = timeline.safe_point("p1", "n1", "interactive-turn",
                                     settled=True)
        self.assertEqual(closed, {"pointId": "p1", "nodeId": "n1",
                                 "kind": "interactive-turn"})
        self.assertIsNone(timeline.safe_point("p1", "n1", "interactive-turn",
                                              settled=False))
        for fact in ("unpaired_calls", "queued_inputs", "open_children"):
            with self.subTest(fact=fact):
                point = timeline.safe_point("p1", "n1", "interactive-turn",
                                            settled=True, **{fact: 1})
                self.assertIsNone(point)


class TimelineIndexTest(_Case):
    def test_branch_chain_runs_root_first(self):
        index = timeline.checked_timeline(_timeline())
        self.assertEqual(timeline.chain(index, "n4"), ("n1", "n2", "n3", "n4"))
        self.assertEqual(timeline.chain(index, "n5"), ("n1", "n2", "n3", "n5"))

    def test_visible_range_is_the_branch_path(self):
        index = timeline.checked_timeline(_timeline())
        self.assertEqual(timeline.visible(index),
                         {"branchId": "b2", "head": "n5",
                          "nodes": ("n1", "n2", "n3", "n5"),
                          "baseSeq": 1, "untilSeq": 5})
        frozen = timeline.visible(index, branch_id="b1")
        self.assertEqual(frozen["nodes"], ("n1", "n2", "n3", "n4"))
        self.assertEqual(frozen["untilSeq"], 4)
        self.assertNotIn("n5", frozen["nodes"])

    def test_explicit_head_stays_on_the_branch(self):
        index = timeline.checked_timeline(_timeline())
        prefix = timeline.visible(index, branch_id="b2", head="n3")
        self.assertEqual(prefix["nodes"], ("n1", "n2", "n3"))
        self.assertEqual(prefix["untilSeq"], 3)
        self.assertIsNone(timeline.visible(index, branch_id="b2", head="n4"))
        self.assertIsNone(timeline.visible(index, branch_id="b1", head="n5"))

    def test_unknown_branch_or_head_does_not_resolve(self):
        index = timeline.checked_timeline(_timeline())
        self.assertIsNone(timeline.visible(index, branch_id="nope"))
        self.assertIsNone(timeline.visible(index, branch_id="b2", head="nope"))
        with self.assertRaises(ServiceError) as caught:
            timeline.chain(index, "nope")
        self.assertEqual(caught.exception.code, "corrupt-session")

    def test_index_carries_points_and_current(self):
        index = timeline.checked_timeline(_timeline())
        self.assertEqual(sorted(index["points"]), ["p1", "p2"])
        self.assertEqual(index["points"]["p2"]["nodeId"], "n3")
        self.assertEqual(index["current"], {"branchId": "b2", "head": "n5"})
        self.assertEqual(index["branches"]["b1"]["frozen"], True)

    def test_visible_returns_a_fresh_range(self):
        index = timeline.checked_timeline(_timeline())
        first = timeline.visible(index)
        first["nodes"] = ()
        self.assertEqual(timeline.visible(index)["nodes"],
                         ("n1", "n2", "n3", "n5"))


class TimelineLinearTest(_Case):
    def test_a_branchless_session_indexes_no_branch(self):
        index = timeline.checked_timeline({})
        self.assertEqual(index, {"nodes": {}, "branches": {}, "points": {},
                                 "current": None})

    def test_linear_sessions_keep_every_commit_visible(self):
        linear = {"conversation:main": {"conversationId": "c1",
                                        "messageCount": 1},
                  "message:c1:0": {"index": 0, "role": "system",
                                   "content": "prefix"}}
        index = timeline.checked_timeline(linear)
        self.assertEqual(timeline.visible(index),
                         {"branchId": None, "head": None, "nodes": (),
                          "baseSeq": 1, "untilSeq": None})
        self.assertIsNone(timeline.visible(index, branch_id="main"))


class TimelineReplayTest(_Case):
    def test_valid_records_index_and_rebuild_equal(self):
        records = _timeline()
        before = copy.deepcopy(records)
        first = timeline.checked_timeline(records)
        self.assertEqual(records, before)
        self.assertEqual(timeline.checked_timeline(_timeline()), first)

    def test_replay_order_does_not_matter(self):
        records = _timeline()
        reversed_records = dict(reversed(list(records.items())))
        self.assertEqual(timeline.checked_timeline(reversed_records),
                         timeline.checked_timeline(records))

    def test_index_keeps_the_batch_it_read(self):
        records = _timeline()
        index = timeline.checked_timeline(records)
        records["node:n5"] = {"nodeId": "n5", "parent": "n3", "seq": 9,
                              "depth": 4}
        self.assertEqual(index["nodes"]["n5"]["seq"], 5)

    def _assert_all_corrupt(self, cases) -> None:
        for name, mutate in cases.items():
            with self.subTest(name):
                self._assert_corrupt(mutate(_timeline()))

    def test_node_violations(self):
        self._assert_all_corrupt({
            "key": lambda items: {**items, "node:zz": items["node:n2"]},
            "missing": lambda items: _dropped(items, "node:n2", "depth"),
            "extra": lambda items: _changed(items, "node:n2", branchId="b1"),
            "parent": lambda items: _changed(items, "node:n2", parent="zz"),
            "old parent": lambda items: _changed(items, "node:n2", seq=1),
            "depth": lambda items: _changed(items, "node:n2", depth=3),
            "root depth": lambda items: _single_node_depth(2),
            "seq": lambda items: _changed(items, "node:n2", seq=0),
            "not dict": lambda items: {**items, "node:n2": []},
            "parent type": lambda items: _changed(items, "node:n1", parent=1),
        })

    def test_branch_violations(self):
        self._assert_all_corrupt({
            "key": lambda items: {**items, "branch:zz": items["branch:b2"]},
            "missing": lambda items: _dropped(items, "branch:b2", "baseHead"),
            "extra": lambda items: _changed(items, "branch:b2", seed="x"),
            "head": lambda items: _changed(items, "branch:b2", head="zz"),
            "base": lambda items: _changed(items, "branch:b2", baseHead="zz"),
            "created early": lambda items: _changed(items, "branch:b2",
                                                    createdSeq=2),
            "base off path": lambda items: _changed(items, "branch:b2",
                                                    baseHead="n4"),
            "frozen type": lambda items: _changed(items, "branch:b1",
                                                  frozen="yes"),
        })

    def test_point_violations(self):
        self._assert_all_corrupt({
            "key": lambda items: {**items, "point:zz": items["point:p2"]},
            "node": lambda items: _changed(items, "point:p2", nodeId="zz"),
            "kind": lambda items: _changed(items, "point:p2", kind="any"),
            "missing": lambda items: _dropped(items, "point:p2", "kind"),
        })

    def test_current_violations(self):
        self._assert_all_corrupt({
            "missing": lambda items: _without(items, "current"),
            "branch": lambda items: _changed(items, "current", branchId="zz"),
            "head": lambda items: _changed(items, "current", head="n4"),
            "frozen": lambda items: _changed(items, "current", branchId="b1",
                                             head="n4"),
            "missing field": lambda items: _dropped(items, "current", "head"),
            "only current": lambda items: {"current": {"branchId": "b1",
                                                       "head": "n1"}},
        })

    def test_records_must_be_a_mapping(self):
        self._assert_corrupt([])
