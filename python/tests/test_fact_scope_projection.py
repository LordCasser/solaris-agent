"""Pure F11 facts: original input scopes, paired outcomes and bounded values."""

import copy
import hashlib
import json
import unittest
from unittest.mock import patch

from solaris_agent import ServiceError
from solaris_agent.core.surface.facts import tool_facts

MAIN = "conversation:main"
ROOT = "conversation:investigation:r:opaque"
CHILD = "conversation:child:t:kid"


def base(kind="interactive"):
    records = {"session": {"sessionId": "s", "channel": "ch", "kind": kind},
               "input:r": {"requestId": "r", "status": "accepted"}}
    if kind == "interactive":
        records["input:r"]["turnId"] = "t"
        add_conversation(records, MAIN, "main", "t", main=True)
    else:
        add_conversation(records, ROOT, "root", "t")
    return records


def add_conversation(records, key, cid, tid, rid="r", *, parent=None,
                     main=False):
    records["turn:" + tid] = {"turnId": tid, "requestId": rid,
                              "status": "running"}
    records[key] = {"key": key, "conversationId": cid}
    if not main:
        records[key]["turnId"] = tid
    if parent is not None:
        records[key]["parent"] = parent
    records["request:q-" + tid] = {
        "owner": {"submissionId": rid, "turnId": tid,
                  "conversationKey": key}}


def add_call(records, ref, tid="t", *, status="succeeded", paired=False,
             cid=None, **extra):
    records["call:" + ref] = {
        "callRef": ref, "turnId": tid, "requestId":
        records["turn:" + tid]["requestId"], "name": "look", "status": status,
        **extra}
    if paired:
        if cid is None:
            cid = "main" if records["session"]["kind"] == "interactive" else "root"
        indexes = [value["index"] for key, value in records.items()
                   if key.startswith("message:" + cid + ":")]
        index = max(indexes, default=0) + 1
        records[f"message:{cid}:{index}"] = {
            "index": index, "role": "assistant", "turnId": tid,
            "toolCalls": [{"callRef": ref, "id": "provider-" + ref,
                           "name": "look", "arguments": "unparsed"}]}
        records[f"message:{cid}:{index + 1}"] = {
            "index": index + 1, "role": "tool", "turnId": tid,
            "callRef": ref, "callId": "provider-" + ref, "name": "look",
            "isError": False}


def scope(rid="r", cid="main", root=None):
    return {"requestId": rid, **({"investigationRef": root} if root is not None
                                else {"conversationId": cid})}


class FactScopeTests(unittest.TestCase):
    def page(self, records, selected=None, **query):
        return tool_facts(records, 17, scope=selected or scope(), **query)

    def error(self, records, selected, code="investigation-forbidden", status=403,
              **query):
        with self.assertRaises(ServiceError) as caught:
            tool_facts(records, 17, scope=selected, **query)
        self.assertEqual((caught.exception.code, caught.exception.status),
                         (code, status))

    def test_investigation_is_a_real_filter_not_a_label(self):
        records = base("workflow")
        sibling = ROOT + "sibling"
        add_conversation(records, sibling, "sibling", "sibling-turn")
        add_call(records, "root-call")
        add_call(records, "sibling-call", "sibling-turn")
        page = self.page(records, scope(root=ROOT))
        self.assertEqual([item["callRef"] for item in page["items"]], ["root-call"])
        self.assertEqual(page["items"][0]["investigationRef"], ROOT)

    def test_recovery_keeps_the_original_conversation_id(self):
        records = base("workflow")
        add_call(records, "old", paired=True)
        add_conversation(records, ROOT, "new-root", "new-turn")
        add_call(records, "new", "new-turn", cid="new-root", paired=True)
        items = {item["callRef"]: item for item in
                 self.page(records, scope(root=ROOT))["items"]}
        self.assertEqual((items["old"]["conversationId"],
                          items["new"]["conversationId"]), ("root", "new-root"))

    def test_evidence_cannot_make_an_unpaired_success_completed(self):
        records = base()
        add_call(records, "unpaired", evidence={"value": {"answer": 42}})
        self.assertEqual(self.page(records)["items"][0]["status"], "unknown")

    def test_main_uses_the_requested_old_turn_and_shared_input_tree(self):
        records = base()
        add_call(records, "old-main")
        records["input:steer"] = {"requestId": "steer", "status": "accepted",
                                   "turnId": "t"}
        records["input:later"] = {"requestId": "later", "status": "accepted",
                                   "turnId": "later-turn"}
        add_conversation(records, MAIN, "main", "later-turn", "later", main=True)
        add_call(records, "later-main", "later-turn")
        parent = {"conversationKey": MAIN, "conversationId": "main", "turnId": "t"}
        add_conversation(records, CHILD, "child", "child-turn", parent=parent)
        add_call(records, "child-call", "child-turn", paired=True, cid="child")
        old = self.page(records)
        self.assertEqual([item["callRef"] for item in old["items"]], ["old-main"])
        self.assertEqual(old, self.page(records, scope("steer")))
        child = self.page(records, scope("steer", "child"))["items"][0]
        self.assertEqual((child["callRef"], child["turnId"], child["conversationId"]),
                         ("child-call", "child-turn", "child"))
        self.assertNotIn("investigationRef", child)
        self.error(records, scope("later", "child"))

    def test_unbound_input_and_wrong_kind_never_manufacture_a_conversation(self):
        records = base()
        for status in ("queued", "discarded"):
            records["input:unbound"] = {"requestId": "unbound", "status": status}
            self.error(records, scope("unbound"))
        self.error(records, scope("missing"))
        self.error(records, scope(root=ROOT))
        self.error(records, scope(cid=MAIN))
        workflow = base("workflow")
        self.error(workflow, scope(cid="root"))
        generation = base("generation")
        self.error(generation, scope(root=ROOT))

    def test_program_root_contains_only_its_frozen_descendants(self):
        records = base("workflow")
        add_call(records, "root")
        parent = {"conversationKey": ROOT, "conversationId": "root", "turnId": "t"}
        add_conversation(records, CHILD, "child", "child-turn", parent=parent)
        add_call(records, "child", "child-turn")
        grandchild = CHILD + ":grandchild"
        add_conversation(records, grandchild, "grandchild", "grandchild-turn",
                         parent={"conversationKey": CHILD, "conversationId": "child",
                                 "turnId": "child-turn"})
        add_call(records, "grandchild", "grandchild-turn")
        sibling = ROOT + ":sibling"
        add_conversation(records, sibling, "sibling", "sibling-turn")
        add_call(records, "sibling", "sibling-turn")
        items = self.page(records, scope(root=ROOT))["items"]
        self.assertEqual({x["callRef"] for x in items}, {"root", "child", "grandchild"})
        self.assertEqual({x["conversationId"] for x in items}, {"root", "child", "grandchild"})
        self.assertTrue(all(x["investigationRef"] == ROOT for x in items))
        for alias in ("opaque", "root", "child", CHILD, MAIN, ROOT + ":missing"):
            self.error(records, scope(root=alias))
        records["input:other"] = {"requestId": "other", "status": "accepted"}
        self.error(records, scope("other", root=ROOT))

    def test_loop_same_local_names_are_isolated_by_original_root_and_input(self):
        records = base("loop")
        records[ROOT]["name"] = "same"
        add_call(records, "first")
        second = "conversation:investigation:second:opaque"
        records["input:second"] = {"requestId": "second", "round": 2,
                                   "status": "accepted"}
        add_conversation(records, second, "second", "second-turn", "second")
        records[second]["name"] = "same"
        add_call(records, "second", "second-turn")
        self.assertEqual([x["callRef"] for x in
                          self.page(records, scope(root=ROOT))["items"]], ["first"])
        self.error(records, scope(root=second))
        self.error(records, scope("second", root=ROOT))
        self.error(records, scope(root="same"))

    def test_existing_empty_program_root_is_valid_without_requests_or_calls(self):
        records = base("workflow")
        records.pop("request:q-t")
        self.assertEqual(self.page(records, scope(root=ROOT)),
                         {"untilCommit": 17, "items": [], "nextCursor": None})
        records.pop(ROOT)
        self.error(records, scope(root=ROOT))

    def test_recovered_root_and_old_child_keep_frozen_ids_and_scope(self):
        records = base("workflow")
        add_call(records, "old", paired=True)
        add_conversation(records, CHILD, "child", "child-turn", parent={
            "conversationKey": ROOT, "conversationId": "root", "turnId": "t"})
        add_call(records, "child", "child-turn", paired=True, cid="child")
        add_conversation(records, ROOT, "new-root", "new-turn")
        items = self.page(records, scope(root=ROOT))["items"]
        self.assertEqual({x["callRef"]: x["conversationId"] for x in items},
                         {"old": "root", "child": "child"})
        records[CHILD]["parent"]["conversationId"] = "new-root"
        self.error(records, scope(root=ROOT), "corrupt-session", 503)

    def test_scope_and_pagination_shapes_are_exact(self):
        records = base()
        invalid = (None, [], {}, {"requestId": "r"}, {"conversationId": "main"},
                   {**scope(), "investigationRef": ROOT}, {**scope(), "turnId": "t"},
                   {**scope(), "extra": "x"}, {**scope(), "requestId": ""},
                   {**scope(), "conversationId": None}, {"request_id": "r"})
        for selected in invalid:
            with self.subTest(selected=selected):
                self.error(records, selected, "invalid-fact-scope", 400)
        for query in ({"limit": 0}, {"limit": 101}, {"limit": True},
                      {"cursor": -1}, {"cursor": 1.0}, {"cursor": False}):
            self.error(records, scope(), "invalid-fact-range", 400, **query)
        self.assertEqual(self.page(records, limit=100, cursor=99)["items"], [])

    def test_statuses_use_dispatch_and_success_pairing_not_evidence(self):
        records = base()
        expected = {"success": "completed", "unpaired": "unknown",
                    "pending": "not-executed", "active": "running",
                    "legacy-active": "running", "legacy-cold": "unknown",
                    "cold": "unknown", "not-executed": "not-executed",
                    "cancelled": "cancelled", "failure": "failed",
                    "result-unknown": "unknown", "stop-unknown": "unknown",
                    "error-receipt": "unknown"}
        add_call(records, "success", paired=True, evidence={"value": None})
        add_call(records, "unpaired", evidence={"value": "exists"})
        add_call(records, "pending", status="running", dispatchStarted=False)
        add_call(records, "active", status="running", dispatchStarted=True)
        add_call(records, "cold", status="running", dispatchStarted=True)
        add_call(records, "legacy-active", status="running")
        add_call(records, "legacy-cold", status="running")
        add_call(records, "not-executed", status="not-executed")
        for ref, code in (("cancelled", "cancelled"), ("failure", "tool-error"),
                          ("result-unknown", "result-unknown"),
                          ("stop-unknown", "stop-unknown")):
            add_call(records, ref, status="failed", error={"code": code})
        add_call(records, "error-receipt", paired=True)
        records["message:main:4"]["isError"] = True
        items = self.page(records, runtime={"active_tool_calls": [
            "pending", "active", "legacy-active"]})["items"]
        self.assertEqual({x["callRef"]: x["status"] for x in items}, expected)

    def test_missing_pair_halves_are_unknown_but_identity_mismatches_are_corrupt(self):
        for remove in ("message:main:1", "message:main:2"):
            records = base()
            add_call(records, "c", paired=True)
            records.pop(remove)
            self.assertEqual(self.page(records)["items"][0]["status"], "unknown")
        for key, patch in (("message:main:1", {"turnId": "other"}),
                           ("message:main:2", {"turnId": "other"}),
                           ("message:main:2", {"name": "other"}),
                           ("message:main:2", {"callId": "other"})):
            records = base()
            add_call(records, "c", paired=True)
            records[key].update(patch)
            self.error(records, scope(), "corrupt-session", 503)
        records = base()
        add_call(records, "c", paired=True)
        records["message:main:1"]["toolCalls"][0]["name"] = "other"
        self.error(records, scope(), "corrupt-session", 503)

    def test_utf8_byte_bound_force_refs_and_stored_addresses(self):
        records = base()
        boundary = "é" * 4095  # 8190 UTF-8 bytes plus JSON quotes.
        large = boundary + "é"
        for ref, value in (("at-limit", boundary), ("large", large),
                           ("small", {"é": [1, 2]}), ("unparsed", None)):
            add_call(records, ref, prepared=value, rawArguments="not JSON")
        add_call(records, "marker", prepared={"preparedRef": "a" * 64, "bytes": 90000},
                 evidence={"artifactRef": "b" * 64, "bytes": 80000})
        ordinary = {x["callRef"]: x for x in self.page(records)["items"]}
        forced = {x["callRef"]: x for x in self.page(records, force_refs=True)["items"]}
        self.assertEqual(ordinary["at-limit"]["prepared"], {"value": boundary})
        self.assertNotIn("prepared", ordinary["unparsed"])
        for ref, value in (("at-limit", boundary), ("large", large),
                           ("small", {"é": [1, 2]})):
            data = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
            reference = {"callRef": ref, "field": "arguments", "bytes": len(data),
                         "sha256": hashlib.sha256(data).hexdigest()}
            self.assertEqual(forced[ref]["prepared"], {"ref": reference})
            if ref == "large":
                self.assertEqual(ordinary[ref]["prepared"], {"ref": reference})
        self.assertEqual(forced["marker"]["prepared"]["ref"]["sha256"], "a" * 64)
        self.assertEqual(ordinary["marker"]["evidence"]["ref"]["sha256"], "b" * 64)

    def test_pure_projection_reads_no_bodies_and_returns_independent_values(self):
        records = base()
        value = {"é": [1, 2]}
        add_call(records, "é", prepared=value, evidence={"value": value},
                 rawArguments="invalid raw JSON")
        add_call(records, "z", prepared={"preparedRef": "a" * 64, "bytes": 20000})
        before = copy.deepcopy(records)
        runtime = {"active_tool_calls": []}
        with patch("builtins.open", side_effect=AssertionError("I/O")), \
                patch("pathlib.Path.read_bytes", side_effect=AssertionError("artifact I/O")):
            first = self.page(records, limit=1, runtime=runtime)
            second = self.page(records, cursor=first["nextCursor"], limit=1)
        self.assertEqual(first["items"][0]["callRef"], "z")
        self.assertEqual(second["items"][0]["callRef"], "é")
        self.assertIsNone(second["nextCursor"])
        self.assertEqual(records, before)
        item = second["items"][0]
        item["prepared"]["value"]["é"].append(3)
        self.assertEqual(records["call:é"]["prepared"], value)
        data = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
        self.assertEqual(item["evidence"]["ref"]["sha256"], hashlib.sha256(data).hexdigest())

    def test_recovery_requires_original_owner_and_unambiguous_opening_metadata(self):
        for broken in ("missing-owner", "missing-opening", "ambiguous-opening"):
            records = base("workflow")
            add_call(records, "old", paired=True)
            add_conversation(records, ROOT, "new-root", "new-turn")
            if broken == "missing-owner":
                records.pop("request:q-t")
            elif broken == "missing-opening":
                records.pop("message:root:1")
            else:
                records["message:other:1"] = {"index": 1, "turnId": "t"}
            with self.subTest(broken=broken):
                self.error(records, scope(root=ROOT), "corrupt-session", 503)

    def test_damaged_frozen_parent_chain_is_not_a_smaller_fact_page(self):
        for patch_value in ({"conversationKey": "missing"}, {"turnId": "missing"},
                            {"conversationKey": CHILD, "turnId": "child-turn",
                             "conversationId": "child"}):
            records = base("workflow")
            add_conversation(records, CHILD, "child", "child-turn", parent={
                "conversationKey": ROOT, "conversationId": "root", "turnId": "t"})
            add_call(records, "child", "child-turn")
            records[CHILD]["parent"].update(patch_value)
            with self.subTest(patch_value=patch_value):
                self.error(records, scope(root=ROOT), "corrupt-session", 503)

    def test_damaged_references_and_original_owner_are_corrupt(self):
        mutations = [("call:c", "name", None), ("call:c", "turnId", "gone"),
                     ("call:c", "callRef", "other"),
                     ("call:c", "requestId", "other"),
                     ("call:c", "prepared", {"preparedRef": "bad", "bytes": 10}),
                     ("call:c", "prepared", {"preparedRef": "a" * 64, "bytes": -1}),
                     ("call:c", "evidence", {"artifactRef": "bad", "bytes": 10}),
                     ("call:c", "evidence", {"artifactRef": "a" * 64, "bytes": True}),
                     ("call:c", "evidence", {"value": float("nan")}),
                     ("call:c", "prepared", {"value": object()}),
                     ("conversation:main", "key", "wrong")]
        for key, field, value in mutations:
            with self.subTest(field=field, value=value):
                records = base()
                add_call(records, "c")
                records[key][field] = value
                self.error(records, scope(), "corrupt-session", 503)
        records = base()
        add_call(records, "c")
        records.pop("request:q-t")
        self.error(records, scope(), "corrupt-session", 503)
        for active in ("c", [1], [""], None, {"c"}):
            self.error(base(), scope(), "invalid-input", 400,
                       runtime={"active_tool_calls": active})
