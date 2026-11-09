"""Lazy metadata only: original identities, paired status and saved digests."""

import copy
import hashlib
import inspect
import json
import unittest
from contextlib import ExitStack
from datetime import datetime
from unittest.mock import patch

from solaris_agent import ServiceError
from solaris_agent.core.surface import iter_tool_events
from solaris_agent.core.surface.facts import tool_facts
from solaris_agent.core.tool import evidence
from tests.test_activity_projection import (
    add_input, add_request, base as activity_base,
)
from tests.test_fact_scope_projection import (
    CHILD, MAIN, ROOT, add_call, add_conversation, base, scope,
)

FIELDS = {"type", "sessionId", "commitSeq", "conversationId", "turnId",
          "callRef", "name", "status", "startedAt", "finishedAt", "argsDigest"}


def add_child(records):
    add_conversation(records, CHILD, "child", "child-turn", parent={
        "conversationKey": MAIN if records["session"]["kind"] == "interactive"
        else ROOT, "conversationId": "main" if
        records["session"]["kind"] == "interactive" else "root", "turnId": "t"})
    records[CHILD]["generation"] = 1


class ToolEventProjectionTests(unittest.TestCase):
    def events(self, records, **query):
        return list(iter_tool_events(records, 17, **query))

    def error(self, records, code="corrupt-session", status=503, **query):
        with self.assertRaises(ServiceError) as caught:
            self.events(records, **query)
        self.assertEqual((caught.exception.code, caught.exception.status),
                         (code, status))

    def test_eleven_fields_saved_only_and_independent_output(self):
        records = base()
        add_call(records, "c", paired=True, evidence={"value": {"secret": [1]}},
                 prepared={"secret": [2]}, rawArguments="private-raw",
                 result="private-result", metadata={"secret": "private-meta"},
                 terminalAt="2099-01-01T00:00:00Z")
        records["request:q-t"]["frozenAt"] = "2099-01-01T00:00:00Z"
        records["message:main:2"]["createdAt"] = "2099-01-01T00:00:00Z"
        before = copy.deepcopy(records)
        first, = self.events(records)
        self.assertEqual(set(first), FIELDS)
        self.assertEqual(first, {
            "type": "tool", "sessionId": "s", "commitSeq": 17,
            "conversationId": "main", "turnId": "t", "callRef": "c",
            "name": "look", "status": "completed", "startedAt": None,
            "finishedAt": None,
            "argsDigest": hashlib.sha256(b"private-raw").hexdigest()})
        self.assertTrue(all(value is None or type(value) in (str, int)
                            for value in first.values()))
        first.update(name="changed", conversationId="changed", argsDigest="x")
        self.assertEqual(records, before)
        self.assertEqual(self.events(records)[0]["name"], "look")
        rendered = json.dumps(self.events(records))
        for forbidden in ("private-", "prepared", "evidence", "rawArguments",
                          "result", "metadata", "owner", "sources", "role"):
            self.assertNotIn(forbidden, rendered)

    def test_initial_insertion_and_notification_order_with_no_cache(self):
        records = base()
        for ref in ("z", "é", "a"):
            add_call(records, ref)
        self.assertEqual([e["callRef"] for e in self.events(records)],
                         ["z", "é", "a"])
        for refs in (["a", "gone", "z", "a"], ("a", "gone", "z", "a")):
            self.assertEqual([e["callRef"] for e in
                              self.events(records, call_refs=refs)], ["a", "z"])
        self.assertEqual(self.events(records, call_refs=[]), [])
        records.pop("call:z")
        self.assertEqual(self.events(records, call_refs=["z"]), [])
        add_call(records, "z", status="not-executed")
        self.assertEqual(self.events(records, call_refs=["z"])[0]["status"],
                         "not-executed")

    def test_scope_known_empty_unknown_and_invalid(self):
        for records in (base(), activity_base("generation")):
            self.assertEqual(self.events(records), [])
            self.error(records, "conversation-not-found", 404,
                       conversation_id="missing", call_refs=[])
        self.assertEqual(self.events(base(), conversation_id="main"), [])
        for selected in ("", 0, False, [], {}):
            self.error(base(), "invalid-activity-scope", 400,
                       conversation_id=selected)
        for refs in ("c", {"c"}, {}, [None], [""], [1]):
            self.error(base(), "invalid-input", 400, call_refs=refs)
        for active in (None, "c", {"c"}, [None], [""]):
            self.error(base(), "invalid-input", 400,
                       runtime={"active_tool_calls": active})

    def test_main_history_and_child_scope_use_original_turns(self):
        records = base()
        add_call(records, "old-main", paired=True, evidence={"value": 1})
        add_child(records)
        add_call(records, "child", "child-turn", cid="child", paired=True)
        add_input(records, "later", turn="later-turn")
        add_conversation(records, MAIN, "main", "later-turn", "later", main=True)
        add_call(records, "later-main", "later-turn")
        main = self.events(records, conversation_id="main")
        self.assertEqual([(e["callRef"], e["turnId"]) for e in main],
                         [("old-main", "t"), ("later-main", "later-turn")])
        child, = self.events(records, conversation_id="child",
                            call_refs=["old-main", "child", "later-main"])
        self.assertEqual((child["conversationId"], child["turnId"]),
                         ("child", "child-turn"))
        self.assertEqual(len(self.events(records)), 3)

    def test_fixed_old_path_and_recovered_root_cannot_rename_old_calls(self):
        records = base("workflow")
        add_call(records, "old", paired=True, evidence={"value": None})
        add_child(records)
        add_call(records, "child", "child-turn", cid="child", paired=True)
        old_path = copy.deepcopy(records)
        add_conversation(records, ROOT, "new-root", "new-turn")
        add_call(records, "new", "new-turn", cid="new-root", paired=True)
        events = self.events(records)
        self.assertEqual({e["callRef"]: e["conversationId"] for e in events},
                         {"child": "child", "new": "new-root"})
        self.assertEqual([e["callRef"] for e in
                          self.events(records, conversation_id="new-root")],
                         ["new"])
        self.error(records, "conversation-not-found", 404,
                   conversation_id="root")
        self.assertEqual([e["callRef"] for e in
                          self.events(old_path, conversation_id="root")], ["old"])
        records[CHILD]["parent"]["conversationId"] = "new-root"
        self.error(records)

    def test_recovery_without_child_still_checks_original_opening_binding(self):
        records = base("workflow")
        add_call(records, "old", paired=True)
        add_conversation(records, ROOT, "new-root", "new-turn")
        add_call(records, "new", "new-turn")
        self.assertEqual([e["callRef"] for e in self.events(records)], ["new"])
        records["message:ambiguous:1"] = {"index": 1, "turnId": "t"}
        self.error(records)
        records.pop("message:ambiguous:1")
        records.pop("message:root:1")
        self.error(records)

    def test_loop_matches_activity_active_or_last_original_round(self):
        records = base("loop")
        records["input:r"]["round"] = 1
        add_call(records, "first")
        add_child(records)
        add_call(records, "first-child", "child-turn")
        add_input(records, "second", round=2)
        add_conversation(records, ROOT + "2", "second", "t2", "second")
        add_call(records, "second", "t2")
        records["loop"] = {"active": "r"}
        self.assertEqual([e["callRef"] for e in self.events(records)],
                         ["first", "first-child"])
        self.error(records, "conversation-not-found", 404,
                   conversation_id="second")
        records["loop"]["active"] = None
        self.assertEqual([e["callRef"] for e in self.events(records)], ["second"])
        self.error(records, "conversation-not-found", 404,
                   conversation_id="root")

    def test_all_fact_status_branches_have_one_shared_interpretation(self):
        cases = [
            ({"status": "succeeded", "paired": True,
              "evidence": {"value": False}}, [], "completed"),
            ({"status": "succeeded", "paired": True}, [], "unknown"),
            ({"status": "succeeded", "evidence": {"value": 0}}, [], "unknown"),
            ({"status": "running", "dispatchStarted": False}, ["c"],
             "not-executed"),
            ({"status": "running", "dispatchStarted": True}, ["c"], "running"),
            ({"status": "running", "dispatchStarted": True}, [], "unknown"),
            ({"status": "running"}, ["c"], "running"),
            ({"status": "running"}, [], "unknown"),
            ({"status": "not-executed"}, [], "not-executed"),
        ]
        for code, expected in (("cancelled", "cancelled"),
                               ("tool-error", "failed"),
                               ("result-unknown", "unknown"),
                               ("stop-unknown", "unknown")):
            cases.append(({"status": "failed", "error": {"code": code}},
                          [], expected))
        for options, active, expected in cases:
            with self.subTest(options=options, active=active):
                records = base()
                add_call(records, "c", **options)
                runtime = {"active_tool_calls": active}
                event, = self.events(records, runtime=runtime)
                self.assertEqual(event["status"], expected)
                fact, = tool_facts(records, 17, scope=scope(),
                                   runtime=runtime)["items"]
                self.assertEqual(event["status"], fact["status"])
        records = base()
        add_call(records, "c", status="unexpected")
        self.error(records)
        add_call(records, "c", status="failed", error={})
        self.error(records)

    def test_evidence_container_shape_without_body_validation(self):
        for value in (None, False, 0, "", [], {}, {"nested": [1]}):
            records = base()
            add_call(records, "c", paired=True, evidence={"value": value})
            self.assertEqual(self.events(records)[0]["status"], "completed")
        records = base()
        add_call(records, "c", paired=True,
                 evidence={"artifactRef": "a" * 64, "bytes": 90000})
        self.assertEqual(self.events(records)[0]["status"], "completed")
        for saved in (False, {}, {"value": None, "extra": 1},
                      {"artifactRef": "bad", "bytes": 1},
                      {"artifactRef": "a" * 64, "bytes": True},
                      {"artifactRef": "a" * 64, "bytes": -1},
                      {"artifactRef": "a" * 64}):
            for status in ("succeeded", "running"):
                with self.subTest(saved=saved, status=status):
                    records = base()
                    add_call(records, "c", status=status, evidence=saved)
                    self.error(records)

    def test_success_requires_both_halves_and_nonerror_receipt(self):
        for absent in ("message:main:1", "message:main:2"):
            records = base()
            add_call(records, "c", paired=True, evidence={"value": 1})
            records.pop(absent)
            self.assertEqual(self.events(records)[0]["status"], "unknown")
        records = base()
        add_call(records, "c", paired=True, evidence={"value": 1})
        records["message:main:2"]["isError"] = True
        self.assertEqual(self.events(records)[0]["status"], "unknown")

    def test_pairing_checks_provider_id_name_turn_cid_order_and_duplicates(self):
        mutations = [
            ("message:main:1", "turnId", "other"),
            ("message:main:2", "turnId", "other"),
            ("message:main:2", "name", "other"),
            ("message:main:2", "callId", "other"),
            ("message:main:2", "isError", None),
            ("message:main:2", "index", 1),
        ]
        for key, field, value in mutations:
            with self.subTest(field=field):
                records = base()
                add_call(records, "c", paired=True, evidence={"value": 1})
                records[key][field] = value
                self.error(records)
        for field, value in (("name", "other"), ("id", "other"), ("id", "")):
            records = base()
            add_call(records, "c", paired=True)
            records["message:main:1"]["toolCalls"][0][field] = value
            self.error(records)
        for change in ("cid", "order", "duplicate-declaration", "duplicate-receipt"):
            records = base()
            add_call(records, "c", paired=True)
            if change == "cid":
                records["message:other:2"] = records.pop("message:main:2")
            elif change == "order":
                records["message:main:3"] = records.pop("message:main:1")
                records["message:main:3"]["index"] = 3
            elif change == "duplicate-declaration":
                records["message:main:1"]["toolCalls"] *= 2
            else:
                records["message:main:3"] = {**records["message:main:2"], "index": 3}
            with self.subTest(change=change):
                self.error(records)

    def test_frozen_owner_call_input_and_turn_disagreements_are_corrupt(self):
        for key, field, value in (
                ("call:c", "callRef", "wrong"),
                ("call:c", "turnId", "missing"),
                ("call:c", "requestId", "other"),
                ("turn:t", "requestId", "other"),
                (MAIN, "key", "wrong")):
            records = base()
            add_call(records, "c")
            records[key][field] = value
            with self.subTest(field=field):
                self.error(records)
        records = base()
        add_call(records, "c")
        records.pop("request:q-t")
        self.error(records)
        records = base()
        add_call(records, "c")
        add_request(records, "contradiction", "r", turn="t", key=None)
        self.error(records)

    def test_digest_is_original_utf8_including_empty_and_noncanonical_json(self):
        for raw in ("", "not JSON", '{ "b": 2, "a": 1 }',
                    '{"a":1,"b":2}', "é🙂", "\\u00e9", "é" * 32768):
            records = base()
            add_call(records, "c", rawArguments=raw)
            self.assertEqual(self.events(records)[0]["argsDigest"],
                             hashlib.sha256(raw.encode("utf-8")).hexdigest())
        for raw in (None, False, {}, [], 1):
            records = base()
            add_call(records, "c", rawArguments=raw)
            self.assertIsNone(self.events(records)[0]["argsDigest"])
        records = base()
        add_call(records, "c")
        self.assertIsNone(self.events(records)[0]["argsDigest"])
        records["call:c"]["rawArguments"] = "\ud800"
        self.error(records)

    def test_reference_marker_lacks_raw_hash_saved_digest_is_authoritative(self):
        raw = "é" * 40000
        encoded = evidence.serialize(raw)
        marker = ('{"argumentsRef":"' + hashlib.sha256(encoded).hexdigest()
                  + '","bytes":' + str(len(encoded)) + '}')
        records = base()
        add_call(records, "c", rawArguments=marker)
        self.assertIsNone(self.events(records)[0]["argsDigest"])
        records["call:c"]["argsDigest"] = "b" * 64
        records["call:c"]["rawArguments"] = "\ud800"
        self.assertEqual(self.events(records)[0]["argsDigest"], "b" * 64)
        for digest in (None, "B" * 64, "a" * 63, "a" * 65, "g" * 64, 1):
            records["call:c"]["argsDigest"] = digest
            with self.subTest(digest=digest):
                self.error(records)
        records["call:c"].pop("argsDigest")
        # A business argument with an extra field is not the writer's marker.
        raw = marker[:-1] + ',"business":true}'
        records["call:c"]["rawArguments"] = raw
        self.assertEqual(self.events(records)[0]["argsDigest"],
                         hashlib.sha256(raw.encode()).hexdigest())

    def test_times_preserve_original_instant_spelling_or_null(self):
        records = base()
        add_call(records, "c", startedAt=None, finishedAt=None,
                 terminalAt="2099-01-01T00:00:00Z")
        event, = self.events(records)
        self.assertIsNone(event["startedAt"])
        self.assertIsNone(event["finishedAt"])
        for field in ("startedAt", "finishedAt"):
            for saved in ("2026-01-01T01:00:00+01:00",
                          "2026-01-01T00:00:00Z"):
                records["call:c"][field] = saved
                self.assertEqual(self.events(records)[0][field], saved)
            for bad in ("", "not-a-time", "2026-01-01T00:00:00", 1, False, {}):
                records["call:c"][field] = bad
                with self.subTest(field=field, bad=bad):
                    self.error(records)
            records["call:c"][field] = None

    def test_generator_delays_later_contents_but_not_global_identity_damage(self):
        records = base()
        add_call(records, "z-first")
        add_call(records, "a-later", argsDigest="bad")
        iterator = iter_tool_events(records, 17)
        self.assertTrue(inspect.isgenerator(iterator))
        self.assertEqual(next(iterator)["callRef"], "z-first")
        with self.assertRaises(ServiceError) as caught:
            next(iterator)
        self.assertEqual((caught.exception.code, caught.exception.status),
                         ("corrupt-session", 503))
        for patch_value in ({"requestId": "other"}, {"turnId": "missing"}):
            records["call:a-later"].update(patch_value)
            iterator = iter_tool_events(records, 17, call_refs=["z-first"])
            with self.assertRaises(ServiceError):
                next(iterator)

    def test_metadata_never_serializes_copies_reads_parses_or_samples_clock(self):
        records = base()
        large = {"private-body": ["é" * 1000000]}
        add_call(records, "c", paired=True, evidence={"value": large},
                 prepared=large, rawArguments="x" * 65536,
                 startedAt="2026-01-01T00:00:00Z")
        before = copy.deepcopy(records)
        blocked = [
            "json.loads", "json.dumps", "builtins.open",
            "pathlib.Path.read_bytes", "pathlib.Path.read_text",
            "solaris_agent.core.tool.evidence.serialize",
            "solaris_agent.core.tool.evidence.read",
            "solaris_agent.core.tool.evidence.Path",
            "solaris_agent.core.tool.arguments.prepare",
            "solaris_agent.util.json_copy.clone",
            "solaris_agent.core.surface.facts.clone",
            "solaris_agent.core.surface.facts.serialize",
            "solaris_agent.core.surface.activity.clone",
            "solaris_agent.core.surface.activity.session_activity",
            "time.time", "time.monotonic",
        ]
        with ExitStack() as stack:
            for target in blocked:
                stack.enter_context(patch(target, side_effect=AssertionError(target)))
            clock = stack.enter_context(patch(
                "solaris_agent.core.surface.activity.datetime"))
            clock.fromisoformat.side_effect = datetime.fromisoformat
            clock.now.side_effect = AssertionError("clock.now")
            clock.utcnow.side_effect = AssertionError("clock.utcnow")
            event, = self.events(records)
        self.assertEqual(event["status"], "completed")
        self.assertEqual(event["argsDigest"], hashlib.sha256(b"x" * 65536).hexdigest())
        self.assertEqual(records, before)
        self.assertIs(records["call:c"]["evidence"]["value"], large)
        self.assertIs(records["call:c"]["prepared"], large)
        self.assertTrue(all(value is not large for value in event.values()))

    def test_facts_still_validate_inline_json_at_value_output(self):
        records = base()
        add_call(records, "c", paired=True, evidence={"value": float("nan")})
        # Metadata checks the committed container only; facts still validates
        # the complete original value at its existing reference-output point.
        self.assertEqual(self.events(records)[0]["status"], "completed")
        with self.assertRaises(ServiceError) as caught:
            tool_facts(records, 17, scope=scope())
        self.assertEqual((caught.exception.code, caught.exception.status),
                         ("corrupt-session", 503))


if __name__ == "__main__":
    unittest.main()
