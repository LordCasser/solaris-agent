"""Surface projections (F11-1): activity, tool facts and usage over one snapshot.

Every case builds a committed records snapshot by hand and calls a projection
directly: the layer under test is pure, so no session, journal or authorization
takes part. Record shapes follow the contracts the projections consume — the
session identity, inputs, turns, frozen requests with their owner, attempts
with their confirmed fields, tool calls and conversations.
"""

import copy
import hashlib
import json
import unittest

from solaris_agent import ServiceError
from solaris_agent.core.surface import activity, facts, usage

SESSION = ("session", {"sessionId": "s1", "channel": "ch", "kind": "interactive",
                       "owner": {"id": "u1"},
                       "createdAt": "2026-01-01T00:00:00+00:00"})


# ----------------------------------------------------------------- (fixtures)

def input_record(request_id, status="completed", turn_id=None) -> tuple:
    """One committed input record with its stage."""
    record = {"requestId": request_id, "content": "task", "status": status,
              "acceptedAt": "2026-01-01T00:00:01+00:00"}
    if turn_id is not None:
        record["turnId"] = turn_id
    return ("input:" + request_id, record)


def turn_record(turn_id, request_id, status="completed") -> tuple:
    """One committed turn record binding it to its admitting input."""
    return ("turn:" + turn_id, {"turnId": turn_id, "requestId": request_id,
                                "status": status})


def request_record(ref, submission, turn_id=None, conversation=None,
                   origin="interactive-turn", purpose="answer", model="a/m",
                   summary_for=None) -> tuple:
    """One frozen request with both attribution axes, its model and owner.

    `origin` is the execution class the sampling ran under and `purpose` its
    sampling role; they are independent, so a fixture states both instead of
    deriving one from the other.
    """
    owner = {"submissionId": submission}
    if turn_id is not None:
        owner["turnId"] = turn_id
    if conversation is not None:
        owner["conversationKey"] = conversation
    record = {"requestRef": ref, "origin": origin, "purpose": purpose,
              "model": model, "owner": owner}
    if summary_for is not None:
        record["summaryFor"] = summary_for
    return ("request:" + ref, record)


def attempt_record(ref, number=1, status="succeeded", usage_values=None,
                   final=None) -> tuple:
    """One committed attempt with its reported metrics and final confirmation."""
    record = {"requestRef": ref, "number": number, "status": status}
    if usage_values is not None:
        record["usage"] = usage_values
    if final is not None:
        record["finalFields"] = final
    return (f"attempt:{ref}:{number}", record)


def call_record(ref, turn_id="t1", name="look", status="succeeded", **extra) -> tuple:
    """One committed tool call record; `extra` adds prepared/evidence/error."""
    record = {"callRef": ref, "name": name, "status": status, "turnId": turn_id,
              "requestId": "r1"}
    record.update(extra)
    return ("call:" + ref, record)


def conversation_record(key, conversation_id, parent=None, turn_id=None,
                        parent_key=None, parent_turn_id=None) -> tuple:
    """One committed conversation keyed by its public key, optionally supervised."""
    record = {"key": key, "conversationId": conversation_id}
    if parent is not None:
        record["parent"] = {"conversationId": parent}
        if parent_key is not None:
            record["parent"].update(conversationKey=parent_key,
                                    turnId=parent_turn_id)
    if turn_id is not None:
        record["turnId"] = turn_id
    return (key, record)


def snapshot(*entries) -> dict:
    """A records snapshot from `(journal key, value)` pairs."""
    return dict(entries)


def stored_bytes(value) -> bytes:
    """The canonical stored form of one inline evidence value."""
    return json.dumps(value, ensure_ascii=False, allow_nan=False,
                      separators=(",", ":")).encode("utf-8")


def counts(input_tokens, output_tokens) -> dict:
    """The reported usage of one attempt that finally confirms both totals."""
    return {"usage_values": {"input": input_tokens, "output": output_tokens},
            "final": ["input", "output"]}


class SurfaceCase(unittest.TestCase):
    """Shared error assertions for one projection call."""

    def assert_code(self, code, status, call) -> None:
        """Assert one call fails with the public code and status."""
        with self.assertRaises(ServiceError) as caught:
            call()
        self.assertEqual((caught.exception.code, caught.exception.status),
                         (code, status))

    def assert_corrupt(self, call) -> None:
        """Assert one call reports a damaged snapshot."""
        self.assert_code("corrupt-session", 503, call)


# -------------------------------------------------------------------- (scope)

class UsageScopeSnapshot:
    """One session with two inputs, two investigations and one supervised child.

    `r1` is a workflow input whose investigation `a` has a summary request, a
    delegated child and a sibling investigation `b`; `r2` is an interactive
    input with its own turn and conversation.
    """

    ROOT_A = "conversation:investigation:a"
    ROOT_B = "conversation:investigation:b"
    CHILD = "conversation:child:t2:kid"
    MAIN = "conversation:main"

    @classmethod
    def records(cls) -> dict:
        return snapshot(
            SESSION,
            input_record("r1", "completed"),
            input_record("r2", "accepted", turn_id="t3"),
            turn_record("t1", "r1"),
            turn_record("t2", "r1"),
            turn_record("t3", "r2", status="active"),
            turn_record("t4", "r1"),
            conversation_record(cls.ROOT_A, "c1", turn_id="t1"),
            conversation_record(cls.CHILD, "c2", parent="c1", turn_id="t2",
                                parent_key=cls.ROOT_A, parent_turn_id="t1"),
            conversation_record(cls.ROOT_B, "c4", turn_id="t4"),
            conversation_record(cls.MAIN, "c0"),
            request_record("q1", "r1", turn_id="t1", conversation=cls.ROOT_A,
                           origin="investigation", model="a/x"),
            request_record("q2", "r1", turn_id="t1", conversation=cls.ROOT_A,
                           origin="investigation", purpose="summary",
                           model="a/x", summary_for="q1"),
            request_record("q3", "r1", turn_id="t2", conversation=cls.CHILD,
                           origin="child-investigation", purpose="ask",
                           model="b/y"),
            request_record("q4", "r1", turn_id="t4", conversation=cls.ROOT_B,
                           origin="investigation", model="c/z"),
            request_record("q5", "r2", turn_id="t3", conversation=cls.MAIN,
                           model="a/x"),
            attempt_record("q1", **counts(100, 20)),
            attempt_record("q2", **counts(10, 2)),
            attempt_record("q3", **counts(5, 1)),
            attempt_record("q4", **counts(7, 3)),
            attempt_record("q5", **counts(1, 1)),
        )


# ------------------------------------------------------------------ (activity)

class ActivityTests(SurfaceCase):

    def test_activity_omits_the_internal_input_table(self) -> None:
        records = snapshot(
            SESSION,
            input_record("r1", "accepted", turn_id="t1"),
            input_record("r2", "queued"),
            input_record("r3", "blocked"),
            input_record("r4", "cancelled"),
            input_record("r5", "discarded"),
            turn_record("t1", "r1", "running"),
            conversation_record("conversation:main", "c0"),
            request_record("q1", "r1", turn_id="t1",
                           conversation="conversation:main"),
            request_record("q2", "r5"))
        view = activity.session_activity(records, 7)
        self.assertEqual(view["sessionId"], "s1")
        self.assertEqual(view["commitSeq"], 7)
        self.assertEqual(set(view),
                         {"sessionId", "commitSeq", "conversations", "requests"})
        self.assertEqual(view["conversations"][0]["turnId"], "t1")

    def test_an_unknown_input_status_is_a_damaged_snapshot(self) -> None:
        records = snapshot(SESSION, input_record("r1", "thinking"))
        self.assert_corrupt(lambda: activity.session_activity(records, 1))

    def test_requests_project_status_both_axes_and_real_conversation(self) -> None:
        records = snapshot(
            SESSION,
            input_record("r1", "accepted", turn_id="t1"),
            input_record("r2", "cancelled", turn_id="t2"),
            input_record("r3", "failed", turn_id="t3"),
            turn_record("t1", "r1", "running"),
            turn_record("t2", "r2", "cancelled"),
            turn_record("t3", "r3", "failed"),
            conversation_record("conversation:main", "c0"),
            request_record("q1", "r1", turn_id="t1",
                           conversation="conversation:main"),
            request_record("q2", "r1", turn_id="t1",
                           conversation="conversation:main"),
            request_record("q3", "r1", turn_id="t1",
                           conversation="conversation:main", purpose="ask"),
            request_record("q4", "r2", turn_id="t2",
                           conversation="conversation:main", purpose="summary"),
            request_record("q5", "r3", turn_id="t3",
                           conversation="conversation:main",
                           origin="interactive-turn", purpose="ask"),
            request_record("q6", "r1", turn_id="t1"),
            attempt_record("q1", 1, "succeeded", {"input": 1, "output": 1},
                           ["input", "output"]),
            attempt_record("q2", 1, "pending", {"input": 3}, []),
            attempt_record("q4", 1, "pending", {"input": 3}, []),
            attempt_record("q5", 1, "failed", {"input": 3}, []))
        view = activity.session_activity(
            records, 1, runtime={"active_requests": ["q2"]})
        by_ref = {item["requestRef"]: item for item in view["requests"]}
        self.assertEqual(by_ref["q1"]["status"], "completed")
        self.assertEqual(by_ref["q2"]["status"], "running")
        # 两条轴独立:同一次执行类下可以是 answer 也可以是 ask
        self.assertEqual((by_ref["q2"]["origin"], by_ref["q2"]["purpose"]),
                         ("interactive-turn", "answer"))
        self.assertEqual(by_ref["q2"]["conversationId"], "c0")
        self.assertEqual(by_ref["q3"]["status"], "pending")
        self.assertEqual(by_ref["q4"]["status"], "cancelled")
        self.assertEqual((by_ref["q4"]["origin"], by_ref["q4"]["purpose"]),
                         ("interactive-turn", "summary"))
        self.assertEqual(by_ref["q5"]["status"], "failed")
        self.assertEqual((by_ref["q5"]["origin"], by_ref["q5"]["purpose"]),
                         ("interactive-turn", "ask"))
        self.assertIsNone(by_ref["q6"]["conversationId"])

    def test_a_pending_dispatch_without_a_runtime_entry_is_unknown(self) -> None:
        records = snapshot(
            SESSION,
            input_record("r1", "accepted", turn_id="t1"),
            turn_record("t1", "r1", "running"),
            request_record("q1", "r1", turn_id="t1"),
            attempt_record("q1", 1, "pending", {"input": 3}, []))
        view = activity.session_activity(records, 1)
        self.assertEqual(view["requests"][0]["status"], "unknown")

    def test_an_accepted_result_outranks_a_later_stop(self) -> None:
        answered = request_record("q1", "r1", turn_id="t1")[1]
        answered["result"] = {"text": "answer"}
        records = snapshot(
            SESSION,
            input_record("r1", "cancelled", turn_id="t1"),
            turn_record("t1", "r1", "cancelled"),
            ("request:q1", answered),
            request_record("q2", "r1", turn_id="t1"),
            attempt_record("q2", 1, "succeeded", {"input": 1}, ["input"]))
        by_ref = {item["requestRef"]: item
                  for item in activity.session_activity(records, 1)["requests"]}
        self.assertEqual((by_ref["q1"]["status"], by_ref["q2"]["status"]),
                         ("completed", "completed"))

    def test_partials_bind_their_request_and_attempt_identity(self) -> None:
        records = snapshot(
            SESSION,
            input_record("r1", "accepted", turn_id="t1"),
            input_record("r2", "completed", turn_id="t2"),
            turn_record("t1", "r1", "running"),
            turn_record("t2", "r2", "completed"),
            conversation_record("conversation:main", "c0"),
            request_record("q1", "r1", turn_id="t1",
                           conversation="conversation:main"),
            request_record("q2", "r2", turn_id="t2",
                           conversation="conversation:main"),
            attempt_record("q1", 1, "pending", {}, []),
            attempt_record("q2", 1, "succeeded", {"input": 1}, ["input"]))
        preview = {"requestRef": "q1", "attempt": 1,
                   "blocks": [{"kind": "text", "text": "partial"}]}
        view = activity.session_activity(
            records, 3,
            runtime={"active_requests": ["q1"], "partials": [preview,
                                  {"requestRef": "q2", "attempt": 1, "blocks": []},
                                  {"requestRef": "gone", "attempt": 1, "blocks": []},
                                  {"requestRef": "q1", "attempt": 2, "blocks": []}]})
        # 保留资格归持有进程;已收尾 owner 的保留草稿仍沿原身份交付。
        self.assertEqual(view["partials"], [
            {"requestRef": "q1", "attempt": 1, "conversationId": "c0",
             "turnId": "t1", "blocks": [{"kind": "text", "text": "partial"}]},
            {"requestRef": "q2", "attempt": 1, "conversationId": "c0",
             "turnId": "t2", "blocks": []}])

    def test_a_preview_with_a_foreign_identity_is_dropped(self) -> None:
        records = snapshot(
            SESSION,
            input_record("r1", "accepted", turn_id="t1"),
            turn_record("t1", "r1", "running"),
            request_record("q1", "r1", turn_id="t1"),
            attempt_record("q1", 1, "pending", {}, []))
        view = activity.session_activity(
            records, 1,
            runtime={"partials": [{"requestRef": "q1", "attempt": 1,
                                   "conversationId": "c9", "turnId": "t9",
                                   "blocks": []}]})
        self.assertNotIn("partials", view)

    def test_a_malformed_preview_is_refused(self) -> None:
        records = snapshot(
            SESSION,
            input_record("r1", "accepted", turn_id="t1"),
            turn_record("t1", "r1", "running"),
            request_record("q1", "r1", turn_id="t1"),
            attempt_record("q1", 1, "pending", {}, []))
        for preview in ([], {"requestRef": "q1", "attempt": 0, "blocks": []},
                        {"requestRef": "q1", "attempt": 1, "blocks": "no"},
                        {"requestRef": 1, "attempt": 1, "blocks": []}):
            self.assert_code("invalid-input", 400, lambda: activity.session_activity(
                records, 1, runtime={"partials": [preview]}))

    def test_a_summary_request_must_name_the_origin_it_serves(self) -> None:
        records = snapshot(
            SESSION,
            input_record("r1", "accepted", turn_id="t1"),
            turn_record("t1", "r1", "running"),
            request_record("q1", "r1", turn_id="t1"),
            request_record("q2", "r1", turn_id="t9", purpose="summary",
                           summary_for="q1"),
            attempt_record("q2", 1, "pending", {}, []))
        self.assert_corrupt(lambda: activity.session_activity(records, 1))
        records["request:q2"] = request_record(
            "q2", "r1", turn_id="t1", purpose="summary", summary_for="q1")[1]
        self.assertEqual(activity.session_activity(records, 1)["requests"][1]["status"],
                         "unknown")

    def test_an_attempt_without_its_frozen_request_is_corrupt(self) -> None:
        records = snapshot(SESSION, attempt_record("q9", 1, "pending", {}, []))
        self.assert_corrupt(lambda: activity.session_activity(records, 1))

    def test_a_snapshot_without_session_identity_is_corrupt(self) -> None:
        self.assert_corrupt(lambda: activity.session_activity({}, 1))


# --------------------------------------------------------------------- (facts)

class FactsTests(SurfaceCase):

    def calls(self, records, **arguments):
        """One facts page of the given snapshot."""
        arguments.setdefault("scope", {"requestId": "r1", "conversationId": "c0"})
        return facts.tool_facts(records, 5, **arguments)

    def base(self, *extra) -> dict:
        """A snapshot whose calls have their real successful receipt pairs."""
        records = snapshot(
            SESSION,
            input_record("r1", "accepted", turn_id="t1"),
            turn_record("t1", "r1"),
            conversation_record("conversation:main", "c0"),
            request_record("q1", "r1", turn_id="t1", conversation="conversation:main"),
            *extra)
        for call in list(records.values()):
            if not isinstance(call, dict) or call.get("status") != "succeeded" \
                    or "callRef" not in call:
                continue
            tid, ref = call["turnId"], call["callRef"]
            owner = next(value["owner"] for key, value in records.items()
                         if key.startswith("request:")
                         and value["owner"].get("turnId") == tid)
            cid = records[owner["conversationKey"]]["conversationId"]
            count = sum(key.startswith("message:" + cid + ":") for key in records)
            records[f"message:{cid}:{count + 1}"] = {
                "index": count + 1, "role": "assistant", "turnId": tid,
                "toolCalls": [{"callRef": ref, "id": ref, "name": call["name"],
                               "arguments": "{}"}]}
            records[f"message:{cid}:{count + 2}"] = {
                "index": count + 2, "role": "tool", "turnId": tid,
                "callRef": ref, "callId": ref, "name": call["name"], "isError": False}
        return records

    def test_pages_continue_by_offset_over_the_fixed_snapshot(self) -> None:
        records = self.base(call_record("c1"), call_record("c2"), call_record("c3"))
        first = self.calls(records, limit=2)
        self.assertEqual([item["callRef"] for item in first["items"]], ["c1", "c2"])
        self.assertEqual(first["nextCursor"], 2)
        self.assertEqual(first["untilCommit"], 5)
        second = self.calls(records, limit=2, cursor=first["nextCursor"])
        self.assertEqual([item["callRef"] for item in second["items"]], ["c3"])
        self.assertIsNone(second["nextCursor"])
        empty = self.calls(records, cursor=9)
        self.assertEqual((empty["items"], empty["nextCursor"]), ([], None))

    def test_evidence_is_a_reference_and_the_value_never_rides_along(self) -> None:
        value = {"rows": [1, 2, 3]}
        records = self.base(call_record("c1", evidence={"value": value}))
        item = self.calls(records)["items"][0]
        self.assertEqual(item["evidence"]["ref"], {
            "callRef": "c1", "field": "evidence", "bytes": len(stored_bytes(value)),
            "sha256": hashlib.sha256(stored_bytes(value)).hexdigest()})
        self.assertNotIn("rows", json.dumps(item))

    def test_an_artifact_evidence_keeps_its_content_address(self) -> None:
        records = self.base(call_record("c1", evidence={"artifactRef": "a" * 64,
                                                        "bytes": 9000}))
        reference = self.calls(records)["items"][0]["evidence"]["ref"]
        self.assertEqual((reference["sha256"], reference["bytes"]), ("a" * 64, 9000))

    def test_prepared_arguments_are_published_as_stored(self) -> None:
        inline = self.base(call_record("c1", prepared={"path": "a.txt"}))
        self.assertEqual(self.calls(inline)["items"][0]["prepared"],
                         {"value": {"path": "a.txt"}})
        marked = self.base(call_record(
            "c1", prepared={"preparedRef": "b" * 64, "bytes": 70000}))
        self.assertEqual(self.calls(marked)["items"][0]["prepared"],
                         {"ref": {"callRef": "c1", "field": "arguments",
                                  "bytes": 70000, "sha256": "b" * 64}})
        absent = self.base(call_record("c1"))
        self.assertNotIn("prepared", self.calls(absent)["items"][0])

    def test_status_uses_the_public_fact_vocabulary(self) -> None:
        records = self.base(
            call_record("c1", status="succeeded", evidence={"value": None}),
            call_record("c2", status="failed", error={"code": "cancelled",
                                                      "message": "stopped"}),
            call_record("c3", status="failed", error={"code": "tool-error",
                                                      "message": "boom"}),
            call_record("c4", status="not-executed"),
            call_record("c5", status="running"),
            call_record("c6", status="running"))
        items = {item["callRef"]: item for item in self.calls(
            records, runtime={"active_tool_calls": ["c5"]})["items"]}
        self.assertEqual({ref: item["status"] for ref, item in items.items()},
                         {"c1": "completed", "c2": "cancelled", "c3": "failed",
                          "c4": "not-executed", "c5": "running", "c6": "unknown"})
        self.assertEqual(items["c3"]["code"], "tool-error")
        self.assertEqual(items["c1"]["name"], "look")
        self.assertEqual(items["c1"]["conversationId"], "c0")
        self.assertNotIn("code", items["c1"])

    def test_scope_narrows_the_page_and_unknown_keys_are_refused(self) -> None:
        records = self.base(
            call_record("c1"),
            call_record("c2", turn_id="t2"),
            turn_record("t2", "r1"),
            conversation_record("conversation:child:t2:kid", "c2c", parent="c0",
                                turn_id="t2", parent_key="conversation:main",
                                parent_turn_id="t1"),
            request_record("q2", "r1", turn_id="t2",
                           conversation="conversation:child:t2:kid"))
        child = self.calls(records, scope={"requestId": "r1", "conversationId": "c2c"})
        self.assertEqual([item["callRef"] for item in child["items"]], ["c2"])
        self.assertEqual(child["items"][0]["conversationId"], "c2c")
        main = self.calls(records, scope={"requestId": "r1", "conversationId": "c0"})
        self.assertEqual([item["callRef"] for item in main["items"]], ["c1"])
        self.assertNotIn("investigationRef", child["items"][0])
        for scope in ({"turn": "t2"}, {"turnId": ""}, {"conversationId": 3}):
            self.assert_code("invalid-fact-scope", 400,
                             lambda: self.calls(records, scope=scope))

    def test_pagination_bounds_are_refused(self) -> None:
        records = self.base(call_record("c1"))
        for arguments in ({"limit": 0}, {"limit": 101}, {"cursor": -1},
                          {"cursor": 1.0}, {"limit": True}):
            self.assert_code("invalid-fact-range", 400,
                             lambda: self.calls(records, **arguments))

    def test_damaged_call_records_are_refused(self) -> None:
        for broken in (call_record("c1", status="maybe"),
                       call_record("c1", status="failed"),
                       call_record("c1", status="failed", error={"code": ""}),
                       call_record("c1", evidence={"rows": 1}),
                       call_record("c1", evidence={"value": {"when": object()}})):
            self.assert_corrupt(lambda: self.calls(self.base(broken)))
        nameless = self.base(call_record("c1"))
        nameless["call:c1"].pop("name")
        self.assert_corrupt(lambda: self.calls(nameless))
        turnless = self.base(call_record("c1"))
        turnless["call:c1"].pop("turnId")
        self.assert_corrupt(lambda: self.calls(turnless))

    def test_a_malformed_runtime_section_is_refused(self) -> None:
        records = self.base(call_record("c1", status="running"))
        self.assert_code("invalid-input", 400,
                         lambda: self.calls(records,
                                            runtime={"active_tool_calls": "c1"}))


# --------------------------------------------------------------------- (usage)

class UsageTests(SurfaceCase):

    def totals(self, records, **scope):
        """The statistical value of one usage read's totals."""
        return usage.usage_view(records, 9, **scope)["totals"]

    def base(self, *attempts) -> dict:
        """A session whose input `r1` owns one turn with two requests `q1`/`q2`."""
        return snapshot(
            SESSION,
            input_record("r1", "accepted", turn_id="t1"),
            turn_record("t1", "r1"),
            conversation_record("conversation:main", "c0"),
            request_record("q1", "r1", turn_id="t1", conversation="conversation:main"),
            request_record("q2", "r1", turn_id="t1", conversation="conversation:main"),
            *attempts)

    def test_an_empty_range_reports_known_zeros(self) -> None:
        view = usage.usage_view(self.base(), 9)
        self.assertEqual(view["scope"], {"channel": "ch", "sessionId": "s1"})
        self.assertEqual(view["snapshot"], {"commitSeq": 9})
        self.assertEqual((view["byModel"], view["byOrigin"], view["byPurpose"]),
                         ([], [], []))
        totals = view["totals"]
        self.assertEqual((totals["attempts"], totals["incompleteAttempts"]), (0, 0))
        for field in usage.FIELDS:
            self.assertEqual(totals["tokens"][field],
                             {"observed": 0, "reportedAttempts": 0,
                              "finalAttempts": 0})
        self.assertEqual(totals["tokens"]["total"], 0)
        self.assertEqual(totals["cache"], {
            "eligibleAttempts": 0, "eligibleInputTokens": 0, "hitTokens": 0,
            "hitRate": None, "attemptCoverage": None, "inputCoverage": None,
            "nonReadInputTokens": 0})

    def test_a_range_without_reports_keeps_every_field_unknown(self) -> None:
        totals = self.totals(self.base(attempt_record("q1", 1, "failed")))
        self.assertEqual((totals["attempts"], totals["incompleteAttempts"]), (1, 1))
        for field in usage.FIELDS:
            self.assertEqual(totals["tokens"][field],
                             {"observed": None, "reportedAttempts": 0,
                              "finalAttempts": 0})
        self.assertIsNone(totals["tokens"]["total"])
        self.assertEqual(totals["cache"], {
            "eligibleAttempts": 0, "eligibleInputTokens": 0, "hitTokens": 0,
            "hitRate": None, "attemptCoverage": 0.0, "inputCoverage": None,
            "nonReadInputTokens": None})

    def test_total_carries_input_and_output_only(self) -> None:
        totals = self.totals(self.base(attempt_record(
            "q1", 1, "succeeded",
            {"input": 100, "output": 20, "cacheRead": 60, "cacheWrite": 30,
             "reasoning": 5},
            ["input", "output", "cacheRead", "cacheWrite", "reasoning"])))
        self.assertEqual(totals["tokens"]["total"], 120)
        self.assertEqual(totals["tokens"]["input"]["observed"], 100)
        self.assertEqual(totals["tokens"]["cacheWrite"]["observed"], 30)
        self.assertEqual(totals["cache"]["hitRate"], 0.6)
        self.assertEqual(totals["cache"]["nonReadInputTokens"], 40)

    def test_unknown_cache_never_dilutes_the_hit_rate(self) -> None:
        totals = self.totals(self.base(
            attempt_record("q1", 1, "succeeded",
                           {"input": 100, "output": 1, "cacheRead": 90},
                           ["input", "cacheRead"]),
            attempt_record("q2", 1, "succeeded",
                           {"input": 900, "output": 1}, ["input", "output"])))
        self.assertEqual(totals["tokens"]["input"]["finalAttempts"], 2)
        self.assertEqual(totals["tokens"]["output"]["finalAttempts"], 1)
        self.assertEqual(totals["cache"], {
            "eligibleAttempts": 1, "eligibleInputTokens": 100, "hitTokens": 90,
            "hitRate": 0.9, "attemptCoverage": 0.5, "inputCoverage": 0.1,
            "nonReadInputTokens": None})

    def test_an_explicit_zero_hit_is_a_complete_observation(self) -> None:
        totals = self.totals(self.base(
            attempt_record("q1", 1, "succeeded",
                           {"input": 100, "output": 1, "cacheRead": 90},
                           ["input", "cacheRead"]),
            attempt_record("q2", 1, "succeeded",
                           {"input": 900, "output": 1, "cacheRead": 0},
                           ["input", "cacheRead"])))
        self.assertEqual(totals["cache"]["hitRate"], 0.09)
        self.assertEqual((totals["cache"]["attemptCoverage"],
                          totals["cache"]["inputCoverage"]), (1.0, 1.0))
        self.assertEqual(totals["cache"]["nonReadInputTokens"], 910)

    def test_a_known_zero_input_has_no_rate(self) -> None:
        totals = self.totals(self.base(attempt_record(
            "q1", 1, "succeeded", {"input": 0, "output": 0, "cacheRead": 0},
            ["input", "output", "cacheRead"])))
        self.assertEqual(totals["cache"]["eligibleAttempts"], 1)
        self.assertEqual(totals["cache"]["attemptCoverage"], 1.0)
        self.assertIsNone(totals["cache"]["hitRate"])
        self.assertIsNone(totals["cache"]["inputCoverage"])

    def test_a_missing_output_keeps_the_confirmed_input(self) -> None:
        totals = self.totals(self.base(attempt_record(
            "q1", 1, "failed", {"input": 100}, ["input"])))
        self.assertEqual(totals["incompleteAttempts"], 1)
        self.assertEqual(totals["tokens"]["input"]["observed"], 100)
        self.assertEqual(totals["tokens"]["input"]["finalAttempts"], 1)
        self.assertIsNone(totals["tokens"]["output"]["observed"])
        self.assertIsNone(totals["tokens"]["total"])

    def test_input_scope_covers_its_own_execution_and_its_turn(self) -> None:
        records = UsageScopeSnapshot.records()
        self.assertEqual(self.totals(records, request_id="r1")["attempts"], 4)
        self.assertEqual(self.totals(records)["attempts"], 5)
        scoped = usage.usage_view(records, 9, request_id="r1")
        self.assertEqual(scoped["scope"], {"channel": "ch", "sessionId": "s1",
                                           "requestId": "r1"})
        self.assertEqual(scoped["totals"]["tokens"]["input"]["observed"], 122)
        self.assertEqual(self.totals(records, request_id="r2")["attempts"], 1)

    def test_investigation_scope_binds_the_root_and_its_descendants(self) -> None:
        records = UsageScopeSnapshot.records()
        root = usage.usage_view(records, 9, request_id="r1",
                                investigation_ref=UsageScopeSnapshot.ROOT_A)
        self.assertEqual(root["scope"]["investigationRef"],
                         UsageScopeSnapshot.ROOT_A)
        self.assertEqual(root["totals"]["attempts"], 3)
        sibling = usage.usage_view(records, 9, request_id="r1",
                                   investigation_ref=UsageScopeSnapshot.ROOT_B)
        self.assertEqual(sibling["totals"]["attempts"], 1)

    def test_a_local_name_internal_key_or_foreign_scope_is_not_found(self) -> None:
        records = UsageScopeSnapshot.records()
        for reference in ("a", UsageScopeSnapshot.CHILD, UsageScopeSnapshot.MAIN,
                          "conversation:investigation:gone"):
            self.assert_code(
                "usage-scope-not-found", 404,
                lambda: usage.usage_view(records, 9, request_id="r1",
                                         investigation_ref=reference))
        self.assert_code("usage-scope-not-found", 404,
                         lambda: usage.usage_view(
                             records, 9, request_id="r2",
                             investigation_ref=UsageScopeSnapshot.ROOT_A))
        self.assert_code("usage-scope-not-found", 404,
                         lambda: usage.usage_view(records, 9, request_id="r9"))

    def test_an_input_that_never_ran_reports_an_empty_range(self) -> None:
        records = self.base()
        records["input:r3"] = {"requestId": "r3", "content": "task",
                               "status": "queued", "turnId": "t5"}
        records["turn:t5"] = {"turnId": "t5", "requestId": "r3",
                             "status": "queued"}
        totals = self.totals(records, request_id="r3")
        self.assertEqual((totals["attempts"], totals["incompleteAttempts"]), (0, 0))
        self.assertEqual(totals["tokens"]["total"], 0)

    def test_one_turn_can_be_read_through_two_overlapping_inputs(self) -> None:
        records = self.base(attempt_record("q1", **counts(4, 1)))
        records["input:r2"] = {"requestId": "r2", "content": "task",
                               "status": "accepted", "turnId": "t1"}
        self.assertEqual(self.totals(records, request_id="r1")["attempts"], 1)
        self.assertEqual(self.totals(records, request_id="r2")["attempts"], 1)

    def test_shared_turn_members_include_canonical_owners_child_turn(self):
        records = self.base(attempt_record("q1", **counts(4, 1)))
        records.update([
            input_record("steer", "accepted", turn_id="t1"),
            turn_record("child-turn", "r1"),
            conversation_record("conversation:child:t1:kid", "c2", parent="c0",
                                turn_id="child-turn", parent_key="conversation:main",
                                parent_turn_id="t1"),
            request_record("child", "r1", turn_id="child-turn",
                           conversation="conversation:child:t1:kid",
                           origin="child-interactive"),
            attempt_record("child", **counts(7, 2)),
        ])
        self.assertEqual(self.totals(records, request_id="steer"),
                         self.totals(records, request_id="r1"))
        self.assertEqual(self.totals(records, request_id="steer")["attempts"], 2)

    def test_main_without_parent_is_never_an_investigation_alias(self):
        records = self.base(attempt_record("q1", **counts(4, 1)))
        records["conversation:main"]["turnId"] = "t1"
        self.assert_code("usage-scope-not-found", 404, lambda: usage.usage_view(
            records, 9, request_id="r1", investigation_ref="conversation:main"))

    def test_invalid_request_owner_is_corrupt_even_for_session_totals(self):
        records = self.base(attempt_record("q1", **counts(4, 1)))
        records["request:q1"]["owner"] = {"submissionId": None}
        self.assert_corrupt(lambda: usage.usage_view(records, 9))

    def test_counted_owner_reference_damage_rejects_session_and_input(self):
        changes = [
            ("request:q1", {"owner": {"submissionId": "missing"}}),
            ("input:r1", {"requestId": "wrong"}),
            ("turn:t1", None),
            ("turn:t1", {"requestId": "other"}),
            ("conversation:main", None),
            ("conversation:main", {"key": "conversation:wrong"}),
        ]
        for key, patch in changes:
            with self.subTest(key=key, patch=patch):
                records = self.base(attempt_record("q1", **counts(4, 1)))
                if patch is None:
                    records.pop(key)
                else:
                    records[key].update(patch)
                for scope in ({}, {"request_id": "r1"}):
                    self.assert_corrupt(lambda: usage.usage_view(records, 9, **scope))
        records = self.base(attempt_record("q1", **counts(4, 1)))
        records["request:q2"]["owner"] = {"submissionId": "missing"}
        self.assertEqual(self.totals(records)["attempts"], 1)

    def test_counted_summary_and_frozen_parent_links_must_be_consistent(self):
        records = UsageScopeSnapshot.records()
        records["request:q2"]["owner"]["conversationKey"] = UsageScopeSnapshot.ROOT_B
        self.assert_corrupt(lambda: usage.usage_view(records, 9))
        records = UsageScopeSnapshot.records()
        records[UsageScopeSnapshot.CHILD]["parent"]["turnId"] = "missing"
        self.assert_corrupt(lambda: usage.usage_view(records, 9))
        records = UsageScopeSnapshot.records()
        records[UsageScopeSnapshot.ROOT_A].pop("turnId")
        self.assert_corrupt(lambda: usage.usage_view(
            records, 9, request_id="r1",
            investigation_ref=UsageScopeSnapshot.ROOT_A))

    def test_an_investigation_without_its_input_is_an_invalid_scope(self) -> None:
        records = UsageScopeSnapshot.records()
        self.assert_code("invalid-usage-scope", 400,
                         lambda: usage.usage_view(
                             records, 9,
                             investigation_ref=UsageScopeSnapshot.ROOT_A))
        for value in ("", 7):
            self.assert_code("invalid-usage-scope", 400,
                             lambda: usage.usage_view(records, 9,
                                                      request_id=value))

    def test_groupings_partition_the_same_attempts(self) -> None:
        records = UsageScopeSnapshot.records()
        view = usage.usage_view(records, 9)
        self.assertEqual([group["model"] for group in view["byModel"]],
                         ["a/x", "b/y", "c/z"])
        self.assertEqual([group["origin"] for group in view["byOrigin"]],
                         ["child-investigation", "interactive-turn",
                          "investigation"])
        self.assertEqual([group["purpose"] for group in view["byPurpose"]],
                         ["answer", "ask", "summary"])
        for group in view["byModel"] + view["byOrigin"] + view["byPurpose"]:
            self.assertEqual(set(group["usage"]),
                             {"attempts", "incompleteAttempts", "tokens", "cache"})
        for grouping in ("byModel", "byOrigin", "byPurpose"):
            self.assertEqual(
                sum(group["usage"]["attempts"] for group in view[grouping]),
                view["totals"]["attempts"])
        # 两条轴独立:同一 origin 下的采样按 purpose 分到多组
        self.assertEqual(
            [(group["origin"], group["usage"]["attempts"])
             for group in view["byOrigin"]],
            [("child-investigation", 1), ("interactive-turn", 1),
             ("investigation", 3)])
        self.assertEqual(
            [(group["purpose"], group["usage"]["attempts"])
             for group in view["byPurpose"]],
            [("answer", 3), ("ask", 1), ("summary", 1)])
        answer = next(group for group in view["byPurpose"]
                      if group["purpose"] == "answer")
        self.assertEqual(answer["usage"]["tokens"]["input"]["observed"], 108)

    def test_a_conflicting_committed_attempt_rejects_the_whole_read(self) -> None:
        conflict = self.base(
            attempt_record("q1", 1, "succeeded", {"input": 100, "cacheRead": 200},
                           ["input", "cacheRead"]),
            attempt_record("q2", 1, "succeeded", {"input": 5, "output": 5},
                           ["input", "output"]))
        self.assert_corrupt(lambda: usage.usage_view(conflict, 9))
        unreported = self.base(attempt_record("q1", 1, "succeeded",
                                              {"input": 100}, ["input", "output"]))
        self.assert_corrupt(lambda: usage.usage_view(unreported, 9))

    def test_metric_values_outside_the_contract_are_refused(self) -> None:
        for usage_values in ({"input": -1}, {"input": 1.5}, {"input": True},
                             {"input": usage.MAX_SAFE_INTEGER + 1},
                             {"input": float("nan")}, {"tokens": 1}):
            records = self.base(attempt_record("q1", 1, "succeeded", usage_values,
                                               []))
            self.assert_corrupt(lambda: usage.usage_view(records, 9))

    def test_json_integral_forms_are_the_same_integer(self) -> None:
        totals = self.totals(self.base(attempt_record(
            "q1", 1, "succeeded", {"input": 1.0, "output": 2e0},
            ["input", "output"])))
        self.assertEqual(totals["tokens"]["total"], 3)
        self.assertEqual(totals["tokens"]["input"]["observed"], 1)

    def test_a_sum_of_unsafe_integers_is_refused(self) -> None:
        records = self.base(
            attempt_record("q1", 1, "succeeded",
                           {"input": usage.MAX_SAFE_INTEGER}, ["input"]),
            attempt_record("q2", 1, "succeeded",
                           {"input": usage.MAX_SAFE_INTEGER}, ["input"]))
        self.assert_code("usage-overflow", 503,
                         lambda: usage.usage_view(records, 9))

    def test_an_attempt_without_its_request_is_damaged(self) -> None:
        records = snapshot(SESSION, attempt_record("q9", 1, "succeeded",
                                                   {"input": 1}, ["input"]))
        self.assert_corrupt(lambda: usage.usage_view(records, 9))


# ------------------------------------------------------------------- (purity)

class PurityTests(unittest.TestCase):

    def records(self) -> dict:
        """One snapshot exercising every read: previews, calls, attempts, trees."""
        child = dict(UsageScopeSnapshot.records()[UsageScopeSnapshot.CHILD],
                     generation=1)
        return snapshot(
            *UsageScopeSnapshot.records().items(),
            (UsageScopeSnapshot.CHILD, child),
            turn_record("t1", "r1", "running"),
            attempt_record("q2", 1, "failed", {"input": 10, "output": 2},
                           ["input", "output"]),
            call_record("c1", turn_id="t3", requestId="r2", prepared={"path": "a.txt"},
                        evidence={"value": {"rows": [1, 2]}}),
            ("message:c0:1", {"index": 1, "role": "assistant", "turnId": "t3",
                               "toolCalls": [{"callRef": "c1", "id": "c1",
                                              "name": "look", "arguments": "{}"}]}),
            ("message:c0:2", {"index": 2, "role": "tool", "turnId": "t3",
                               "callRef": "c1", "callId": "c1", "name": "look",
                               "isError": False}),
            attempt_record("q2", 2, "pending", {"input": 4}, []))

    def test_no_projection_changes_the_snapshot(self) -> None:
        records = self.records()
        before = copy.deepcopy(records)
        runtime = {"active_requests": ["q2"],
                   "active_tool_calls": ["c1"],
                   "partials": [{"requestRef": "q2", "attempt": 2,
                                 "blocks": [{"kind": "text", "text": "x"}]}]}
        activity.session_activity(records, 9, runtime=runtime)
        facts.tool_facts(records, 9, runtime=runtime,
                         scope={"requestId": "r2", "conversationId": "c0"})
        usage.usage_view(records, 9)
        usage.usage_view(records, 9, request_id="r1",
                         investigation_ref=UsageScopeSnapshot.ROOT_A)
        self.assertEqual(records, before)

    def test_projection_results_are_plain_independent_data(self) -> None:
        records = self.records()
        runtime = {"active_requests": ["q2"], "active_tool_calls": ["c1"],
                   "partials": [{"requestRef": "q2", "attempt": 2,
                                 "blocks": [{"kind": "text", "text": "x"}]}]}
        views = [activity.session_activity(records, 9, runtime=runtime),
                 facts.tool_facts(records, 9, runtime=runtime,
                                  scope={"requestId": "r2", "conversationId": "c0"}),
                 usage.usage_view(records, 9)]
        for view in views:
            json.dumps(view)
        item = views[1]["items"][0]
        records["call:c1"]["prepared"]["path"] = "b.txt"
        records["call:c1"]["evidence"]["value"]["rows"].append(3)
        self.assertEqual(item["prepared"], {"value": {"path": "a.txt"}})
        self.assertEqual(item["evidence"]["ref"]["bytes"],
                         len(stored_bytes({"rows": [1, 2]})))
        views[0]["partials"][0]["blocks"].append({"kind": "text", "text": "y"})
        self.assertEqual(len(runtime["partials"][0]["blocks"]), 1)

    def test_dto_field_names_match_the_shared_surface(self) -> None:
        records = self.records()
        activity_view = activity.session_activity(records, 9)
        page = facts.tool_facts(records, 9,
                                scope={"requestId": "r2", "conversationId": "c0"})
        usage_dto = usage.usage_view(records, 9)
        self.assertEqual(set(activity_view),
                         {"sessionId", "commitSeq", "conversations", "requests"})
        self.assertEqual(set(activity_view["requests"][0]),
                         {"requestRef", "origin", "purpose", "status",
                          "conversationId"})
        self.assertEqual(set(page), {"untilCommit", "items", "nextCursor"})
        self.assertEqual(set(page["items"][0]),
                         {"callRef", "name", "status", "turnId", "conversationId",
                          "prepared", "evidence"})
        self.assertEqual(set(usage_dto),
                         {"scope", "snapshot", "totals", "byModel", "byOrigin",
                          "byPurpose"})
        self.assertEqual(set(usage_dto["totals"]["tokens"]),
                         set(usage.FIELDS) | {"total"})
        self.assertEqual(set(usage_dto["totals"]["cache"]),
                         {"eligibleAttempts", "eligibleInputTokens", "hitTokens",
                          "hitRate", "attemptCoverage", "inputCoverage",
                          "nonReadInputTokens"})
        for view in (activity_view, page, usage_dto):
            self.assertNotIn("_", json.dumps(view))


if __name__ == "__main__":
    unittest.main()
