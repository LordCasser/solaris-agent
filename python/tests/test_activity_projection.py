"""F11 activity: pure fixed records and runtime, without Session or I/O."""

import copy
import json
import unittest

from solaris_agent import ServiceError
from solaris_agent.core.surface.activity import session_activity


MAIN = "conversation:main"
ROOT = "conversation:investigation:opaque-root"
CHILD = "conversation:child:root-turn:kid"


def base(kind="interactive"):
    return {"session": {"sessionId": "s", "channel": "ch", "kind": kind}}


def add_input(records, rid, *, status="accepted", turn=None, round=None):
    value = {"requestId": rid, "status": status, "content": "private-input"}
    if turn is not None:
        value["turnId"] = turn
    if round is not None:
        value["round"] = round
    records["input:" + rid] = value


def add_turn(records, tid, rid, status="running", **extra):
    records["turn:" + tid] = {
        "turnId": tid, "requestId": rid, "status": status, **extra}


def add_conversation(records, key, cid, *, turn=None, parent=None,
                     generation=None):
    value = {"key": key, "conversationId": cid}
    if turn is not None:
        value["turnId"] = turn
    if parent is not None:
        value["parent"] = parent
    if generation is not None:
        value["generation"] = generation
    records[key] = value


def add_request(records, ref, rid, *, turn=None, key=None, purpose="answer",
                origin="interactive-turn", attempts=(), **extra):
    records["request:" + ref] = {
        "requestRef": ref, "origin": origin, "purpose": purpose,
        "owner": {"submissionId": rid, "turnId": turn,
                  "conversationKey": key},
        "messages": [{"content": "private-model-body"}], **extra}
    for number, status in enumerate(attempts, 1):
        records[f"attempt:{ref}:{number}"] = {
            "requestRef": ref, "number": number, "status": status}


def main_records(status="running"):
    records = base()
    add_input(records, "r", turn="t")
    add_turn(records, "t", "r", status)
    add_conversation(records, MAIN, "main")
    return records


def investigation_records():
    records = base("workflow")
    add_input(records, "r")
    add_turn(records, "root-turn", "r")
    add_turn(records, "child-turn", "r")
    add_conversation(records, ROOT, "root", turn="root-turn")
    add_conversation(
        records, CHILD, "child", turn="child-turn", generation=1,
        parent={"conversationKey": ROOT, "conversationId": "root",
                "turnId": "root-turn"})
    return records


class ActivityProjectionTests(unittest.TestCase):
    def error(self, records, code="corrupt-session", status=503, **query):
        with self.assertRaises(ServiceError) as caught:
            session_activity(records, 9, **query)
        self.assertEqual((caught.exception.code, caught.exception.status),
                         (code, status))

    def test_empty_main_and_generation_have_no_invented_turn_or_conversation(self):
        records = base()
        add_conversation(records, MAIN, "main")
        self.assertEqual(session_activity(records, 2), {
            "sessionId": "s", "commitSeq": 2, "requests": [],
            "conversations": [{"conversationId": "main",
                               "parentConversationId": None, "turnId": None,
                               "generation": 0, "status": "idle",
                               "activity": "idle", "modelCalls": 0,
                               "toolCalls": 0, "lastEventAt": None}]})
        direct = base("generation")
        add_input(direct, "r")
        add_request(direct, "q", "r", origin="generation")
        view = session_activity(direct, 1)
        self.assertEqual(view["conversations"], [])
        self.assertIsNone(view["requests"][0]["conversationId"])

    def test_main_uses_open_then_last_included_in_insertion_order_without_child(self):
        records = main_records("completed")
        add_input(records, "a-later", turn="later")
        add_turn(records, "later", "a-later", "completed")
        add_turn(records, "child-turn", "r", "running")
        add_conversation(
            records, CHILD, "child", turn="child-turn", generation=1,
            parent={"conversationKey": MAIN, "conversationId": "main",
                    "turnId": "t"})
        rows = session_activity(records, 1)["conversations"]
        main = next(row for row in rows if row["conversationId"] == "main")
        self.assertEqual((main["turnId"], main["status"], main["activity"]),
                         ("later", "completed", "idle"))
        records["turn:t"]["status"] = "running"
        main = next(row for row in session_activity(records, 1)["conversations"]
                    if row["conversationId"] == "main")
        self.assertEqual((main["turnId"], main["status"]), ("t", "blocked"))
        live = session_activity(records, 1, runtime={"active_turns": ["t"]})
        main = next(row for row in live["conversations"]
                    if row["conversationId"] == "main")
        self.assertEqual((main["status"], main["activity"]),
                         ("working", "waiting"))

    def test_root_ref_and_child_parent_generation_and_direct_request(self):
        records = investigation_records()
        add_request(records, "root-q", "r", turn="root-turn", key=ROOT,
                    origin="investigation", attempts=["pending"])
        add_request(records, "child-q", "r", turn="child-turn", key=CHILD,
                    origin="child-investigation", attempts=["succeeded"])
        add_request(records, "direct", "r", origin="investigation")
        rows = {row["conversationId"]: row for row in
                session_activity(records, 2)["conversations"]}
        self.assertEqual(rows["root"]["investigationRef"], ROOT)
        self.assertEqual((rows["root"]["parentConversationId"],
                          rows["root"]["generation"]), (None, 0))
        self.assertEqual((rows["child"]["parentConversationId"],
                          rows["child"]["generation"]), ("root", 1))
        self.assertNotIn("investigationRef", rows["child"])
        scoped = session_activity(records, 2, conversation_id="root")
        self.assertEqual([q["requestRef"] for q in scoped["requests"]], ["root-q"])
        self.assertEqual(len(scoped["conversations"]), 1)

    def test_current_turn_counts_unique_attempts_all_purposes_and_callrefs(self):
        records = main_records()
        for purpose in ("answer", "ask", "summary"):
            extra = {"summaryFor": "answer"} if purpose == "summary" else {}
            add_request(records, purpose, "r", turn="t", key=MAIN,
                        purpose=purpose, attempts=["failed", "pending"], **extra)
        records["attempt:answer"] = {
            "requestRef": "answer", "number": 2, "status": "pending"}
        add_turn(records, "old", "r", "completed")
        for ref, turn in (("tool", "t"), ("old-tool", "old")):
            records["call:" + ref] = {"callRef": ref, "turnId": turn,
                                      "name": "look", "status": "running"}
        records["turn:t"].update(modelCalls=900, toolCalls=800)
        view = session_activity(records, 3, runtime={
            "active_turns": ["t"], "active_requests": ["ask"],
            "active_tool_calls": ["tool"]})
        self.assertEqual((view["conversations"][0]["modelCalls"],
                          view["conversations"][0]["toolCalls"],
                          view["conversations"][0]["activity"]), (6, 1, "model"))
        statuses = {q["requestRef"]: q["status"] for q in view["requests"]}
        self.assertEqual(statuses, {"answer": "unknown", "ask": "running",
                                    "summary": "unknown"})

    def test_terminal_blocked_and_local_activity_priorities(self):
        records = main_records()
        add_request(records, "q", "r", turn="t", key=MAIN,
                    attempts=["pending"])
        records["call:tool"] = {
            "callRef": "tool", "turnId": "t", "name": "look",
            "status": "running", "dispatchStarted": True,
            "rawArguments": "invalid-private-args", "result": "private-result"}
        runtime = {"active_turns": ["t"], "active_tool_calls": ["tool"]}
        self.assertEqual(session_activity(records, 1, runtime=runtime)
                         ["conversations"][0]["activity"], "tool")
        for patch in ({"dispatchStarted": False},
                      {"name": "conversation_observe",
                       "prepared": {"wait": True}},
                      {"name": "conversation_message",
                       "prepared": {"mode": "ask"}}):
            call = records["call:tool"].copy()
            records["call:tool"].update(patch)
            self.assertEqual(session_activity(records, 1, runtime=runtime)
                             ["conversations"][0]["activity"], "waiting")
            records["call:tool"] = call
        self.assertEqual(session_activity(records, 1)["conversations"][0]
                         ["activity"], "waiting")
        records["turn:t"]["status"] = "blocked"
        runtime["active_requests"] = ["q"]
        row = session_activity(records, 1, runtime=runtime)["conversations"][0]
        self.assertEqual((row["status"], row["activity"]), ("blocked", "model"))
        for status in ("completed", "cancelled", "failed"):
            records["turn:t"]["status"] = status
            row = session_activity(records, 1, runtime=runtime)["conversations"][0]
            self.assertEqual((row["status"], row["activity"]), (status, "idle"))

    def test_request_success_stop_failure_and_current_retry(self):
        records = main_records("cancelled")
        for ref, attempts in (("done", ["succeeded", "pending"]),
                              ("stopped", ["pending"]), ("new", [])):
            add_request(records, ref, "r", turn="t", key=MAIN, attempts=attempts)
        add_request(records, "result", "r", turn="t", key=MAIN,
                    result={"text": "private-response"})
        statuses = {q["requestRef"]: q["status"] for q in
                    session_activity(records, 1)["requests"]}
        self.assertEqual(statuses, {"done": "completed", "stopped": "cancelled",
                                    "new": "cancelled", "result": "completed"})
        records["turn:t"]["status"] = "failed"
        records["attempt:stopped:1"]["status"] = "failed"
        statuses = {q["requestRef"]: q["status"] for q in
                    session_activity(records, 1)["requests"]}
        self.assertEqual((statuses["stopped"], statuses["new"]),
                         ("failed", "pending"))
        records["attempt:stopped:2"] = {
            "requestRef": "stopped", "number": 2, "status": "pending"}
        view = session_activity(records, 1, runtime={"active_requests": ["stopped"]})
        self.assertEqual(next(q for q in view["requests"]
                              if q["requestRef"] == "stopped")["status"], "unknown")
        records["turn:t"]["status"] = "running"
        view = session_activity(records, 1, runtime={"active_requests": ["stopped"]})
        self.assertEqual(next(q for q in view["requests"]
                              if q["requestRef"] == "stopped")["status"], "running")

    def test_last_event_uses_saved_times_only_in_this_turn(self):
        records = main_records()
        add_request(records, "q", "r", turn="t", key=MAIN, attempts=["pending"])
        self.assertIsNone(session_activity(records, 1)["conversations"][0]
                          ["lastEventAt"])
        records["turn:t"]["startedAt"] = "2026-01-01T01:00:00+01:00"
        records["request:q"]["frozenAt"] = "2026-01-01T00:00:02Z"
        records["attempt:q:1"]["startedAt"] = "2026-01-01T00:00:03Z"
        records["message:main:7"] = {"index": 7, "turnId": "t",
                                      "createdAt": "2026-01-01T00:00:04Z",
                                      "content": "private-message"}
        records["message:other:1"] = {"index": 1, "turnId": "other",
                                       "createdAt": "2099-01-01T00:00:00Z"}
        self.assertEqual(session_activity(records, 1)["conversations"][0]
                         ["lastEventAt"], "2026-01-01T00:00:04Z")
        records["attempt:q:1"]["finishedAt"] = "2026-01-01T00:00:05Z"
        self.assertEqual(session_activity(records, 1)["conversations"][0]
                         ["lastEventAt"], "2026-01-01T00:00:05Z")

    def test_loop_only_shows_active_or_recent_original_input(self):
        records = base("loop")
        for ordinal, rid in ((1, "z-first"), (2, "a-second")):
            add_input(records, rid, round=ordinal)
            tid = f"t{ordinal}"
            add_turn(records, tid, rid, "completed")
            key = ROOT + str(ordinal)
            add_conversation(records, key, f"c{ordinal}", turn=tid)
            add_request(records, f"q{ordinal}", rid, turn=tid, key=key,
                        origin="loop-round", attempts=["succeeded"])
            add_request(records, f"direct{ordinal}", rid, origin="loop-round")
        records["loop"] = {"active": "z-first"}
        active = session_activity(records, 1)
        self.assertEqual([c["conversationId"] for c in active["conversations"]],
                         ["c1"])
        self.assertEqual({q["requestRef"] for q in active["requests"]},
                         {"q1", "direct1"})
        records["loop"]["active"] = None
        recent = session_activity(records, 1)
        self.assertEqual([c["conversationId"] for c in recent["conversations"]],
                         ["c2"])
        self.error(records, "conversation-not-found", 404, conversation_id="c1")

    def test_recovery_preserves_old_request_id_and_frozen_child_parent(self):
        records = investigation_records()
        add_request(records, "old-q", "r", turn="root-turn", key=ROOT,
                    origin="investigation", attempts=["failed"])
        add_request(records, "child-q", "r", turn="child-turn", key=CHILD,
                    origin="child-investigation", attempts=["succeeded"])
        records["message:root:1"] = {
            "index": 1, "turnId": "root-turn", "content": "private-opening"}
        add_turn(records, "new-turn", "r")
        add_conversation(records, ROOT, "new-root", turn="new-turn")
        add_request(records, "new-q", "r", turn="new-turn", key=ROOT,
                    origin="investigation", attempts=["pending"])
        view = session_activity(records, 1)
        by_ref = {q["requestRef"]: q for q in view["requests"]}
        self.assertEqual((by_ref["old-q"]["conversationId"],
                          by_ref["new-q"]["conversationId"]), ("root", "new-root"))
        by_cid = {c["conversationId"]: c for c in view["conversations"]}
        self.assertEqual(set(by_cid), {"new-root", "child"})
        self.assertEqual(by_cid["child"]["parentConversationId"], "root")
        self.error(records, "conversation-not-found", 404, conversation_id="root")
        records.pop(CHILD)
        records.pop("request:child-q")
        records.pop("attempt:child-q:1")
        self.assertEqual(next(q for q in session_activity(records, 1)["requests"]
                              if q["requestRef"] == "old-q")["conversationId"],
                         "root")
        records["message:ambiguous:1"] = {"index": 1, "turnId": "root-turn"}
        self.error(records)
        records.pop("message:ambiguous:1")
        records.pop("message:root:1")
        self.error(records)

    def test_partials_bind_the_original_attempt_and_committed_identity(self):
        records = main_records()
        add_request(records, "q", "r", turn="t", key=MAIN,
                    attempts=["pending", "pending"])
        preview = {"requestRef": "q", "attempt": 2, "conversationId": "main",
                   "turnId": "t", "blocks": [{"kind": "text", "text": "draft"}]}
        for patch in ({"attempt": 1}, {"conversationId": "wrong"},
                      {"turnId": "wrong"}, {"conversationId": None},
                      {"requestRef": "gone"}):
            self.assertNotIn("partials", session_activity(
                records, 1, runtime={"partials": [{**preview, **patch}]}))
        before = copy.deepcopy(records)
        runtime = {"active_requests": ["q"], "partials": [preview]}
        view = session_activity(records, 1, runtime=runtime)
        self.assertEqual(view["partials"], [preview])
        view["partials"][0]["blocks"].append({"kind": "text", "text": "changed"})
        self.assertEqual(records, before)
        self.assertEqual(len(preview["blocks"]), 1)
        # 保留资格归持有进程;投影不再以 pending/running/dispatch active 或
        # owner 生命周期为必要条件,只核对原 attempt 身份与未失效 owner 身份。
        for status in ("cancelled", "completed", "failed"):
            records["turn:t"]["status"] = status
            self.assertEqual(session_activity(
                records, 1, runtime=runtime)["partials"], [preview])
        records["turn:t"]["status"] = "running"
        records["attempt:q:1"]["status"] = "succeeded"
        self.assertEqual(session_activity(
            records, 1, runtime=runtime)["partials"], [preview])
        records["attempt:q:1"]["status"] = "failed"
        records["attempt:q:2"]["status"] = "failed"
        self.assertEqual(session_activity(
            records, 1, runtime=runtime)["partials"], [preview])

    def test_request_status_still_needs_unfinished_active_owner(self):
        for owner_status, active, expected in (
                ("completed", ["q"], "unknown"),
                ("failed", ["q"], "unknown"),
                ("running", [], "unknown"),
                ("running", ["q"], "running"),
                ("cancelled", ["q"], "cancelled")):
            with self.subTest(owner_status=owner_status, active=active):
                records = main_records(owner_status)
                add_request(records, "q", "r", turn="t", key=MAIN,
                            attempts=["pending"])
                preview = {"requestRef": "q", "attempt": 1,
                           "conversationId": "main", "turnId": "t", "blocks": []}
                runtime = {"active_requests": active, "partials": [preview]}
                view = session_activity(records, 1, runtime=runtime)
                self.assertEqual(view["requests"][0]["status"], expected)
                # 预览投影不再要求 running/active:原 attempt 身份匹配即交付。
                self.assertEqual(view["partials"], [preview])
                records["attempt:q:1"]["status"] = "succeeded"
                view = session_activity(records, 1, runtime=runtime)
                self.assertEqual(view["requests"][0]["status"], "completed")
                # 已收尾 attempt 的保留草稿仍沿原身份投影,移除由持有进程决定。
                self.assertEqual(view["partials"], [preview])

    def test_scope_and_no_payload_fields(self):
        records = main_records()
        add_request(records, "q", "r", turn="t", key=MAIN,
                    attempts=["succeeded"], result={"text": "private-result"})
        records["call:tool"] = {
            "callRef": "tool", "turnId": "t", "status": "succeeded",
            "name": "look", "rawArguments": "private-args",
            "prepared": {"preparedRef": "not-read"},
            "evidence": {"artifactRef": "not-read"}}
        view = session_activity(records, 1, conversation_id="main")
        text = json.dumps(view)
        for forbidden in ("private-", "role", "owner", "body", "rawArguments",
                          "preparedRef", "artifactRef", "inputs"):
            self.assertNotIn(forbidden, text)
        for scope in ("", 1, [], {}):
            self.error(records, "invalid-activity-scope", 400,
                       conversation_id=scope)
        self.error(records, "conversation-not-found", 404, conversation_id="gone")

    def test_missing_owner_turn_and_child_generation_are_corrupt(self):
        records = main_records()
        add_request(records, "q", "r", turn="missing", key=MAIN)
        self.error(records)
        records = investigation_records()
        records[CHILD].pop("generation")
        self.error(records)
        records = investigation_records()
        records[CHILD]["parent"]["conversationId"] = "wrong"
        self.error(records)


if __name__ == "__main__":
    unittest.main()
