"""Projection of an in-turn interrupt: pages, scopes, and rewind qualification.

These cases read committed records. They do not admit, claim, or sample.
"""

import unittest
from types import SimpleNamespace
from unittest import mock

from solaris_agent import ServiceError
from solaris_agent.core.context.compaction import (
    source_messages, summary_material, summary_references)
from solaris_agent.core.context.messages import build_interactive_messages
from solaris_agent.core.recall.recall import (
    recall_candidate_messages, recall_units)
from solaris_agent.core.surface import activity, fact_scope, inputs, usage
from solaris_agent.core.surface.views import INTERRUPT_NOTE, message_page
from solaris_agent.core.surface.views import session_view
from solaris_agent.session import branches, commit, history, interactive, watch

from .test_surface_projections import (
    SESSION, attempt_record, conversation_record, input_record, request_record,
    snapshot, turn_record)


NOTE = {
    "index": 2, "role": "system", "kind": "interrupt",
    "content": INTERRUPT_NOTE, "requestId": "r1", "turnId": "t1",
}


def _messages():
    return [
        {"index": 0, "role": "system", "content": "prefix"},
        {"index": 1, "role": "user", "content": "before", "turnId": "t1"},
        dict(NOTE),
        {"index": 3, "role": "assistant", "content": "after", "turnId": "t1"},
    ]


class InterruptProjectionTests(unittest.TestCase):
    def test_public_page_projects_the_note_once_at_its_index(self):
        first = message_page(_messages(), 0, 1)
        self.assertEqual(first["messages"], [_messages()[1]])
        self.assertEqual(first["nextCursor"], 2)
        second = message_page(_messages(), first["nextCursor"], 1)
        self.assertEqual(second["messages"], [{
            "index": 2, "role": "system", "kind": "interrupt",
            "content": INTERRUPT_NOTE, "requestId": "r1", "turnId": "t1",
        }])
        self.assertEqual(second["nextCursor"], 3)
        self.assertEqual(
            [item["index"] for item in message_page(_messages(), 0, 10)["messages"]],
            [1, 2, 3])

    def test_a_malformed_note_is_corrupt_and_other_system_slots_stay_private(self):
        broken = {**NOTE, "content": "other"}
        with self.assertRaises(ServiceError) as caught:
            message_page([broken], 0, 10)
        self.assertEqual(caught.exception.code, "corrupt-session")
        page = message_page(
            [{"index": 4, "role": "system", "content": "hidden"}], 0, 10)
        self.assertEqual(page["messages"], [])

    def test_model_summary_recall_and_sources_drop_the_note_without_renumbering(self):
        messages = _messages()
        built = build_interactive_messages(messages)
        self.assertEqual([item["index"] for item in built], [0, 1, 3])
        span = {"historyId": "c0", "from": 1, "to": 4}
        self.assertNotIn("message:c0:2", summary_references(messages, "c0", span))
        self.assertEqual(
            [item["index"] for item in summary_material(messages)], [0, 1, 3])
        units = recall_units(
            messages, span,
            {"instance": "i", "branch": "b", "conversation": "c0",
             "adoption": "s"})
        self.assertEqual(
            [item["index"] for unit in units for item in unit["items"]], [3])
        frozen = build_interactive_messages(messages)
        selected = source_messages({}, messages, frozen, "c0")
        self.assertEqual([item["index"] for item in selected], [0, 1, 3])

    def test_a_recall_locator_on_a_note_is_corrupt(self):
        records = {"request:rec": {"purpose": "recall", "recallFor": {
            "callRef": "call", "answerRef": "ans", "query": "q",
            "status": "matches", "cap": 1,
            "candidates": [{
                "ref": "ref-1", "messageId": "m2", "role": "assistant",
                "index": 2}],
        }}}
        note = {"index": 2, "role": "assistant", "kind": "interrupt",
                "content": INTERRUPT_NOTE}
        with self.assertRaises(ServiceError) as caught:
            recall_candidate_messages(records, [note], "call", "rec")
        self.assertEqual(caught.exception.code, "corrupt-session")

    def test_history_authorization_does_not_read_the_note_as_a_source(self):
        class Session:
            def _check(self, action):
                self.action = action

            def _check_tool(self, *args, **kwargs):
                raise AssertionError("interrupt note is not a source")

        note = {**NOTE, "toolCalls": [{"callRef": "hidden"}]}
        view = SimpleNamespace(records={
            "conversation:main": {"conversationId": "c0",
                                  "key": "conversation:main"}})
        session = Session()
        history.authorize(session, view, "conversation:main", [note])
        self.assertEqual(session.action, "read")

    def test_pending_view_is_accepted_without_output_or_a_local_sample(self):
        records = snapshot(
            SESSION,
            input_record("p", "pending", turn_id="t1"),
            input_record("r1", "accepted", turn_id="t1"),
            turn_record("t1", "r1", "completed"),
            ("turn:t1", {"turnId": "t1", "requestId": "r1",
                         "status": "completed", "output": {"text": "done"}}))
        # input_record and turn_record both write turn:t1; keep the terminal.
        records["turn:t1"] = {"turnId": "t1", "requestId": "r1",
                              "status": "completed", "output": {"text": "done"}}
        view = inputs.input_view(
            records, 4, request_id="p", content_version="v", history_head="h")
        self.assertEqual(view["status"], "accepted")
        self.assertEqual(view["delivery"], "pending")
        self.assertEqual(view["progress"], {"phase": "pending"})
        self.assertEqual(view["turnId"], "t1")
        self.assertIs(view["cancelRequested"], False)
        self.assertNotIn("output", view)

    def test_pending_and_unclaimed_discard_have_empty_usage_and_no_fact_turn(self):
        records = snapshot(
            SESSION,
            input_record("r1", "accepted", turn_id="t1"),
            input_record("p", "pending", turn_id="t1"),
            input_record("d", "discarded", turn_id="t1"),
            turn_record("t1", "r1", "running"),
            conversation_record("conversation:main", "c0", turn_id="t1"),
            request_record("q1", "r1", turn_id="t1",
                           conversation="conversation:main"),
            attempt_record("q1", 1, "cancelled",
                           {"input": 4, "output": 2}, ["input", "output"]))
        cancelled = usage.usage_view(records, 5, request_id="r1")["totals"]
        self.assertEqual(cancelled["attempts"], 1)
        self.assertEqual(cancelled["incompleteAttempts"], 0)
        self.assertEqual(cancelled["tokens"]["input"]["observed"], 4)
        self.assertEqual(cancelled["tokens"]["output"]["observed"], 2)
        pending = usage.usage_view(records, 5, request_id="p")["totals"]
        self.assertEqual(pending["attempts"], 0)
        discarded = usage.usage_view(records, 5, request_id="d")["totals"]
        self.assertEqual(discarded["attempts"], 0)
        scope = {"requestId": "p", "conversationId": "c0"}
        with self.assertRaises(ServiceError) as caught:
            fact_scope.selected_calls(records, scope)
        self.assertEqual(caught.exception.code, "investigation-forbidden")

    def test_cancelled_attempt_is_not_running_and_its_preview_is_hidden(self):
        records = snapshot(
            SESSION,
            input_record("r1", "accepted", turn_id="t1"),
            input_record("p", "pending", turn_id="t1"),
            turn_record("t1", "r1", "running"),
            conversation_record("conversation:main", "c0", turn_id="t1"),
            request_record("q1", "r1", turn_id="t1",
                           conversation="conversation:main"),
            attempt_record("q1", 1, "cancelled",
                           {"input": 4, "output": 2}, ["input", "output"]))
        records["interrupt:q1:1"] = {"requestRef": "q1", "attempt": 1}
        preview = {"requestRef": "q1", "attempt": 1,
                   "blocks": [{"kind": "text", "text": "old"}]}
        view = activity.session_activity(
            records, 6, runtime={"active_requests": ["q1"],
                                 "partials": [preview]})
        self.assertEqual(view["requests"][0]["status"], "cancelled")
        self.assertNotIn("partials", view)
        cold = activity.session_activity(records, 6)
        self.assertEqual(cold["requests"][0]["status"], "cancelled")
        self.assertNotIn("partials", cold)

    def test_only_interactive_declares_interrupt_in_turn(self):
        interactive_view = session_view("s", "chat", "interactive", "open", "t")
        workflow_view = session_view("s", "flow", "workflow", "open", "t")
        self.assertIs(interactive_view["capabilities"]["interruptInTurn"], True)
        self.assertIs(workflow_view["capabilities"]["interruptInTurn"], False)

    def test_watch_keeps_the_note_and_gates_deltas_and_drafts(self):
        message = dict(NOTE)
        key = "message:c0:2"
        host = SimpleNamespace(_interactive=True, _request_id="r1")
        host._conversation = lambda view, captured: "c0"
        notice = SimpleNamespace(changed_ids=(key,))
        physical = {key: message}
        captured = SimpleNamespace(view=SimpleNamespace(records=physical))
        selected = watch._InputWatch._select_messages(
            host, notice, physical, {"turnId": "t1"}, captured)
        self.assertEqual(selected, (2,))
        event = SimpleNamespace(
            main_answer=True, turn_id="t1",
            delta={"requestRef": "q1", "attempt": 1, "text": "x"})
        records = {"input:r1": {"status": "pending", "turnId": "t1"}}
        host._session = SimpleNamespace(
            _journal=SimpleNamespace(records=records))
        host._delta_invalidated = lambda event: watch._Watch._delta_invalidated(
            host, event)
        self.assertIs(
            watch._InputWatch._accepts_delta(host, event), False)
        records["input:r1"]["status"] = "included"
        self.assertIs(watch._InputWatch._accepts_delta(host, event), True)
        records["input:r1"]["status"] = "accepted"
        self.assertIs(watch._InputWatch._accepts_delta(host, event), True)
        records["interrupt:q1:1"] = {}
        self.assertIs(watch._InputWatch._accepts_delta(host, event), False)
        host._view = {"delivery": "pending", "turnId": "t1"}
        self.assertIsNone(watch._InputWatch._turn_partial(host))

    def test_pending_is_open_work_and_blocks_a_safe_point(self):
        records = {"input:p": {"status": "pending", "requestId": "p",
                               "turnId": "t1"}}
        session = SimpleNamespace(
            _journal=SimpleNamespace(records=records), _closing=None)
        self.assertEqual(branches.open_work(session)["unsettled_inputs"], 1)
        self.assertIs(commit._point_ready("interactive", records), False)

    def test_reentry_on_the_same_branch_reports_busy_before_stale(self):
        records = {
            "input:p": {"status": "pending", "requestId": "p", "turnId": "t1"},
        }
        session = SimpleNamespace(
            _journal=SimpleNamespace(records=records), _closing=None)
        moved = {"current": {"branchId": "b", "head": "h2"},
                 "branches": {"b": {"head": "h2"}, "c": {"head": "h9"}}}
        with self.assertRaises(ServiceError) as busy:
            branches._current_after_callback(session, moved, "b", "h1", True)
        self.assertEqual(busy.exception.code, "rewind-busy")
        idle = SimpleNamespace(
            _journal=SimpleNamespace(records={}), _closing=None)
        with self.assertRaises(ServiceError) as stale:
            branches._current_after_callback(idle, moved, "b", "h1", True)
        self.assertEqual(stale.exception.code, "stale-branch")
        with self.assertRaises(ServiceError) as other:
            branches._current_after_callback(session, moved, "c", "h9", False)
        self.assertEqual(other.exception.code, "stale-branch")

    def test_preserve_scans_do_not_promote_or_discard_pending(self):
        pending = {"requestId": "p", "status": "pending", "turnId": "t1",
                   "branchId": "b", "content": "stop that"}
        queued = {"requestId": "q", "status": "queued", "branchId": "b",
                  "content": "later"}
        session = SimpleNamespace(
            _inputs={"p": pending, "q": queued},
            _turns={"t1": {"turnId": "t1", "status": "completed"}},
            _journal=SimpleNamespace(records={"current": {"branchId": "b"}}))
        batch = []
        staged = interactive.stage_discards(session, batch, "cancelled")
        self.assertEqual([item["requestId"] for item in staged], ["q"])
        self.assertEqual(pending["status"], "pending")
        called = []
        with mock.patch.object(
                interactive, "promote",
                side_effect=lambda _session, record: called.append(
                    record["requestId"])):
            self.assertIs(interactive.resume_queue(session), True)
        self.assertEqual(called, ["q"])


if __name__ == "__main__":
    unittest.main()
