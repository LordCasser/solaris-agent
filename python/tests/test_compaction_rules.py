"""Compaction rule layer (F10-1): closed ranges, summary input, adoption, records."""

import copy
import unittest

from solaris_agent import ServiceError
from solaris_agent.core.context import compaction
from solaris_agent.llm import estimate_input_tokens

CONVERSATION = "c1"


def _assistant(turn_id, content="done", calls=None) -> dict:
    """One committed assistant message, optionally carrying raw tool calls."""
    message = {"role": "assistant", "content": content, "turnId": turn_id}
    if calls:
        message["toolCalls"] = [{"callRef": ref, "id": call_id, "name": "look",
                                 "arguments": "{}"}
                                for call_id, ref in calls]
    return message


def _tool(turn_id, call_id, ref) -> dict:
    """One paired tool receipt for a call the assistant declared."""
    return {"role": "tool", "content": "ok", "turnId": turn_id,
            "callId": call_id, "callRef": ref, "name": "look", "isError": False}


def _messages() -> list:
    """A prefix plus three turns: t1 plain, t2 one paired call, t3 still open.

    Turns t1 and t2 are terminal; t3 is the current input whose assistant
    message declares `p2` and has no receipt yet, so a cut must stop before it.
    """
    return [dict(message, index=index) for index, message in enumerate([
        {"role": "system", "content": "prefix", "index": 0},
        {"role": "user", "content": "first task", "turnId": "t1", "index": 1},
        _assistant("t1"),
        {"role": "user", "content": "second task", "turnId": "t2", "index": 3},
        _assistant("t2", calls=[("p1", "r1")]),
        _tool("t2", "p1", "r1"),
        {"role": "user", "content": "current input", "turnId": "t3", "index": 6},
        _assistant("t3", calls=[("p2", "r2")]),
    ])]


SETTLED = {"t1", "t2"}


def _range(**overrides):
    """The design's closed range over `_messages`, scanned with a small tail."""
    arguments = {"keep_recent": 1, "closed_turns": SETTLED}
    arguments.update(overrides)
    messages = [dict(message, index=index) for index, message in
                enumerate(arguments.pop("messages", _messages()))]
    conversation = arguments.pop("conversation_id", CONVERSATION)
    return compaction.closed_range(messages, conversation, **arguments)


def _summary_text(sections=None, extra="") -> str:
    """One structurally valid candidate body over the five fixed headings."""
    bodies = sections or ["task", "facts", "actions", "open", "position"]
    lines = []
    for heading, body in zip(compaction.HEADINGS, bodies):
        lines.append(heading)
        lines.append(body)
    return "\n".join(lines) + extra


class _Case(unittest.TestCase):
    def _assert_code(self, code, status, call) -> None:
        with self.assertRaises(ServiceError) as caught:
            call()
        self.assertEqual((caught.exception.code, caught.exception.status),
                         (code, status))

    def _assert_corrupt(self, records) -> None:
        self._assert_code("corrupt-session", 503,
                          lambda: compaction.checked_compactions(records))


class BudgetTest(_Case):
    def test_budget_subtracts_output_and_headroom(self):
        self.assertEqual(compaction.input_budget(200000, 8192, 10000), 181808)

    def test_budget_rejects_a_window_with_no_input_room(self):
        for window, output, headroom in ((100, 100, 0), (100, 1, 99), (100, 1, 100)):
            self._assert_code("invalid-limits", 400,
                              lambda w=window, o=output, h=headroom:
                              compaction.input_budget(w, o, h))

    def test_budget_rejects_declared_shapes(self):
        for window, output, headroom in ((0, 1, 0), (-1, 1, 0), (10, 0, 0),
                                         (10, 1, -1), (10, 1, 1.5), (True, 1, 0)):
            self._assert_code("invalid-limits", 400,
                              lambda w=window, o=output, h=headroom:
                              compaction.input_budget(w, o, h))

    def test_estimate_equal_to_budget_is_not_dispatchable(self):
        budget = compaction.input_budget(1000, 100, 100)
        self.assertFalse(compaction.fits(budget, budget))
        self.assertTrue(compaction.fits(budget - 1, budget))
        self.assertFalse(compaction.fits(budget + 1, budget))


class ClosedRangeTest(_Case):
    def test_range_covers_only_terminal_turns(self):
        span = _range()
        direct = _range()
        self.assertEqual((direct["from"], direct["to"]), (1, 6))
        messages = _messages()
        covered = {message["turnId"] for message in messages[direct["from"]:direct["to"]]}
        self.assertEqual(covered, SETTLED)
        self.assertNotIn("t3", covered)
        self.assertEqual(span, direct)

    def test_range_stops_before_a_turn_that_is_not_terminal(self):
        messages = [{"role": "system", "content": "prefix", "index": 0},
                    {"role": "user", "content": "first task", "turnId": "t1"},
                    _assistant("t1"),
                    {"role": "user", "content": "second task", "turnId": "t2"},
                    _assistant("t2"),
                    {"role": "user", "content": "third task", "turnId": "t3"},
                    _assistant("t3")]
        span = _range(messages=messages, closed_turns={"t1", "t3"})
        self.assertEqual((span["from"], span["to"]), (1, 3))

    def test_range_does_not_split_an_open_call(self):
        messages = _messages()
        span = _range(messages=messages, closed_turns=SETTLED | {"t3"})
        self.assertEqual((span["from"], span["to"]), (1, 6))
        for cut in (span["to"],):
            pending = {call["id"] for message in messages[span["from"]:cut]
                       for call in message.get("toolCalls") or ()}
            pending -= {message["callId"] for message in messages[span["from"]:cut]
                        if message.get("role") == "tool"}
            self.assertEqual(pending, set())

    def test_range_extends_once_the_call_is_paired(self):
        messages = _messages() + [_tool("t3", "p2", "r2")]
        span = _range(messages=messages, closed_turns=SETTLED | {"t3"})
        self.assertEqual((span["from"], span["to"]), (1, 9))

    def test_unpaired_receipt_is_corruption(self):
        messages = _messages() + [_tool("t3", "p9", "r9")]
        self._assert_code("corrupt-session", 503,
                          lambda: _range(messages=messages,
                                         closed_turns=SETTLED | {"t3"}))

    def test_tail_budget_falls_back_to_a_shorter_range(self):
        messages = _messages()
        keep = estimate_input_tokens({"messages": messages[6:]})
        self.assertEqual(_range(messages=messages, keep_recent=keep)["to"], 6)
        self.assertEqual(_range(messages=messages, keep_recent=keep + 1)["to"], 3)

    def test_no_legal_cut_reports_nothing(self):
        messages = _messages()
        keep = estimate_input_tokens({"messages": messages[1:]})
        self.assertIsNone(_range(messages=messages, keep_recent=keep))

    def test_range_names_identities_not_new_records(self):
        span = _range()
        self.assertEqual(set(span), {"historyId", "from", "to",
                                     "fromMessage", "toMessage"})
        self.assertEqual(span["historyId"], CONVERSATION)
        self.assertEqual(span["fromMessage"], "message:c1:1")
        self.assertEqual(span["toMessage"], "message:c1:5")

    def test_rolling_range_keeps_its_origin_and_only_grows(self):
        messages = _messages() + [_tool("t3", "p2", "r2")]
        previous = {"from": 2, "to": 6}
        span = _range(messages=messages, closed_turns=SETTLED | {"t3"},
                      previous=previous)
        self.assertEqual((span["from"], span["to"]), (2, 9))

    def test_rolling_range_rejects_a_previous_outside_the_history(self):
        for previous in ({"from": 0, "to": 99}, {"from": 5, "to": 5},
                         {"from": "1", "to": 3}, {"from": -1, "to": 3}):
            self._assert_code("invalid-change", 400,
                              lambda p=previous: _range(previous=p))

    def test_selection_declaration_is_checked(self):
        self._assert_code("invalid-limits", 400, lambda: _range(keep_recent=0))
        self._assert_code("invalid-change", 400, lambda: _range(fixed_end=99))
        self._assert_code("invalid-change", 400, lambda: _range(fixed_end=-1))

    def test_selection_writes_nothing(self):
        messages = _messages()
        records = {"compaction:r0": {"source": "r0"}}
        before = (copy.deepcopy(messages), copy.deepcopy(records), set(SETTLED))
        span = _range(messages=messages)
        compaction.summary_input(messages, CONVERSATION, span)
        compaction.summary_references(messages, CONVERSATION, span)
        after = (messages, records, SETTLED)
        self.assertEqual(before, after)
        self.assertNotIn("replacement", span)


class SummaryInputTest(_Case):
    def test_instructions_asset_carries_the_five_headings(self):
        for heading in compaction.HEADINGS:
            self.assertIn(heading, compaction.SUMMARY_INSTRUCTIONS)
        self.assertIn("[ref:ID]", compaction.SUMMARY_INSTRUCTIONS)

    def test_references_name_only_objects_inside_the_range(self):
        messages = _messages()
        refs = set(compaction.summary_references(messages, CONVERSATION, _range()))
        self.assertTrue({"c1", "message:c1:1", "message:c1:5", "t1", "t2",
                         "p1", "r1"} <= refs)
        self.assertFalse({"t3", "p2", "r2", "message:c1:6"} & refs)

    def test_references_are_stable_across_calls(self):
        messages = _messages()
        span = _range()
        first = compaction.summary_references(messages, CONVERSATION, span)
        self.assertEqual(first, tuple(sorted(first)))
        self.assertEqual(first,
                         compaction.summary_references(messages, CONVERSATION, span))

    def test_summary_input_holds_the_range_and_its_references(self):
        messages = _messages()
        payload = compaction.summary_input(messages, CONVERSATION, _range())
        system, user = payload["messages"]
        self.assertEqual(system, {"role": "system",
                                  "content": compaction.SUMMARY_INSTRUCTIONS})
        self.assertIn("1..5 of c1", user["content"])
        self.assertEqual(payload["references"],
                         compaction.summary_references(messages, CONVERSATION,
                                                       _range()))
        self.assertEqual(len(payload["messages"]), 2)

    def test_summary_input_excludes_the_current_turn(self):
        payload = compaction.summary_input(_messages(), CONVERSATION, _range())
        body = payload["messages"][1]["content"]
        self.assertIn("second task", body)
        self.assertNotIn("current input", body)


class CheckSummaryTest(_Case):
    def _references(self) -> tuple:
        return compaction.summary_references(_messages(), CONVERSATION, _range())

    def _candidate(self, **overrides) -> dict:
        candidate = {"stop": "stop", "text": _summary_text(),
                     "toolCalls": []}
        candidate.update(overrides)
        return candidate

    def test_valid_candidate_is_accepted(self):
        text = _summary_text(extra="\nSee [ref:r1] and [ref:t2].")
        verdict = compaction.check_summary(self._candidate(text=text),
                                           self._references())
        self.assertEqual(verdict, {"accepted": True, "text": text, "reason": None})

    def test_unnormal_end_is_refused(self):
        for stop in ("length", "tools", None):
            verdict = compaction.check_summary(self._candidate(stop=stop),
                                               self._references())
            self.assertEqual(verdict, {"accepted": False, "text": None,
                                       "reason": "not-stopped"})

    def test_tool_calls_are_refused(self):
        verdict = compaction.check_summary(
            self._candidate(toolCalls=[{"id": "x"}]), self._references())
        self.assertEqual(verdict["reason"], "tool-calls")

    def test_missing_or_misordered_headings_are_refused(self):
        for text in ("only prose",
                     _summary_text().replace("未决问题", "待办事项"),
                     "preamble\n" + _summary_text(),
                     "\n".join(reversed(compaction.HEADINGS))):
            verdict = compaction.check_summary(self._candidate(text=text),
                                               self._references())
            self.assertEqual(verdict, {"accepted": False, "text": None,
                                       "reason": "structure"})

    def test_empty_section_is_refused(self):
        verdict = compaction.check_summary(
            self._candidate(text=_summary_text(sections=["task", "  ", "actions",
                                                         "open", "position"])),
            self._references())
        self.assertEqual(verdict["reason"], "empty-section")

    def test_citation_outside_the_range_is_refused(self):
        for cite in ("[ref:r2]", "[ref:t3]", "[ref:0b6f9c2e-1f5f-4d1f-9c83-"
                                   "2cbf4c1f9a11]"):
            text = _summary_text(extra="\n" + cite)
            verdict = compaction.check_summary(self._candidate(text=text),
                                               self._references())
            self.assertEqual(verdict, {"accepted": False, "text": None,
                                       "reason": "unknown-reference"})

    def test_refusal_is_structured_not_an_exception(self):
        verdict = compaction.check_summary(None, self._references())
        self.assertFalse(verdict["accepted"])
        self.assertIsNone(verdict["text"])
        self.assertIn(verdict["reason"], compaction.REJECTIONS)


class RecordTest(_Case):
    def _records(self) -> dict:
        messages = _messages()
        span = _range()
        record = compaction.new_compaction("r0", "s0", span)
        return {"compaction:r0": record,
                "message:c1:1": messages[1],
                "conversation:main": {"conversationId": "c1", "messageCount": 8}}

    def test_record_shape_names_the_range_and_its_origin(self):
        span = _range()
        record = compaction.new_compaction("r0", "s0", span, history_ref="h0")
        self.assertEqual(record, {"source": "r0", "summary": "s0", "historyId": "c1",
                                  "fromMessage": "message:c1:1",
                                  "toMessage": "message:c1:5",
                                  "from": 1, "to": 6, "historyRef": "h0"})
        self.assertEqual(compaction.compaction_key("r0"), "compaction:r0")

    def test_replay_indexes_records_and_ignores_other_journals(self):
        found = compaction.checked_compactions(self._records())
        self.assertEqual(set(found), {"r0"})
        self.assertEqual(found["r0"]["to"], 6)

    def test_record_deviations_are_corruption(self):
        base = self._records()
        value = base["compaction:r0"]
        variants = [
            {**base, "compaction:wrong": value},
            {**base, "compaction:r0": {**value, "from": 6, "to": 6}},
            {**base, "compaction:r0": {**value, "source": "r1"}},
            {**base, "compaction:r0": {name: item for name, item in value.items()
                                       if name != "toMessage"}},
            {**base, "compaction:r0": {**value, "extra": 1}},
            {**base, "compaction:r0": {**value, "toMessage": "message:c1:6"}},
            {**base, "compaction:r0": {**value, "fromMessage": "message:c2:1"}},
            {**base, "compaction:r0": {**value, "historyId": ""}},
            {**base, "compaction:r0": {**value, "summary": "r0"}},
            {**base, "compaction:r0": {**value, "previous": "r0"}},
            {**base, "compaction:r0": {**value, "replacement": "r0"}},
            {**base, "compaction:r0": [value]},
            [],
        ]
        for records in variants:
            self._assert_corrupt(records)

    def test_rolling_replay_requires_the_same_origin_and_a_later_end(self):
        base = self._records()
        messages = _messages() + [_tool("t3", "p2", "r2")]
        span = _range(messages=messages, closed_turns=SETTLED | {"t3"})
        extended = compaction.new_compaction("r1", "s1", span, previous="r0")
        good = {**base, "compaction:r1": extended}
        self.assertEqual(set(compaction.checked_compactions(good)), {"r0", "r1"})
        for variant in ({**extended, "from": 2},
                        {**extended, "to": 6},
                        {**extended, "historyId": "c2"},
                        {**extended, "previous": "r9"}):
            self._assert_corrupt({**base, "compaction:r1": variant})

    def test_adoption_is_one_way(self):
        span = _range()
        record = compaction.new_compaction("r0", "s0", span)
        adopted = compaction.adopted(record, "r1")
        self.assertEqual(adopted["replacement"], "r1")
        self.assertNotIn("replacement", record)
        self._assert_code("invalid-change", 400,
                          lambda: compaction.adopted(adopted, "r2"))
        self.assertEqual(set(compaction.checked_compactions(
            {"compaction:r0": adopted})), {"r0"})


if __name__ == "__main__":
    unittest.main()