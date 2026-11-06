"""Answer-step closure from fixed journal facts, without execution or I/O."""

from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

import pytest

from solaris_agent import ServiceError
from solaris_agent.records.closure import closed_step_ends
from solaris_agent.storage.journal import Journal

CONVERSATION_KEY = "conversation:main"
CONVERSATION_ID = "main-conversation"
TURN = "turn-a"
AT = "2026-01-01T00:00:00+00:00"


def _history():
    records = {
        CONVERSATION_KEY: {
            "key": CONVERSATION_KEY,
            "conversationId": CONVERSATION_ID,
            "messageCount": 1,
        },
        "turn:" + TURN: {
            "turnId": TURN, "requestId": "input-a", "status": "running",
            "startedAt": AT,
        },
    }
    messages = []
    _message(records, messages, 0, "system", content="fixed prefix")
    _message(records, messages, 1, "user", content="investigate", turnId=TURN)
    return records, messages


def _request(records, reference, *, turn=TURN, purpose="answer",
             conversation_key=CONVERSATION_KEY, replaces=None):
    value = {
        "model": "provider/model", "wireModel": "model",
        "maxOutputTokens": 100, "origin": "interactive-turn",
        "purpose": purpose,
        "owner": {"submissionId": "input-a", "turnId": turn,
                  "conversationKey": conversation_key},
        "messages": [], "frozenAt": AT,
    }
    if replaces is not None:
        value["replaces"] = replaces
    records["request:" + reference] = value


def _attempt(records, reference, status="succeeded", number=1):
    records[f"attempt:{reference}:{number}"] = {
        "number": number, "status": status, "startedAt": AT,
    }


def _message(records, messages, index, role, **fields):
    message = {"index": index, "role": role, **fields}
    records[f"message:{CONVERSATION_ID}:{index}"] = message
    records[CONVERSATION_KEY] = {
        **records[CONVERSATION_KEY], "messageCount": index + 1,
    }
    messages.append(message)
    return message


def _assistant(records, messages, index, *references, turn=TURN):
    calls = [{"callRef": reference, "id": "provider-reused-id",
              "name": "fetch", "arguments": "{}"}
             for reference in references]
    return _message(records, messages, index, "assistant", turnId=turn,
                    content="answer", toolCalls=calls)


def _tool(records, messages, index, reference, *, turn=TURN):
    return _message(records, messages, index, "tool", turnId=turn,
                    callRef=reference, callId="provider-reused-id",
                    name="fetch", content="result", isError=False)


def test_running_turn_has_multiple_independently_closed_steps():
    records, messages = _history()
    _request(records, "answer-1")
    _attempt(records, "answer-1")
    _assistant(records, messages, 2, "call-1", "call-2")
    _tool(records, messages, 3, "call-2")
    _tool(records, messages, 4, "call-1")
    _request(records, "answer-2")
    _attempt(records, "answer-2")
    _assistant(records, messages, 5)
    _request(records, "answer-3")
    _attempt(records, "answer-3", "pending")

    assert records["turn:" + TURN]["status"] == "running"
    assert closed_step_ends(records, CONVERSATION_KEY, messages) == (5, 6)


def test_first_unpaired_step_blocks_later_complete_steps():
    records, messages = _history()
    _request(records, "answer-1")
    _assistant(records, messages, 2)
    _request(records, "answer-2")
    _assistant(records, messages, 3, "unpaired")
    _request(records, "answer-3")
    _assistant(records, messages, 4, "paired")
    _tool(records, messages, 5, "paired")

    assert closed_step_ends(records, CONVERSATION_KEY, messages) == (3,)


def test_one_missing_receipt_keeps_entire_tool_batch_open():
    records, messages = _history()
    _request(records, "answer")
    _assistant(records, messages, 2, "paired", "unpaired")
    _tool(records, messages, 3, "paired")

    assert closed_step_ends(records, CONVERSATION_KEY, messages) == ()


def test_late_receipt_cannot_extend_a_cut_past_an_open_decision():
    records, messages = _history()
    _request(records, "answer-1")
    _assistant(records, messages, 2, "call-1")
    _request(records, "answer-2")
    _assistant(records, messages, 3, "unpaired")
    _tool(records, messages, 4, "call-1")

    assert closed_step_ends(records, CONVERSATION_KEY, messages) == ()


def test_provider_ids_reused_across_steps_are_paired_by_reference():
    records, messages = _history()
    _request(records, "answer-1")
    _assistant(records, messages, 2, "call-1")
    _tool(records, messages, 3, "call-1")
    _request(records, "answer-2")
    _assistant(records, messages, 4, "call-2")
    _tool(records, messages, 5, "call-2")

    assert closed_step_ends(records, CONVERSATION_KEY, messages) == (4, 6)
    prefix = {key: value for key, value in records.items()
              if key != f"message:{CONVERSATION_ID}:5"}
    prefix[CONVERSATION_KEY] = {**prefix[CONVERSATION_KEY], "messageCount": 5}
    assert closed_step_ends(prefix, CONVERSATION_KEY, messages[:-1]) == (4,)


@pytest.mark.parametrize("field,value", [
    ("turnId", "wrong-turn"),
    ("callRef", "wrong-reference"),
    ("callId", "wrong-provider-id"),
])
def test_mismatched_receipt_is_corrupt_session(field, value):
    records, messages = _history()
    _request(records, "answer")
    _assistant(records, messages, 2, "call")
    receipt = _tool(records, messages, 3, "call")
    receipt[field] = value

    with pytest.raises(ServiceError) as raised:
        closed_step_ends(records, CONVERSATION_KEY, messages)
    assert (raised.value.code, raised.value.status) == ("corrupt-session", 503)


def test_orphan_and_duplicate_receipts_are_corrupt_session():
    records, messages = _history()
    _tool(records, messages, 2, "undeclared")
    with pytest.raises(ServiceError, match="corrupt-session"):
        closed_step_ends(records, CONVERSATION_KEY, messages)

    records, messages = _history()
    _request(records, "answer")
    _assistant(records, messages, 2, "call")
    _tool(records, messages, 3, "call")
    _tool(records, messages, 4, "call")
    with pytest.raises(ServiceError, match="corrupt-session"):
        closed_step_ends(records, CONVERSATION_KEY, messages)


@pytest.mark.parametrize("pending_reference,expected", [
    ("source", ()),
    ("replacement", ()),
    ("later", (3,)),
    ("sibling", (3,)),
    ("ask", (3,)),
    ("summary", (3,)),
    ("source-extra", (3,)),
])
def test_only_exact_answer_family_pending_opens_its_step(
        pending_reference, expected):
    records, messages = _history()
    _request(records, "source")
    _request(records, "summary", purpose="summary")
    _request(records, "replacement", replaces="source")
    _attempt(records, "replacement")
    _request(records, "ask", purpose="ask")
    _assistant(records, messages, 2)
    _request(records, "later")
    _request(records, "sibling", turn="sibling-turn",
             conversation_key="conversation:child:sibling")
    _request(records, "source-extra")
    # Use an ordinal beyond one; the key, rather than a value requestRef,
    # identifies the request whose outstanding attempt must be considered.
    _attempt(records, pending_reference, "pending", number=2)

    assert closed_step_ends(records, CONVERSATION_KEY, messages) == expected


def test_pending_later_step_does_not_reopen_an_earlier_step():
    records, messages = _history()
    _request(records, "answer-1")
    _assistant(records, messages, 2)
    _request(records, "answer-2")
    _attempt(records, "answer-2", "pending")
    _assistant(records, messages, 3)
    _request(records, "answer-3")
    _assistant(records, messages, 4)

    assert closed_step_ends(records, CONVERSATION_KEY, messages) == (3,)


def test_waiting_answer_without_assistant_does_not_create_a_step():
    records, messages = _history()
    _request(records, "waiting-answer")
    _attempt(records, "waiting-answer", "pending")
    assert closed_step_ends(records, CONVERSATION_KEY, messages) == ()

    _request(records, "actual-answer")
    _attempt(records, "actual-answer")
    _assistant(records, messages, 2)
    assert closed_step_ends(records, CONVERSATION_KEY, messages) == (3,)


@pytest.mark.parametrize("unrelated", ["summary", "ask", "conversation", "turn"])
def test_unrelated_request_cannot_replace_the_latest_answer(unrelated):
    records, messages = _history()
    _request(records, "answer")
    _attempt(records, "answer", "pending")
    fields = {}
    if unrelated in ("summary", "ask"):
        fields["purpose"] = unrelated
    elif unrelated == "conversation":
        fields["conversation_key"] = "conversation:child:other"
    else:
        fields["turn"] = "other-turn"
    _request(records, "unrelated", **fields)
    _attempt(records, "unrelated")
    _assistant(records, messages, 2)

    assert closed_step_ends(records, CONVERSATION_KEY, messages) == ()


def test_request_after_assistant_cannot_retroactively_own_it():
    records, messages = _history()
    _assistant(records, messages, 2)
    _request(records, "late-answer")
    _assistant(records, messages, 3)

    assert closed_step_ends(records, CONVERSATION_KEY, messages) == ()


def test_request_for_other_conversation_cannot_own_a_step():
    records, messages = _history()
    _request(records, "other", conversation_key="conversation:child:other")
    _assistant(records, messages, 2)
    _request(records, "answer")
    _assistant(records, messages, 3)

    assert closed_step_ends(records, CONVERSATION_KEY, messages) == ()


def test_summary_ask_and_replacement_do_not_add_steps():
    records, messages = _history()
    _request(records, "source")
    _request(records, "summary", purpose="summary")
    _request(records, "replacement", replaces="source")
    _request(records, "ask", purpose="ask")
    assert closed_step_ends(records, CONVERSATION_KEY, messages) == ()

    _assistant(records, messages, 2)
    assert closed_step_ends(records, CONVERSATION_KEY, messages) == (3,)


def test_sparse_physical_indices_are_not_renumbered():
    records, messages = _history()
    _request(records, "answer-1")
    _assistant(records, messages, 7, "call")
    _tool(records, messages, 12, "call")
    _request(records, "answer-2")
    _assistant(records, messages, 18)

    assert closed_step_ends(records, CONVERSATION_KEY, messages) == (13, 19)


def test_real_journal_first_insertion_order_matches_cold_snapshot(tmp_path):
    path = tmp_path / "session.jsonl"
    journal = Journal(path)
    try:
        records, messages = _history()
        journal.append([{"id": key, "value": value}
                        for key, value in records.items()])
        _request(records, "z-first")
        journal.append([{"id": "request:z-first",
                         "value": records["request:z-first"]}])
        _attempt(records, "z-first", "pending")
        journal.append([{"id": "attempt:z-first:1",
                         "value": records["attempt:z-first:1"]}])
        _assistant(records, messages, 7)
        journal.append([{"id": f"message:{CONVERSATION_ID}:7",
                         "value": messages[-1]}])
        _request(records, "a-second")
        _assistant(records, messages, 12)
        journal.append([
            {"id": "request:a-second", "value": records["request:a-second"]},
            {"id": f"message:{CONVERSATION_ID}:12", "value": messages[-1]},
        ])
        # Revising old request/attempt ids retains their first-insertion
        # positions even after the second answer has been committed.
        _attempt(records, "z-first")
        records["request:z-first"]["compactionAttempted"] = True
        journal.append([
            {"id": "attempt:z-first:1",
             "value": records["attempt:z-first:1"]},
            {"id": "request:z-first", "value": records["request:z-first"]},
        ])
        upper = journal.seq
        live = journal.snapshot(until_seq=upper)
        assert list(live) != sorted(live)
        assert closed_step_ends(live, CONVERSATION_KEY, messages) == (8, 13)

        # A later sibling revision cannot reopen the already fixed prefix.
        _attempt(records, "z-first", "pending", number=2)
        journal.append([{"id": "attempt:z-first:2",
                         "value": records["attempt:z-first:2"]}])
        assert closed_step_ends(
            journal.snapshot(), CONVERSATION_KEY, messages) == ()
        assert closed_step_ends(
            journal.snapshot(until_seq=upper), CONVERSATION_KEY,
            messages) == (8, 13)
    finally:
        journal.close()

    cold = Journal(path)
    try:
        replayed = cold.snapshot(until_seq=upper)
        assert replayed == live
        assert list(replayed) == list(live)
        assert closed_step_ends(
            replayed, CONVERSATION_KEY, messages) == (8, 13)
    finally:
        cold.close()


def test_derivation_has_no_io_or_input_mutation():
    records, messages = _history()
    _request(records, "answer")
    _assistant(records, messages, 2, "call")
    _tool(records, messages, 3, "call")
    before = deepcopy((records, messages))
    with (
        patch("builtins.open", side_effect=AssertionError("unexpected I/O")),
        patch.object(Path, "open",
                     side_effect=AssertionError("unexpected I/O")),
    ):
        assert closed_step_ends(records, CONVERSATION_KEY, messages) == (4,)
        assert closed_step_ends(records, CONVERSATION_KEY, messages) == (4,)
    assert (records, messages) == before
    assert list(records) == list(before[0])
