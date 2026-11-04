"""Differential batch/replay checks against the unchanged full validator."""
import asyncio
import json
from copy import deepcopy

import pytest

from journal_fixtures import request_record, fixture_input, is_encoded_change
from solaris_agent.core.storage.candidate_validation import CandidateValidation
from solaris_agent.core import _validate, _validate_record, _validate_timeline_record, _validate_current
from solaris_agent.errors import ServiceError
from solaris_agent.core.context import read_payload
from solaris_agent.core.storage.journal import Journal
from solaris_agent.core.storage.response_storage import decode_change
from solaris_agent.core.storage.timeline import Records
from test_timeline import (test_branches_keep_old_payload_pages_receipts_and_rebuild as branches_fixture,
    test_workflow_parent_safe_point_and_fresh_continuation_inherits_facts as workflow_fixture)
from test_tool_facts_end import test_compaction_preserves_end_schema_and_system_obligation as compaction_fixture


def validator():
    return CandidateValidation(_validate, _validate_record, _validate_timeline_record, _validate_current)


def outcome(journal, changes):
    try:
        journal._prepare(changes)
    except ServiceError as error:
        return error.code, error.status
    except Exception as error:
        return type(error).__name__
    return None


def mutations(key, value):
    value = deepcopy(value)
    if key == "init":
        value["kind"] = "invalid"
    elif key.startswith("message:"):
        value["content"] = "rewritten original"
    elif key.startswith("request:"):
        value["payload"]["history"]["count"] += 10000
    elif key.startswith("call:"):
        value["conversationKey"] = "missing"
    elif key.startswith("conversation:"):
        value["messageCount"] += 10000
    elif key.startswith("input:"):
        value["deadlineAt"] = value["acceptedAt"] - 1
    elif key.startswith("branch:"):
        value["head"] = "missing"
    elif key.startswith("node:"):
        value["depth"] += 1
    elif key.startswith("point:"):
        value["branchId"] = "wrong-branch"
    elif key.startswith("history:"):
        value["conversationId"] = "wrong-conversation"
    elif key.startswith("rewind:"):
        value["from"]["head"] = "missing"
    elif key.startswith("compaction:"):
        value["to"] = 100000
    else:
        return
    yield [{"id": key, "value": value}]


@pytest.mark.parametrize("fixture", [branches_fixture, workflow_fixture, compaction_fixture], ids=["branches", "workflow-tools", "compaction"])
def test_each_legal_and_damaged_batch_matches_independent_full_journal(tmp_path, fixture):
    source = tmp_path / "source"
    fixture(source)
    artifact_dir = tmp_path / "artifacts"
    artifact_dir.mkdir()
    for artifact in source.rglob("artifacts/*.json"):
        (artifact_dir / artifact.name).write_bytes(artifact.read_bytes())
    checked = 0
    for index, log in enumerate(source.rglob("main.jsonl")):
        optimized = Journal(tmp_path / f"optimized-{index}.jsonl", _validate, validate_candidate=validator())
        full = Journal(tmp_path / f"full-{index}.jsonl", _validate)
        asyncio.run(optimized.arepair_tail())
        asyncio.run(full.arepair_tail())
        snapshots = []
        source_state = Records()
        try:
            for row in map(json.loads, log.read_text().splitlines()):
                snapshots.append((optimized.records.copy(), dict(optimized.records)))
                candidate = source_state.copy()
                changes = []
                for raw in row["changes"]:
                    item = dict(raw)
                    if is_encoded_change(item["id"], item["value"]):
                        item["value"] = decode_change(log.parent, item["id"], item["value"], candidate)
                    changes.append(item)
                    candidate[item["id"]] = item["value"]
                assert optimized.commit(changes) == full.commit(changes)
                source_state = candidate
                assert dict(optimized.records) == dict(full.records)
                for key, value in full.records.items():
                    for changes in mutations(key, value):
                        assert outcome(optimized, changes) == outcome(full, changes), (row["seq"], changes)
                        checked += 1
                    if key.startswith("request:"):
                        assert read_payload(optimized.records, value["payload"]) == read_payload(full.records, value["payload"])
                assert all(dict(snapshot) == expected for snapshot, expected in snapshots)
            cold = Journal(optimized.path, _validate)
            assert dict(cold.records) == dict(full.records)
            for head in full.records.indexes.versions:
                assert dict(cold.records.indexes.view(head)) == dict(full.records.indexes.view(head))
            state = optimized.validate_candidate
            assert sum(len(refs) for refs in state.reverse.values()) <= 3 * len(optimized.records)
        finally:
            optimized.close()
            full.close()
    assert checked > 20


@pytest.mark.parametrize("turn_id", ["t", ""])
def test_old_mutable_references_invalidate_their_readers(tmp_path, turn_id):
    import hashlib
    from solaris_agent.core.storage.response_storage import response_content_bytes

    init = {"kind": "loop", "sessionId": "00000000-0000-0000-0000-000000000001",
            "owner": {"namespace": "test", "id": "owner", "scope": "test"}}
    tool_calls = [dict(id="p", name="lookup", arguments="{}")]
    tool_result = dict(text="", blocks=[], stop="tools", toolCalls=tool_calls)
    body = response_content_bytes(tool_result)
    (tmp_path / "artifacts").mkdir()
    (tmp_path / "artifacts" / "00000000-0000-0000-0000-000000000002.json").write_bytes(body)
    tool_request = request_record("tool", {"history": {"id": "h", "count": 2}}, submission="s",
                                  result=tool_result)
    tool_request["owner"].update(conversationKey="c", turnId=turn_id)
    tool_request["resultBody"] = dict(ref="00000000-0000-0000-0000-000000000002",
                                     bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
    records = {
        "init": init,
        "conversation:c": {"id": "h", "key": "c", "messageCount": 2,
                            "ownerSubmissionId": "s", "turn": {"id": turn_id}},
        "input:q": {"requestId": "q", "submissionId": "s", "turnId": turn_id, "content": "original", "acceptedAt": 1, "deadlineAt": 2},
        "request:source": request_record("source", {"history": {"id": "h", "count": 2}}, submission="s"),
        "request:tool": tool_request,
        "message:h:0": {"role": "user", "content": "original", "turnId": turn_id},
        "message:h:1": {"role": "assistant", "content": "", "blocks": [], "turnId": turn_id,
                         "responseRef": "tool", "toolCalls": tool_calls},
        "request:summary": request_record("summary", {"history": {"id": "h", "count": 2}}, submission="s", purpose="summary", summary_for="source", result={"text": "summary"}),
        "compaction:span": {"historyId": "h", "from": 0, "to": 1, "summary": "summary", "replacement": "next"},
        "request:next": request_record("next", {"history": {"id": "h", "count": 2, "compaction": "span"}}, submission="s"),
        "call:call": {"callRef": "call", "conversationKey": "c", "turnId": turn_id,
                      "submissionId": "s", "responseRef": "tool", "providerCallId": "p", "name": "lookup",
                      "rawArguments": "{}", "attempts": 0},
    }
    optimized = Journal(tmp_path / "optimized.jsonl", _validate, validate_candidate=validator())
    full = Journal(tmp_path / "full.jsonl", _validate)
    asyncio.run(optimized.arepair_tail())
    asyncio.run(full.arepair_tail())
    try:
        batch = [{"id": key, "value": value} for key, value in records.items()]
        optimized.commit(batch)
        full.commit(batch)
        cases = [
            ("conversation:c", {**records["conversation:c"], "turn": {"id": "other"}}),
            ("input:q", {**records["input:q"], "content": "changed"}),
            ("compaction:span", {**records["compaction:span"], "to": 2}),
            ("request:summary", {**records["request:summary"], "result": {"text": "changed"}}),
        ]
        for key, value in cases:
            batch = [{"id": key, "value": value}]
            assert outcome(optimized, batch) == outcome(full, batch) == ("corrupt-session", 503)
        if not turn_id:
            batch = [{"id": "turn:", "value": "input:missing"}]
            assert outcome(optimized, batch) == outcome(full, batch) == ("corrupt-session", 503)
        # An unrelated accepted input update leaves frozen payload bodies unread.
        optimized.commit([{"id": "input:q", "value": {**records["input:q"], "attempts": 1}}])
        assert dict(Journal(optimized.path, _validate).records)["input:q"]["attempts"] == 1
    finally:
        optimized.close()
        full.close()


def test_record_copy_shares_roots_and_preserves_insertion_order():
    records = Records({"z": {"v": 1}, "a": {"v": 2}})
    copied = records.copy()
    assert copied.root is records.root and copied.order is records.order
    copied["z"] = {"v": 3}
    copied["b"] = {"v": 4}
    assert list(copied) == ["z", "a", "b"] and list(records) == ["z", "a"]
    assert records["z"] == {"v": 1} and copied["a"] is records["a"]


@pytest.mark.parametrize("complete", [False, True], ids=["partial-write", "complete-write-lost-receipt"])
def test_append_failure_never_publishes_records_or_validation_state(tmp_path, complete):
    journal = Journal(tmp_path / "main.jsonl", _validate, validate_candidate=validator())
    asyncio.run(journal.arepair_tail())
    init = {"kind": "generation", "sessionId": "00000000-0000-0000-0000-000000000001",
            "owner": {"namespace": "test", "id": "owner", "scope": "test"}}
    journal.commit([{"id": "init", "value": init}, {"id": "input:fixture", "value": fixture_input()}])
    old = journal.records.copy()
    state = journal.validate_candidate
    before = (dict(state.covers), set(state.history_refs), dict(state.dependencies))
    append = journal._append
    def fail(data):
        append(data if complete else data[:len(data)//2])
        raise ServiceError("storage-failed", 503)
    journal._append = fail
    changes = [{"id": "message:h:0", "value": {"role": "user", "content": "new"}},
               {"id": "request:new", "value": request_record("new", {"history": {"id": "h", "count": 1}})}]
    try:
        with pytest.raises(ServiceError, match="storage-failed"):
            journal.commit(changes)
        assert journal.seq == 1 and journal.records.root is old.root
        assert before == (state.covers, state.history_refs, state.dependencies)
        assert journal.faulted
        cold = Journal(journal.path, _validate)
        assert cold.seq == (2 if complete else 1)
        assert ("request:new" in cold.records) is complete
        with pytest.raises(ServiceError, match="storage-failed"):
            journal.commit(changes)
    finally:
        journal.close()


def test_corrupt_middle_rewrite_is_rejected_even_when_tail_restores_value(tmp_path):
    journal = Journal(tmp_path / "main.jsonl", _validate, validate_candidate=validator())
    asyncio.run(journal.arepair_tail())
    init = {"kind": "generation", "sessionId": "00000000-0000-0000-0000-000000000001",
            "owner": {"namespace": "test", "id": "owner", "scope": "test"}}
    journal.commit([{"id": "init", "value": init},
                    {"id": "message:h:0", "value": {"role": "user", "content": "original"}},
                    {"id": "input:fixture", "value": fixture_input()}, {"id": "request:r", "value": request_record("r", {"history": {"id": "h", "count": 1}})}])
    original = journal.records["message:h:0"]
    journal.close()
    with journal.path.open("ab") as handle:
        for seq, value in ((2, {**original, "content": "corrupt middle"}), (3, original)):
            handle.write((json.dumps({"version": 1, "seq": seq, "changes": [{"id": "message:h:0", "value": value}]}) + "\n").encode())
    with pytest.raises(ServiceError, match="corrupt-session"):
        Journal(journal.path, _validate)


def test_legacy_request_prefix_cannot_be_reowned_by_a_later_history(tmp_path):
    init = {"kind": "generation", "sessionId": "00000000-0000-0000-0000-000000000001",
            "owner": {"namespace": "test", "id": "owner", "scope": "test"}}
    journals = [Journal(tmp_path / "hot.jsonl", _validate, validate_candidate=validator()),
                Journal(tmp_path / "full.jsonl", _validate)]
    try:
        for journal in journals:
            asyncio.run(journal.arepair_tail())
            journal.commit([{"id": "init", "value": init},
                            {"id": "message:h:0", "value": {"role": "user", "content": "original"}},
                            {"id": "input:fixture", "value": fixture_input()}, {"id": "request:r", "value": request_record("r", {"history": {"id": "h", "count": 1}})}])
        batch = [{"id": "history:new", "value": {"conversationId": "h", "entries": ["message:h:0"], "count": 1}}]
        assert outcome(journals[0], batch) == outcome(journals[1], batch) == ("corrupt-session", 503)
    finally:
        for journal in journals:
            journal.close()


@pytest.mark.parametrize("selector", [None, False, "", 0])
def test_absent_default_compaction_key_is_a_real_request_dependency(tmp_path, selector):
    history = {"id": "h", "count": 1}
    if selector is not None:
        history["compaction"] = selector
    init = {"kind": "generation", "sessionId": "00000000-0000-0000-0000-000000000001",
            "owner": {"namespace": "test", "id": "owner", "scope": "test"}}
    journals = [Journal(tmp_path / "hot.jsonl", _validate, validate_candidate=validator()),
                Journal(tmp_path / "full.jsonl", _validate)]
    try:
        for journal in journals:
            asyncio.run(journal.arepair_tail())
            journal.commit([{"id": "init", "value": init},
                            {"id": "message:h:0", "value": {"role": "assistant", "content": "original"}},
                            {"id": "input:fixture", "value": fixture_input()}, {"id": "request:r", "value": request_record("r", {"history": history})}])
        batch = [{"id": f"compaction:{selector}", "value": {"historyId": "h", "from": 0, "to": 1, "summary": "missing"}}]
        assert outcome(journals[0], batch) == outcome(journals[1], batch) == ("corrupt-session", 503)
    finally:
        for journal in journals:
            journal.close()


@pytest.mark.parametrize("terminal", [None, {}, False, 0, "", []])
def test_falsy_terminal_dependency_publishes_like_full_validator(tmp_path, terminal):
    init = {"kind": "generation", "sessionId": "00000000-0000-0000-0000-000000000001",
            "owner": {"namespace": "test", "id": "owner", "scope": "test"}}
    journals = [Journal(tmp_path / "hot.jsonl", _validate, validate_candidate=validator()),
                Journal(tmp_path / "full.jsonl", _validate)]
    try:
        for journal in journals:
            asyncio.run(journal.arepair_tail())
            journal.commit([{"id": "init", "value": init}, {"id": "input:fixture", "value": fixture_input()}])
            assert journal.commit([{"id": "conversation:c", "value": {"id": "h", "key": "c", "messageCount": 0,
                   "turn": {"id": "t", "terminal": terminal}}}]) == 2
            assert journal.seq == 2 and not journal.faulted
        assert dict(journals[0].records) == dict(journals[1].records)
        assert dict(Journal(journals[0].path, _validate).records) == dict(journals[1].records)
    finally:
        for journal in journals:
            journal.close()
