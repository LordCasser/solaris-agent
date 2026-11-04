"""Frozen source identities are independent of later global index updates."""
import asyncio
import json
from copy import deepcopy

import pytest

from journal_fixtures import request_record
from solaris_agent.core import _validate
from solaris_agent.errors import ServiceError
from solaris_agent.core.context import read_payload
from solaris_agent.core.storage.journal import Journal
from test_candidate_validation import validator
from test_frozen_node_versions import _copy_artifacts, adopted_log


def nohead_records():
    return {
        "init": {"kind": "generation", "sessionId": "00000000-0000-0000-0000-000000000001",
                 "owner": {"namespace": "test", "id": "owner", "scope": "test"}},
        "message:h:0": {"role": "user", "content": "original", "turnId": "t"},
        "input:original": {"requestId": "original", "submissionId": "original-submission", "turnId": "t",
                           "content": "original", "acceptedAt": 1, "deadlineAt": 2},
        "request:source": request_record("source", {"history": {"id": "h", "count": 1}}, submission="original-submission"),
        "request:summary": request_record("summary", {"history": {"id": "h", "count": 1}}, submission="original-submission", purpose="summary", summary_for="source", result={"text": "saved summary"}),
        "compaction:span": {"historyId": "h", "from": 0, "to": 1, "summary": "summary", "replacement": "frozen"},
        "request:frozen": request_record("frozen", {"history": {"id": "h", "count": 1, "compaction": "span"}}, submission="original-submission"),
    }


@pytest.fixture(params=[False, True], ids=["full", "hot"])
def journal(tmp_path, request):
    value = Journal(tmp_path / "main.jsonl", _validate, validate_candidate=validator() if request.param else None)
    asyncio.run(value.arepair_tail())
    try:
        yield value
    finally:
        value.close()


@pytest.mark.parametrize("content", ["original", "different"])
def test_nohead_alias_cannot_rebind_frozen_request_identity(journal, content):
    records = nohead_records()
    journal.commit([dict(id=key, value=value) for key, value in records.items()])
    payload = records["request:frozen"]["payload"]
    old, seq, saved = journal.records.copy(), journal.seq, journal.path.read_bytes()
    projected = read_payload(old, payload)
    alias = {**records["input:original"], "requestId": "alias", "submissionId": "alias-submission", "content": content}
    with pytest.raises(ServiceError, match="corrupt-session"):
        journal.commit([dict(id="input:alias", value=alias)])
    assert journal.seq == seq and not journal.faulted and journal.path.read_bytes() == saved
    assert read_payload(old, payload) == read_payload(journal.records, payload) == projected
    assert read_payload(Journal(journal.path, _validate).records, payload) == projected


def test_fixed_head_alias_cannot_rebind_old_payload(tmp_path, adopted_log):
    data, payload, _, artifacts = adopted_log
    path = tmp_path / "fixed.jsonl"
    path.write_bytes(data)
    _copy_artifacts(path, artifacts)
    journal = Journal(path, _validate, validate_candidate=validator())
    asyncio.run(journal.arepair_tail())
    try:
        old = journal.records.copy()
        before = read_payload(old, payload)
        alias = {**journal.records["input:a"], "requestId": "alias", "submissionId": "alias-submission"}
        with pytest.raises(ServiceError, match="corrupt-session"):
            journal.commit([dict(id="input:alias", value=alias)])
        assert read_payload(old, payload) == read_payload(journal.records, payload) == before
    finally:
        journal.close()


def test_summary_call_provenance_uses_selected_version_and_old_record_root(journal):
    import hashlib
    from solaris_agent.core.context import summary_payload
    from solaris_agent.core.storage.response_storage import response_content_bytes
    records = nohead_records()
    records.pop("compaction:span")
    records.pop("request:frozen")
    records["conversation:c"] = dict(id="h", key="c", messageCount=4,
                                     ownerSubmissionId="original-submission", turn=dict(id="t"))
    records["request:summary"]["payload"]["history"]["count"] = 4
    calls = [dict(id="provider", name="lookup", arguments="{}")]
    response = records["request:source"]
    response["owner"] = {**response["owner"], "conversationKey": "c", "turnId": "t"}
    records["request:summary"]["owner"]["turnId"] = "t"
    response["result"] = dict(text="", blocks=[], stop="tools", toolCalls=calls)
    body = response_content_bytes(response["result"])
    (journal.path.parent / "artifacts").mkdir(exist_ok=True)
    (journal.path.parent / "artifacts" / "00000000-0000-0000-0000-000000000003.json").write_bytes(body)
    response["resultBody"] = dict(ref="00000000-0000-0000-0000-000000000003",
                                  bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
    records["message:h:1"] = dict(role="assistant", content="", blocks=[], turnId="t",
                                  responseRef="source", toolCalls=calls)
    records["message:h:2"] = dict(role="tool", content="evidence", turnId="t", callId="provider")
    records["message:h:3"] = dict(role="assistant", content="done", turnId="t")
    original = dict(callRef="original", conversationKey="c", turnId="t", providerCallId="provider", name="lookup",
                    responseRef="source", rawArguments="{}", submissionId="original-submission",
                    evidence=dict(artifact=dict(ref="original-artifact")))
    records["call:original"] = original
    records["node:source"] = dict(parent=None)
    journal.commit([dict(id=key, value=value) for key, value in records.items()])
    old = journal.records.copy()
    view = journal.records.indexes.view("source")
    payload = dict(model="m", maxOutputTokens=128, history=dict(id="h", count=4))
    selected = {"from": 0, "to": 4}
    before = summary_payload(view, payload, selected)
    alias = {**original, "callRef": "alias", "evidence": dict(artifact=dict(ref="alias-artifact"))}
    journal.commit([dict(id="call:alias", value=alias)])
    assert summary_payload(view, payload, selected) == before
    assert summary_payload(old, payload, selected) == before
    assert summary_payload(journal.records, {**payload, "history": {**payload["history"], "head": "source"}}, selected) == before
    source = json.loads(before["messages"][1]["content"].split("\n", 1)[1])
    assert {"original", "original-artifact"} <= set(source["references"])
    assert "alias" not in source["references"] and "alias-artifact" not in source["references"]


@pytest.mark.parametrize("reader", ["payload", "summary"])
def test_missing_explicit_head_cannot_fall_back_to_current_records(journal, reader):
    from solaris_agent.core.context import summary_payload
    records = nohead_records()
    journal.commit([dict(id=key, value=value) for key, value in records.items()])
    payload = dict(model="m", maxOutputTokens=128,
                   history={**records["request:frozen"]["payload"]["history"], "head": "missing"})
    with pytest.raises(ServiceError, match="corrupt-session"):
        if reader == "payload":
            read_payload(journal.records, payload)
        else:
            summary_payload(journal.records, payload, {"from": 0, "to": 1})


def test_call_coordinates_retain_pair_identity_when_they_contain_separators():
    from solaris_agent.core.storage.timeline import Records, call_key
    records = Records()
    first = dict(callRef="first", turnId="a:b", providerCallId="c")
    second = dict(callRef="second", turnId="a", providerCallId="b:c")
    records["call:first"] = first
    snapshot = records.copy()
    records["call:second"] = second
    assert records[records[call_key("a:b", "c")]] is first
    assert records[records[call_key("a", "b:c")]] is second
    assert snapshot[snapshot[call_key("a:b", "c")]] is first


@pytest.mark.parametrize("field", ["turnId", "submissionId", "requestId"])
def test_bound_input_identity_is_immutable(journal, field):
    records = nohead_records()
    journal.commit([dict(id=key, value=value) for key, value in records.items()])
    changed = {**records["input:original"], field: "different"}
    with pytest.raises(ServiceError, match="corrupt-session"):
        journal.commit([dict(id="input:original", value=changed)])


@pytest.mark.parametrize("reverse", [False, True])
def test_two_inputs_in_one_batch_cannot_claim_the_same_turn(journal, reverse):
    records = nohead_records()
    journal.commit([dict(id="init", value=records["init"])])
    first = records["input:original"]
    second = {**first, "requestId": "alias", "submissionId": "other"}
    batch = [dict(id="input:original", value=first), dict(id="input:alias", value=second)]
    if reverse:
        batch.reverse()
    with pytest.raises(ServiceError, match="corrupt-session"):
        journal.commit(batch)
    assert journal.seq == 1 and len(journal.records) == 1 and not journal.records.indexes.turns


def test_queued_first_turn_assignment_new_turn_and_terminal_update_are_valid(journal):
    records = nohead_records()
    queued = {key: value for key, value in records["input:original"].items() if key != "turnId"}
    journal.commit([dict(id="init", value=records["init"]), dict(id="input:original", value=queued)])
    journal.commit([dict(id=key, value=value) for key, value in records.items() if key != "init"])
    payload = records["request:frozen"]["payload"]
    before = read_payload(journal.records, payload)
    snapshot = journal.records.copy()
    fresh = {**records["input:original"], "requestId": "fresh", "submissionId": "new-submission", "turnId": "new-turn"}
    journal.commit([dict(id="input:fresh", value=fresh)])
    terminal = {**records["input:original"], "terminal": {"status": "completed", "output": "done"}, "terminalAt": 2}
    journal.commit([dict(id="input:original", value=terminal)])
    assert read_payload(journal.records, payload) == read_payload(snapshot, payload) == before
    assert read_payload(Journal(journal.path, _validate).records, payload) == before


def test_cold_replay_rejects_same_text_alias_as_an_invalid_intermediate_batch(journal):
    records = nohead_records()
    journal.commit([dict(id=key, value=value) for key, value in records.items()])
    alias = {**records["input:original"], "requestId": "alias", "submissionId": "other"}
    with journal.path.open("ab") as handle:
        handle.write((json.dumps(dict(version=1, seq=journal.seq+1, changes=[dict(id="input:alias", value=alias)]))+"\n").encode())
        handle.write((json.dumps(dict(version=1, seq=journal.seq+2, changes=[dict(id="control:tail", value=True)]))+"\n").encode())
    with pytest.raises(ServiceError, match="corrupt-session"):
        Journal(journal.path, _validate)


def test_fixed_view_missing_its_original_input_cannot_borrow_global_turn_index(journal):
    from solaris_agent.core.storage.timeline import View, put
    records = nohead_records()
    records["node:source"] = dict(parent=None)
    journal.commit([dict(id=key, value=value) for key, value in records.items()])
    version = journal.records.indexes.view("source")
    root = None
    for key, value in version.items():
        if key != "input:original":
            root = put(root, key, value)
    damaged = View(root, journal.records.indexes)
    payload = records["request:frozen"]["payload"]
    with pytest.raises(ServiceError, match="corrupt-session"):
        read_payload(damaged, payload)


@pytest.mark.parametrize("sibling", [False, True], ids=["same-branch", "sibling-branch"])
def test_fixed_head_alias_cannot_claim_a_turn_from_another_input_or_branch(tmp_path, adopted_log, sibling):
    data, payload, _, artifacts = adopted_log
    path = tmp_path / "branch.jsonl"
    path.write_bytes(data)
    _copy_artifacts(path, artifacts)
    journal = Journal(path, _validate, validate_candidate=validator())
    asyncio.run(journal.arepair_tail())
    try:
        original = journal.records["input:a"]
        alias = {**original, "requestId": "alias", "submissionId": "other"}
        if sibling:
            current = journal.records["current"]
            source = journal.records["branch:" + current["branchId"]]
            journal.commit([dict(id="branch:sibling", value={**source, "branchId": "sibling", "createdSeq": journal.seq+1})])
            alias["branchId"] = "sibling"
        before = read_payload(journal.records, payload)
        with pytest.raises(ServiceError, match="corrupt-session"):
            journal.commit([dict(id="input:alias", value=alias)])
        assert read_payload(Journal(path, _validate).records, payload) == before
    finally:
        journal.close()


@pytest.mark.parametrize("failure", [None, "partial", "complete"], ids=["confirmed", "partial-write", "complete-write-lost-receipt"])
def test_adoption_keeps_sources_fixed_through_repeated_cancellation_and_close(tmp_path, adopted_log, failure):
    import asyncio
    import threading
    from test_timeline import open_core
    from test_runtime import OWNER
    async def scenario():
        _, frozen, old_span, _ = adopted_log
        core = await open_core(tmp_path / "source")
        session = await core.open_session(channel="chat", session_id="00000000-0000-0000-0000-000000000001", principal=OWNER)
        await session.resume()
        stored = session._stored
        pending = {key: value for key, value in old_span.items() if key != "replacement"}
        async with stored.storage:
            await stored.commit([dict(id="compaction:pending", value=pending)])
        snapshot, seq = stored.records.copy(), stored.journal.seq
        projected = read_payload(snapshot, frozen)
        c = stored.records["conversation:main"]
        candidate = {**stored.records["request:replacement"], "requestRef": "adopted", "payload": dict(model="text", maxOutputTokens=128,
            history={**stored.model_history(c), "compaction": "pending"})}
        changes = [dict(id="compaction:pending", value={**pending, "replacement": "adopted"}),
                   dict(id="request:adopted", value=candidate), dict(id="conversation:main", value={**c, "compaction": "pending"})]
        entered, release = threading.Event(), threading.Event()
        append = stored.journal._append
        def held(data):
            entered.set()
            assert release.wait(5)
            append(data if failure != "partial" else data[:len(data)//2])
            if failure:
                raise ServiceError("storage-failed", 503)
        stored.journal._append = held
        async def commit():
            async with stored.storage:
                await stored.commit(changes)
        task = asyncio.create_task(commit())
        closing = None
        try:
            assert await asyncio.wait_for(asyncio.to_thread(entered.wait, 2), 3)
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()
            closing = asyncio.create_task(core.close())
            await asyncio.sleep(0)
            assert not closing.done() and not task.done()
            assert stored.journal.seq == seq and "request:adopted" not in stored.records
            assert read_payload(snapshot, frozen) == projected
            release.set()
            results = await asyncio.wait_for(asyncio.gather(task, closing, return_exceptions=True), 3)
            assert isinstance(results[0], ServiceError if failure else asyncio.CancelledError)
            assert results[1] is None
            assert not stored.pending_io and not stored.storage.locked()
            assert stored.journal.seq == seq + (failure is None)
            assert stored.journal.faulted is bool(failure)
            assert read_payload(snapshot, frozen) == read_payload(stored.records, frozen) == projected
            cold = Journal(stored.journal.path, _validate)
            assert cold.seq == seq + (failure != "partial")
            assert ("request:adopted" in cold.records) is (failure != "partial")
            assert read_payload(cold.records, frozen) == projected
            if failure != "partial":
                request = cold.records["request:adopted"]
                assert "Historical summary" in read_payload(cold.records, request["payload"])["messages"][1]["content"]
            else:
                assert cold.records["compaction:pending"] == pending
        finally:
            release.set()
            if closing is None:
                await core.close()
    asyncio.run(scenario())
