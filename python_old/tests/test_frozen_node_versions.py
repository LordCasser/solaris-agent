"""An existing head can never be rebound by another journal batch."""
import asyncio
import json
from copy import deepcopy

import pytest

from solaris_agent.core import _validate
from solaris_agent.errors import ServiceError
from solaris_agent.core.context import read_payload
from solaris_agent.core.storage.journal import Journal
from test_candidate_validation import validator
from test_runtime import OWNER
from test_timeline import branch, open_core, turn


@pytest.fixture
def adopted_log(tmp_path):
    async def build():
        core = await open_core(tmp_path / "source")
        try:
            session = await core.create_session(channel="chat", session_id="00000000-0000-0000-0000-000000000001", principal=OWNER)
            await turn(session, "a", "first")
            await turn(session, "b", "second")
            stored = session._stored
            conversation = stored.records["conversation:main"]
            span = dict(historyId=conversation["id"], historyRef=conversation["historyRef"],
                        **{"from": 1, "to": 3}, summary="summary", replacement="replacement")
            origin = next(value for key, value in reversed(list(stored.records.items())) if key.startswith("request:"))
            summary = dict(requestRef="summary", model=origin["model"], purpose="summary", summaryFor=origin["requestRef"], owner={key: value for key, value in origin["owner"].items() if key != "conversationKey"}, payload=dict(model="text", history=dict(id="summary", count=0)), result=dict(text="original summary"))
            replacement = dict(requestRef="replacement", model=origin["model"], purpose="answer", owner=origin["owner"], payload=dict(model="text", maxOutputTokens=10,
                history={**stored.model_history(conversation), "compaction": "span"}))
            async with stored.storage:
                await stored.commit([dict(id="request:summary", value=summary), dict(id="compaction:span", value=span),
                    dict(id="request:replacement", value=replacement), dict(id="conversation:main", value={**conversation, "compaction": "span"})])
            artifacts = [(path.name, path.read_bytes()) for path in (stored.folder / "artifacts").glob("*.json")]
            return stored.journal.path.read_bytes(), deepcopy(stored.records["request:replacement"]["payload"]), span, artifacts
        finally:
            await core.close()
    return asyncio.run(build())


@pytest.fixture(params=[False, True], ids=["full", "hot"])
def journal(tmp_path, adopted_log, request):
    path = tmp_path / "main.jsonl"
    path.write_bytes(adopted_log[0])
    _copy_artifacts(path, adopted_log[3])
    journal = Journal(path, _validate, validate_candidate=validator() if request.param else None)
    asyncio.run(journal.arepair_tail())
    try:
        yield journal
    finally:
        journal.close()


def _copy_artifacts(path, artifacts):
    artifact_dir = path.parent / "artifacts"
    artifact_dir.mkdir(exist_ok=True)
    for name, data in artifacts:
        (artifact_dir / name).write_bytes(data)


def repeated_batch(journal, payload, span, extra):
    key = "node:" + payload["history"]["head"]
    changes = [dict(id=key, value=deepcopy(journal.records[key]))]
    if extra == "control":
        changes.append(dict(id="control", value={"later": True}))
    elif extra in ("valid-span", "invalid-span"):
        changes.append(dict(id="compaction:span", value={**span, "to": 4 if extra == "valid-span" else 10000}))
    return changes


@pytest.mark.parametrize("extra", ["none", "control", "valid-span", "invalid-span"])
def test_existing_head_is_rejected_before_any_snapshot_or_log_publication(journal, adopted_log, extra):
    _, payload, span, _ = adopted_log
    head = payload["history"]["head"]
    version = journal.records.indexes.versions[head]
    snapshot = journal.records.copy()
    original = read_payload(snapshot, payload)
    saved, seq = journal.path.read_bytes(), journal.seq
    with pytest.raises(ServiceError, match="corrupt-session"):
        journal.commit(repeated_batch(journal, payload, span, extra))
    assert journal.seq == seq and not journal.faulted
    assert journal.records.root is snapshot.root
    assert journal.records.indexes.versions[head] is version
    assert journal.records.indexes.view(head).root is version.root
    assert journal.path.read_bytes() == saved
    assert read_payload(journal.records, payload) == read_payload(snapshot, payload) == original
    cold = Journal(journal.path, _validate)
    assert cold.seq == seq and read_payload(cold.records, payload) == original
    assert dict(cold.records.indexes.view(head)) == dict(snapshot.indexes.view(head))


def test_changed_existing_node_is_also_rejected_without_append(journal, adopted_log):
    _, payload, span, _ = adopted_log
    changes = repeated_batch(journal, payload, span, "control")
    changes[0]["value"]["depth"] += 1
    root, saved, seq = journal.records.root, journal.path.read_bytes(), journal.seq
    with pytest.raises(ServiceError, match="corrupt-session"):
        journal.commit(changes)
    assert journal.records.root is root and journal.seq == seq
    assert journal.path.read_bytes() == saved and not journal.faulted


@pytest.mark.parametrize("extra", ["none", "control", "valid-span", "invalid-span"])
def test_independent_cold_replay_rejects_same_head_even_with_a_later_complete_tail(tmp_path, adopted_log, extra):
    data, payload, span, artifacts = adopted_log
    path = tmp_path / "forged.jsonl"
    path.write_bytes(data)
    _copy_artifacts(path, artifacts)
    source = Journal(path, _validate)
    changes = repeated_batch(source, payload, span, extra)
    rows = [dict(version=1, seq=source.seq+1, changes=changes),
            dict(version=1, seq=source.seq+2, changes=[dict(id="control:tail", value=True)])]
    with path.open("ab") as handle:
        for row in rows:
            handle.write((json.dumps(row)+"\n").encode())
    with pytest.raises(ServiceError, match="corrupt-session"):
        Journal(path, _validate)
    with pytest.raises(ServiceError, match="corrupt-session"):
        Journal(path, _validate, validate_candidate=validator())
    with pytest.raises(ServiceError, match="corrupt-session"):
        Journal(path)


def next_batch(journal):
    current = journal.records["current"]
    parent = journal.records["node:" + current["head"]]
    branch_key = "branch:" + current["branchId"]
    return [dict(id="control:later", value="new fact"),
            dict(id="node:later", value=dict(parent=current["head"], branchId=current["branchId"],
                seq=journal.seq+1, depth=parent["depth"]+1)),
            dict(id=branch_key, value={**journal.records[branch_key], "head": "later"}),
            dict(id="current", value={**current, "head": "later"})]


@pytest.mark.parametrize("failure", [None, "partial", "complete"], ids=["success", "partial-write", "complete-write-lost-receipt"])
def test_new_head_preserves_old_birth_root_and_only_publishes_confirmed_versions(journal, adopted_log, failure):
    _, payload, _, _ = adopted_log
    head = payload["history"]["head"]
    old_version = journal.records.indexes.versions[head]
    snapshot, original_seq = journal.records.copy(), journal.seq
    original_payload = read_payload(snapshot, payload)
    changes = next_batch(journal)
    if failure:
        append = journal._append
        def fail(data):
            append(data if failure == "complete" else data[:len(data)//2])
            raise ServiceError("storage-failed", 503)
        journal._append = fail
        with pytest.raises(ServiceError, match="storage-failed"):
            journal.commit(changes)
        assert journal.faulted and journal.seq == original_seq
        assert journal.records.root is snapshot.root
        assert "later" not in journal.records.indexes.versions
        with pytest.raises(ServiceError, match="storage-failed"):
            journal.commit(changes)
    else:
        assert journal.commit(changes) == original_seq+1
        assert journal.records.indexes.view("later")["control:later"] == "new fact"
        assert "control:later" not in snapshot
    assert journal.records.indexes.versions[head] is old_version
    assert read_payload(snapshot, payload) == read_payload(journal.records, payload) == original_payload
    cold = Journal(journal.path, _validate)
    assert cold.seq == original_seq + (failure != "partial")
    assert ("later" in cold.records.indexes.versions) is (failure != "partial")
    assert read_payload(cold.records, payload) == original_payload
    try:
        # Read-only opening leaves a partial tail untouched. Explicit writer
        # recovery repairs it, then appends against the recovered committed head.
        asyncio.run(cold.arepair_tail())
        assert cold.path.read_bytes().endswith(b"\n")
        cold.commit([dict(id="control:recovered", value=True)])
        assert read_payload(cold.records, payload) == original_payload
    finally:
        cold.close()


def test_bad_sibling_record_cannot_publish_a_new_candidate_version(journal, adopted_log):
    _, payload, _, _ = adopted_log
    changes = next_batch(journal)
    item = deepcopy(journal.records["input:a"])
    item["deadlineAt"] = item["acceptedAt"]-1
    changes.append(dict(id="input:a", value=item))
    root, saved, seq = journal.records.root, journal.path.read_bytes(), journal.seq
    with pytest.raises(ServiceError, match="corrupt-session"):
        journal.commit(changes)
    assert journal.records.root is root and journal.seq == seq and not journal.faulted
    assert journal.path.read_bytes() == saved and "later" not in journal.records.indexes.versions
    assert read_payload(Journal(journal.path, _validate).records, payload) == read_payload(journal.records, payload)


def test_rejected_old_head_does_not_resume_or_prevent_public_rewind_and_explicit_resume(tmp_path):
    async def scenario():
        calls = []
        async def model(request):
            calls.append(request)
            yield dict(type="result", text="answer", stop="stop")
        core = await open_core(tmp_path, stream=model)
        session = await core.create_session(channel="chat", session_id="00000000-0000-0000-0000-000000000001", principal=OWNER)
        await turn(session, "a", "first")
        point = (await session.safe_points())["items"][-1]
        await turn(session, "b", "second")
        stored = session._stored
        head = branch(session)["head"]
        async with stored.storage:
            with pytest.raises(ServiceError, match="corrupt-session"):
                await stored.journal.acommit([dict(id="node:" + head, value=stored.records["node:" + head])])
        assert not stored.journal.faulted and len(calls) == 2
        await core.close()
        core = await open_core(tmp_path, stream=model)
        try:
            session = await core.open_session(channel="chat", session_id="00000000-0000-0000-0000-000000000001", principal=OWNER)
            assert session._stored.ready is False and len(calls) == 2
            receipt = await session.rewind(operation_id="fork", point_id=point["pointId"], expected_head=branch(session))
            assert receipt["branch"] == branch(session) and session._stored.ready is False
            assert len(calls) == 2
            await session.resume()
            assert (await turn(session, "c", "third"))["status"] == "completed"
            assert len(calls) == 3
            contents = [message["content"] for message in calls[-1]["payload"]["messages"]]
            assert "first" in contents and "second" not in contents and "third" in contents
        finally:
            await core.close()
    asyncio.run(scenario())
