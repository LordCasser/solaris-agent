import asyncio
from copy import deepcopy
from uuid import uuid4

import pytest

from solaris_agent import ModelError, ServiceError, create_agent_server, define_generation_channel, define_loop_channel
from solaris_agent.core import _validate
from solaris_agent.core.storage.journal import Journal
from solaris_agent.core.storage.timeline import Records
from solaris_agent.core.projection.usage import FIELDS, MAX_INTEGER, aggregate, merge_usage, project
from test_runtime import OWNER, HASH, PROVIDER, ROLE, Protocol


def attempt(usage=None, final=()):
    return dict(usage=usage or {}, finalFields=list(final))


def fixture(rows):
    records = Records({"init": dict(kind="generation", channel="gen", sessionId="00000000-0000-0000-0000-000000000001"),
                       "input:q": dict(requestId="q", submissionId="sub")})
    for index, (model, purpose, value) in enumerate(rows):
        ref = str(index)
        records["request:"+ref] = dict(requestRef=ref, model=model, purpose=purpose, owner=dict(submissionId="sub"), payload={})
        if purpose == "summary":
            records["request:"+ref]["summaryFor"] = "0"
        records[f"attempt:{ref}:1"] = dict(requestRef=ref, number=1, recordedAt=1, **value)
    return records


def test_metric_totals_and_cache_denominators_are_independent():
    rows = [attempt(dict(input=100, output=20, cacheRead=90), ("input", "output", "cacheRead")),
            attempt(dict(input=900, output=10), ("input", "output"))]
    value = aggregate(rows)
    assert value["tokens"]["total"] == 1030 and value["incompleteAttempts"] == 0
    assert value["tokens"]["cacheWrite"] == dict(observed=None, reportedAttempts=0, finalAttempts=0)
    assert value["cache"] == dict(eligibleAttempts=1, eligibleInputTokens=100, hitTokens=90, hitRate=.9,
                                 attemptCoverage=.5, inputCoverage=.1, nonReadInputTokens=None)
    rows[1] = attempt(dict(input=900, output=10, cacheRead=0), ("input", "output", "cacheRead"))
    assert aggregate(rows)["cache"] == dict(eligibleAttempts=2, eligibleInputTokens=1000, hitTokens=90, hitRate=.09,
                                           attemptCoverage=1, inputCoverage=1, nonReadInputTokens=910)
    empty, unknown = aggregate([]), aggregate([attempt()])
    assert empty["tokens"]["total"] == 0 and empty["cache"]["nonReadInputTokens"] == 0
    assert all(empty["tokens"][field]["observed"] == 0 for field in FIELDS)
    assert unknown["tokens"]["total"] is None and unknown["incompleteAttempts"] == 1
    assert all(unknown["tokens"][field]["observed"] is None for field in FIELDS)
    zero = aggregate([attempt(dict(input=0, output=0, cacheRead=0), ("input", "output", "cacheRead"))])
    assert zero["cache"]["attemptCoverage"] == 1 and zero["cache"]["hitRate"] is None and zero["cache"]["inputCoverage"] is None


def test_partial_final_merge_is_atomic_and_does_not_promote_older_fields():
    before = dict(input=100, cacheRead=200, output=12)
    value, final = merge_usage(before, [], dict(input=100, output=10), ["input", "output", "input"])
    assert value == dict(input=100, output=10, cacheRead=200) and final == ["input", "output"]
    assert before == dict(input=100, cacheRead=200, output=12)
    with pytest.raises(ModelError, match="invalid-usage"):
        merge_usage(value, final, dict(cacheRead=200), ["cacheRead"])
    value, final = merge_usage(value, final, dict(cacheRead=60.0, cacheWrite=30, reasoning=5), ["cacheRead", "cacheWrite", "reasoning"])
    assert value["cacheRead"] == 60 and type(value["cacheRead"]) is int
    assert aggregate([attempt(value, final)])["tokens"]["total"] == 110
    assert merge_usage(value, final, dict(output=10), [])[1] == list(FIELDS)
    with pytest.raises(ModelError, match="invalid-usage"):
        merge_usage(value, final, dict(output=11), [])


@pytest.mark.parametrize("usage,final", [({"input": True}, []), ({"input": -1}, []), ({"input": 1.5}, []), ({"input": MAX_INTEGER+1}, []),
    ({"total": 1}, []), ({}, ["input"]), ({"input": 1}, ["missing"]), ({"cacheRead": 0}, ["cacheRead"]),
    ({"input": 1, "cacheWrite": 2}, ["input", "cacheWrite"]), ({"output": 1, "reasoning": 2}, ["output", "reasoning"]), ({}, "input")])
def test_invalid_usage_rejects_whole_event(usage, final):
    previous = {"output": 3}
    with pytest.raises(ModelError, match="invalid-usage"):
        merge_usage(previous, [], usage, final)
    assert previous == {"output": 3}


def test_grouping_uses_selected_model_and_purpose_and_checks_overflow():
    records = fixture([("b/shared", "answer", attempt(dict(input=100, output=20, cacheRead=90), ("input", "output", "cacheRead"))),
                       ("a/shared", "summary", attempt(dict(input=900, output=10), ("input", "output")))])
    result = project(records, 5)
    assert [group["model"] for group in result["byModel"]] == ["a/shared", "b/shared"]
    assert [group["purpose"] for group in result["byPurpose"]] == ["answer", "summary"]
    assert result["totals"]["tokens"]["total"] == 1030 and result["snapshot"] == dict(commitSeq=5)
    with pytest.raises(ServiceError, match="usage-overflow") as error:
        aggregate([attempt(dict(input=MAX_INTEGER)), attempt(dict(input=1))])
    assert error.value.status == 503
    records["attempt:1:1"]["requestRef"] = "missing"
    with pytest.raises(ServiceError, match="corrupt-session"):
        project(records, 5)


async def server(directory, stream, authorize=lambda _: True, *, channels=None, providers=None):
    channel = define_generation_channel(name="gen", version="1", generate={**ROLE, "sampling": {"maxOutputTokens": 32}}, read_output=lambda text, _: text)
    return await create_agent_server(data_dir=directory, channels=channels or [channel], providers=providers or [PROVIDER], implementation_hashes={channel.name: HASH for channel in channels or [channel]},
                                     authorize=authorize, resolve_credential=lambda *_: "key", protocol=Protocol(stream))


async def finish(core, request_id="q"):
    session = await core.create_session(channel="gen", session_id=str(uuid4()), principal=OWNER)
    assert (await (await session.submit(request_id=request_id, content="input")).wait())["status"] == "completed"
    return session


def test_session_usage_preserves_partial_confirmation_and_reopens_without_catalog(tmp_path):
    async def scenario():
        async def stream(_request):
            yield dict(type="usage", usage=dict(input=100, cacheRead=60), finalFields=[])
            yield dict(type="usage", usage=dict(input=100, output=20), finalFields=["input", "output"])
            yield dict(type="result", text="done", stop="stop")
        core = await server(tmp_path, stream)
        session = await finish(core)
        value = await session.usage(request_id="q")
        assert value["totals"]["tokens"]["total"] == 120
        assert value["totals"]["tokens"]["cacheRead"] == dict(observed=60, reportedAttempts=1, finalAttempts=0)
        assert value["totals"]["cache"]["eligibleAttempts"] == 0
        await core.close()
        core = await create_agent_server(data_dir=tmp_path, channels=[], providers=[], implementation_hashes={channel.name: "b"*64 for channel in []},
            authorize=lambda access: access["sources"] == [] and "model" not in access, resolve_credential=lambda *_: (_ for _ in ()).throw(AssertionError()))
        try:
            reopened = await core.open_session(channel="gen", session_id=session.session_id, principal=OWNER)
            assert await reopened.usage(request_id="q") == value
            with pytest.raises(ServiceError, match="forbidden"):
                await reopened.view()
        finally:
            await core.close()
    asyncio.run(scenario())


def test_statistics_capture_snapshot_before_authorization_and_recheck_delivery(tmp_path):
    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()
        reading, denied, checks = False, False, 0
        async def authorize(access):
            nonlocal checks
            if access["action"] == "read" and reading:
                assert access["sources"] == [] and "model" not in access
                checks += 1
                if checks == 1:
                    entered.set()
                    await release.wait()
                if denied:
                    return False
            return True
        async def stream(_request):
            yield dict(type="result", text="done", stop="stop")
        core = await server(tmp_path, stream, authorize)
        try:
            session = await finish(core)
            stored = session._stored
            key, old = next((key, value) for key, value in stored.records.items() if key.startswith("attempt:"))
            seq = stored.journal.seq
            reading = True
            task = asyncio.create_task(session.usage())
            await entered.wait()
            async with stored.storage:
                await stored.commit([dict(id=key, value={**old, "usage": dict(input=10, output=2), "finalFields": ["input", "output"]})])
            release.set()
            result = await task
            assert result["snapshot"]["commitSeq"] == seq and result["totals"]["tokens"]["total"] is None
            assert (await session.usage())["totals"]["tokens"]["total"] == 12
            checks = 0
            entered.clear(); release.clear()
            task = asyncio.create_task(session.usage())
            await entered.wait()
            denied = True; release.set()
            with pytest.raises(ServiceError, match="forbidden"):
                await task
        finally:
            release.set()
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("kind", ["usage", "result"])
def test_confirming_missing_value_rejects_without_changing_saved_usage(tmp_path, kind):
    async def scenario():
        async def stream(_request):
            yield dict(type="usage", usage=dict(output=3))
            yield dict(type=kind, text="must not complete", stop="stop", finalFields=["input"])
        core = await server(tmp_path, stream)
        try:
            session = await core.create_session(channel="gen", session_id=str(uuid4()), principal=OWNER)
            terminal = await (await session.submit(request_id="q", content="input")).wait()
            assert terminal == dict(status="failed", code="invalid-usage")
            saved = next(value for key, value in session._stored.records.items() if key.startswith("attempt:"))
            assert saved["usage"] == dict(output=3) and saved["finalFields"] == []
        finally:
            await core.close()
    asyncio.run(scenario())


def test_http_usage_scope_shape_and_errors(tmp_path):
    from aiohttp.test_utils import TestClient, TestServer
    from http_server import create_http_app
    async def scenario():
        async def stream(_request):
            yield dict(type="result", text="done", stop="stop", usage=dict(input=4, output=2), finalFields=["input", "output"])
        core = await server(tmp_path, stream)
        session = await finish(core)
        client = TestClient(TestServer(create_http_app(core, lambda _: OWNER)))
        await client.start_server()
        try:
            url = f"/channels/gen/sessions/{session.session_id}/usage"
            response = await client.get(url)
            assert response.status == 200 and await response.json() == await session.usage()
            for query, status, code in (("?branch=main", 400, "invalid-usage-scope"), ("?investigationRef=x", 400, "invalid-usage-scope"),
                                        ("?requestId=missing", 404, "usage-scope-not-found"), ("?requestId=q&investigationRef=x", 404, "usage-scope-not-found")):
                response = await client.get(url+query)
                assert response.status == status and (await response.json())["error"]["code"] == code
        finally:
            await client.close(); await core.close()
    asyncio.run(scenario())


def test_actual_summary_is_counted_once_in_parent_and_investigation(tmp_path):
    from test_tool_facts_end import test_compaction_preserves_end_schema_and_system_obligation as compact
    compact(tmp_path)
    async def scenario():
        path = next(tmp_path.rglob("main.jsonl"))
        core = await create_agent_server(data_dir=tmp_path, channels=[], providers=[], implementation_hashes={channel.name: "b"*64 for channel in []},
            authorize=lambda _: True, resolve_credential=lambda *_: (_ for _ in ()).throw(AssertionError()))
        try:
            session = await core.open_session(channel="workflow", session_id=path.parent.name, principal={"namespace": "facts", "id": "owner", "scope": "test"})
            ref = next(key for key in session._stored.records if key.startswith("conversation:"))
            total = await session.usage()
            child = await session.usage(request_id="run", investigation_ref=ref)
            assert total["totals"]["attempts"] == child["totals"]["attempts"] == 5
            assert {group["purpose"]: group["usage"]["attempts"] for group in total["byPurpose"]} == dict(answer=4, summary=1)
            assert (await session.usage(request_id="run"))["totals"] == total["totals"]
        finally:
            await core.close()
    asyncio.run(scenario())


def test_loop_keeps_all_rounds_and_investigation_names_are_scoped(tmp_path):
    async def scenario():
        finished = asyncio.Event()
        rounds = 0
        def initial(_):
            nonlocal rounds
            value = rounds
            rounds += 1
            return dict(round=value)
        async def advance(checkpoint, context):
            child = await context.investigate("scan", "a" if checkpoint["round"] == 0 else "b", "inspect")
            if child["status"] == "completed":
                await context.finish("done")
                if checkpoint["round"] == 1:
                    finished.set()
        role = {**ROLE, "end": {"type": "object", "properties": {"report": {"type": "string"}}, "required": ["report"]}}
        channel = define_loop_channel(name="loop", version="1", interval_ms=100, configurations=dict(a=role, b={**role, "model": "model/other"}),
            initial=initial, advance=advance, read_output=lambda text, _: text)
        p = deepcopy(PROVIDER)
        p["models"].append({**p["models"][0], "id": "other", "wireModelId": "text"})
        async def stream(_request):
            yield dict(type="usage", usage=dict(input=100, output=20), finalFields=["input", "output"])
            yield dict(type="result", text="", stop="tools", toolCalls=[dict(id="end", name="end", arguments='{"report":"done"}')])
        core = await server(tmp_path, stream, channels=[channel], providers=[p])
        try:
            session = await core.create_session(channel="loop", session_id=str(uuid4()), principal=OWNER)
            await session.submit(request_id="first", content="run")
            await asyncio.wait_for(finished.wait(), 3)
            await session.cancel()
            inputs = [value for key, value in session._stored.records.items() if key.startswith("input:")]
            assert len(inputs) == 2
            total = await session.usage()
            assert total["totals"]["attempts"] == 2 and total["totals"]["tokens"]["total"] == 240
            assert [value["model"] for value in total["byModel"]] == ["model/other", "model/text"]
            investigations = [key for key in session._stored.records if key.startswith("conversation:")]
            for item in inputs:
                own = next(ref for ref in investigations if session._stored.records[ref]["ownerSubmissionId"] == item["submissionId"])
                other = next(ref for ref in investigations if ref != own)
                assert (await session.usage(request_id=item["requestId"], investigation_ref=own))["totals"]["tokens"]["total"] == 120
                with pytest.raises(ServiceError, match="usage-scope-not-found"):
                    await session.usage(request_id=item["requestId"], investigation_ref=other)
        finally:
            await core.close()
    asyncio.run(scenario())


def test_interactive_queued_and_discarded_inputs_are_empty_and_cancel_preserves_usage(tmp_path):
    from solaris_agent import define_interactive_channel
    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()
        async def stream(_request):
            yield dict(type="usage", usage=dict(input=10, output=2), finalFields=["input", "output"])
            entered.set()
            await release.wait()
            yield dict(type="result", text="done", stop="stop")
        core = await server(tmp_path, stream, channels=[define_interactive_channel(name="chat", version="1", conversation=ROLE)])
        try:
            session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
            branch = session._stored.records["current"]["branchId"]
            first = await session.submit(request_id="first", content="one", branch_id=branch)
            await entered.wait()
            await session.submit(request_id="queued", content="two", branch_id=branch)
            assert (await session.usage(request_id="queued"))["totals"]["attempts"] == 0
            await session.cancel(branch_id=branch)
            await first.wait()
            assert (await session.usage(request_id="queued"))["totals"]["attempts"] == 0
            assert (await session.usage(request_id="first"))["totals"]["tokens"]["total"] == 12
        finally:
            release.set()
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("missing", ["requestRef", "model", "owner", "purpose"])
def test_request_identity_missing_fields_reject_hot_and_independent_cold(tmp_path, missing):
    import json
    async def scenario():
        async def stream(_request):
            yield dict(type="result", text="done", stop="stop")
        core = await server(tmp_path, stream)
        try:
            session = await finish(core)
            key, old = next((key, value) for key, value in session._stored.records.items() if key.startswith("request:"))
            malformed = deepcopy(old)
            del malformed[missing]
            with pytest.raises(ServiceError, match="corrupt-session"):
                session._stored.journal._prepare([dict(id=key, value=malformed)])
            new = {**malformed, "requestRef": "new"} if missing != "requestRef" else malformed
            with pytest.raises(ServiceError, match="corrupt-session"):
                session._stored.journal._prepare([dict(id="request:new", value=new)])
            path = tmp_path / "corrupt.jsonl"
            path.write_bytes(session._stored.journal.path.read_bytes() + (json.dumps(dict(version=1, seq=session._stored.journal.seq+1, changes=[dict(id=key, value=malformed)]))+"\n").encode())
            with pytest.raises(ServiceError, match="corrupt-session"):
                Journal(path, _validate)
        finally:
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("failure", [None, "partial", "complete"], ids=["confirmed", "half-line", "complete-line-lost-receipt"])
def test_usage_update_owns_thread_until_publication_or_fault_even_after_cancel_and_close(tmp_path, failure):
    import threading
    async def scenario():
        async def stream(_request):
            yield dict(type="result", text="done", stop="stop")
        core = await server(tmp_path, stream)
        session = await finish(core)
        stored = session._stored
        old, seq = stored.journal.records.copy(), stored.journal.seq
        key, saved = next((key, value) for key, value in old.items() if key.startswith("attempt:"))
        entered, release = threading.Event(), threading.Event()
        append = stored.journal._append
        def held(data):
            entered.set()
            assert release.wait(5)
            append(data if failure != "partial" else data[:len(data)//2])
            if failure:
                raise ServiceError("storage-failed", 503)
        stored.journal._append = held
        async def update():
            async with stored.storage:
                await stored.commit([dict(id=key, value={**saved, "usage": dict(input=100, output=20, cacheRead=90), "finalFields": ["input", "output", "cacheRead"]})])
        task = asyncio.create_task(update())
        assert await asyncio.wait_for(asyncio.to_thread(entered.wait, 2), 3)
        task.cancel(); await asyncio.sleep(0); task.cancel()
        closing = asyncio.create_task(core.close())
        await asyncio.sleep(0)
        assert not closing.done() and stored.journal.seq == seq
        release.set()
        results = await asyncio.wait_for(asyncio.gather(task, closing, return_exceptions=True), 3)
        assert isinstance(results[0], ServiceError if failure else asyncio.CancelledError) and results[1] is None
        assert not stored.pending_io and not stored.storage.locked()
        assert project(old, seq)["totals"]["tokens"]["total"] is None
        assert stored.journal.seq == seq + (failure is None)
        data = stored.journal.path.read_bytes()
        reopened = await create_agent_server(data_dir=tmp_path, channels=[], providers=[], implementation_hashes={channel.name: "b"*64 for channel in []},
            authorize=lambda _: True, resolve_credential=lambda *_: (_ for _ in ()).throw(AssertionError()))
        try:
            handle = await reopened.open_session(channel="gen", session_id=session.session_id, principal=OWNER)
            result = await handle.usage()
            assert result["totals"]["attempts"] == 1
            assert result["totals"]["tokens"]["total"] == (None if failure == "partial" else 120)
            assert await handle.usage() == result
            assert stored.journal.path.read_bytes() == data
        finally:
            await reopened.close()
    asyncio.run(scenario())


def test_local_close_during_usage_authorization_blocks_delivery(tmp_path):
    async def scenario():
        reading = False
        entered, release = asyncio.Event(), asyncio.Event()
        async def authorize(_access):
            if reading:
                entered.set(); await release.wait()
            return True
        async def stream(_request):
            yield dict(type="result", text="done", stop="stop")
        core = await server(tmp_path, stream, authorize)
        try:
            session = await finish(core)
            reading = True
            task = asyncio.create_task(session.usage())
            await entered.wait()
            await session.close()
            release.set()
            with pytest.raises(ServiceError, match="session-closed"):
                await task
        finally:
            release.set(); await core.close()
    asyncio.run(scenario())


def test_request_owner_json_type_is_fixed_with_its_birth_scope(tmp_path):
    from solaris_agent import define_workflow_channel
    async def scenario():
        async def stream(_request):
            yield dict(type="result", text="done", stop="stop")
        async def advance(_checkpoint, context):
            result = await context.request("step", "main", "input")
            if result["status"] == "completed":
                await context.finish("done")
        channel = define_workflow_channel(name="flow", version="1", configurations=dict(main=ROLE), initial=lambda _: {}, advance=advance, read_output=lambda text, _: text)
        core = await server(tmp_path, stream, channels=[channel])
        try:
            session = await core.create_session(channel="flow", session_id=str(uuid4()), principal=OWNER)
            await (await session.submit(branch_id=session._stored.records["current"]["branchId"], request_id="q", content="input")).wait()
            key, request = next((key, value) for key, value in session._stored.records.items() if key.startswith("request:"))
            assert request["owner"]["revision"] == 0
            with pytest.raises(ServiceError, match="corrupt-session"):
                session._stored.journal._prepare([dict(id=key, value={**request, "owner": {**request["owner"], "revision": False}})])
        finally:
            await core.close()
    asyncio.run(scenario())
