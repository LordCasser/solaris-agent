import asyncio
import json
import threading
from uuid import uuid4

import pytest

from solaris_agent import ServiceError, create_agent_server, define_workflow_channel, define_tool
from solaris_agent.core.context import read_history, read_payload, summary_payload, select_range
from solaris_agent.core.storage.timeline import append, entries, at, History, Records
from test_runtime import OWNER, PROVIDER, HASH, ROLE, Protocol, chat


async def open_core(directory, channels=None, stream=None, authorize=None, tools=()):
    async def default(request):
        yield dict(type="result", text="answer:" + request["payload"]["messages"][-1]["content"], stop="stop")
    return await create_agent_server(data_dir=directory, channels=channels or [chat()], providers=[PROVIDER], registered_tools=tools,
        implementation_hashes={channel.name: HASH for channel in channels or [chat()]}, authorize=authorize or (lambda _: True), resolve_credential=lambda *_: "secret", protocol=Protocol(stream or default))


def branch(session):
    return dict(session._stored.records["current"])


async def settle(session):
    job = session._stored.job
    if job:
        await asyncio.wait_for(asyncio.shield(job), 3)


async def turn(session, request_id, content):
    receipt = await session.submit(branch_id=branch(session)["branchId"], request_id=request_id, content=content)
    result = await asyncio.wait_for(receipt.wait(), 3)
    await settle(session)
    return result


def test_branches_keep_old_payload_pages_receipts_and_rebuild(tmp_path):
    async def scenario():
        model_inputs = []
        async def model(request):
            model_inputs.append(request["payload"])
            yield dict(type="result", text="response:" + request["payload"]["messages"][-1]["content"], stop="stop")
        core = await open_core(tmp_path, stream=model)
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        a = branch(session)
        start = (await session.safe_points())["items"][0]
        with pytest.raises(ServiceError, match="invalid-branch-id"):
            await session.submit(request_id="missing", content="no branch")
        for name in ("A1", "A2", "A3"):
            assert (await turn(session, name, name))["status"] == "completed"
        point = (await session.safe_points())["items"][-1]
        at_three = branch(session)
        await turn(session, "A4", "A4")
        a4 = branch(session)
        page = await session.messages(limit=2)
        frozen = [(key, value["payload"], read_payload(session._stored.records, value["payload"])) for key, value in session._stored.records.items() if key.startswith("request:")]
        receipt = await session.rewind(operation_id="fork", point_id=point["pointId"], expected_head=a4)
        b = branch(session)
        assert b["branchId"] != a["branchId"] and b["head"] == at_three["head"]
        assert (await session.view())["active"] is False
        assert "latestInput" not in await session.view()
        assert len(model_inputs) == 4
        with pytest.raises(ServiceError, match="stale-branch"):
            await session.submit(branch_id=a["branchId"], request_id="stale", content="stale")
        assert not (await session.submit(branch_id=b["branchId"], request_id="A4", content="changed")).created
        await turn(session, "B4", "B4")
        assert "A4" not in [message["content"] for message in model_inputs[-1]["messages"]]
        assert [message["content"] for message in model_inputs[-1]["messages"] if message["role"] == "user"] == ["A1", "A2", "A3", "B4"]
        assert (await session.find_input("A4"))["branchId"] == a["branchId"]
        assert (await session.find_input("A4"))["historyHead"] == a4["head"]
        assert all(item["branchId"] == a["branchId"] for item in (await session.safe_points())["items"][:-1])
        next_page = await session.messages(cursor=page["cursor"], limit=100)
        assert next_page["branchId"] == a["branchId"] and next_page["head"] == a4["head"]
        assert "A4" in [m["content"] for m in next_page["items"]]
        with pytest.raises(ServiceError, match="invalid-cursor"):
            await session.messages(branch_id=b["branchId"], cursor=page["cursor"])
        c = await session.rewind(operation_id="fork-again", point_id=start["pointId"], expected_head=branch(session))
        assert await session.rewind(operation_id="fork", point_id=point["pointId"], expected_head=a4) == {**receipt, "created": False}
        assert branch(session) == c["branch"]
        with pytest.raises(ServiceError, match="rewind-id-conflict"):
            await session.rewind(operation_id="fork", point_id=start["pointId"], expected_head=a4)
        for _, payload, original in frozen:
            assert read_payload(session._stored.records, payload) == original
        sid, final = session.session_id, branch(session)
        all_points = await session.safe_points(branch_id=a["branchId"])
        await core.close()
        core = await open_core(tmp_path, stream=model)
        try:
            session = await core.open_session(channel="chat", session_id=sid, principal=OWNER)
            assert branch(session) == final
            assert await session.safe_points(branch_id=a["branchId"]) == all_points
            assert await session.rewind(operation_id="fork", point_id=point["pointId"], expected_head=a4) == {**receipt, "created": False}
            assert len(model_inputs) == 5
        finally:
            await core.close()
    asyncio.run(scenario())


def test_workflow_parent_safe_point_and_fresh_continuation_inherits_facts(tmp_path):
    async def scenario():
        parses, initials, model_calls = [], [], []
        child_seen, parent_save, final_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
        gate = asyncio.Event()
        original_ref = None
        async def advance(cp, ctx):
            nonlocal original_ref
            if cp["stage"] == 0:
                child = await ctx.investigate("probe", "worker", ctx.input["value"])
                if child["status"] == "completed":
                    original_ref = child["ref"]
                    child_seen.set()
                    await gate.wait()
                    await ctx.save(dict(stage=1, ref=child["ref"], initial=cp["initial"]))
                    parent_save.set()
            else:
                facts = await ctx.tool_facts(cp["ref"])
                result = await ctx.request("final", "finish", "final")
                if result["status"] == "completed":
                    await ctx.finish(json.dumps(dict(value=ctx.input, initial=cp["initial"], names=[f["name"] for f in facts["items"]])))
        def parse(value):
            parses.append(value)
            return dict(value=value, token=str(uuid4()))
        def initial(value):
            initials.append(value)
            return dict(stage=0, initial=str(uuid4()))
        worker = {**ROLE, "end": {"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]}}
        definition = define_workflow_channel(name="flow", version="1", configurations=dict(worker=worker, finish=ROLE), parse_input=parse, initial=initial, advance=advance, read_output=lambda text, _: json.loads(text))
        async def model(request):
            model_calls.append(request)
            if request["payload"].get("tools"):
                yield dict(type="result", text="", stop="tools", toolCalls=[dict(id="end", name="end", arguments='{"answer":"saved"}')])
            else:
                final_started.set()
                if len(model_calls) == 2:
                    await asyncio.Event().wait()
                yield dict(type="result", text="done", stop="stop")
        core = await open_core(tmp_path, [definition], model)
        session = await core.create_session(channel="flow", session_id=str(uuid4()), principal=OWNER)
        original = await session.submit(branch_id=branch(session)["branchId"], request_id="A", content="task")
        await asyncio.wait_for(child_seen.wait(), 3)
        assert [p["kind"] for p in (await session.safe_points())["items"]] == ["workflow-start"]
        gate.set()
        await asyncio.wait_for(parent_save.wait(), 3)
        await asyncio.wait_for(final_started.wait(), 3)
        point = (await session.safe_points())["items"][-1]
        assert point["kind"] == "workflow-checkpoint"
        with pytest.raises(ServiceError, match="rewind-busy"):
            await session.rewind(operation_id="busy", point_id=point["pointId"], expected_head=branch(session))
        await session.cancel(branch_id=branch(session)["branchId"])
        await settle(session)
        previous = await original.wait()
        assert previous["status"] == "cancelled"
        old_deadline = session._stored.input("A")["deadlineAt"]
        old_owner = session._stored.records[original_ref]["ownerSubmissionId"]
        await session.rewind(operation_id="continue", point_id=point["pointId"], expected_head=branch(session))
        with pytest.raises(ServiceError, match="invalid-input"):
            await session.submit(branch_id=branch(session)["branchId"], request_id="bad", content="new body")
        continuation = await session.submit(branch_id=branch(session)["branchId"], request_id="B", continuation=True)
        assert (await continuation.wait())["status"] == "completed"
        assert len(parses) == len(initials) == 1
        assert session._stored.input("B")["parsed"] == session._stored.input("A")["parsed"]
        assert session._stored.input("B")["deadlineAt"] >= old_deadline
        assert session._stored.records[original_ref]["ownerSubmissionId"] == old_owner
        assert len(model_calls) == 3
        inherited = await session.tool_facts(original_ref, request_id="B")
        assert inherited["items"][0]["submissionId"] == old_owner
        assert (await session.find_input("A"))["status"] == "cancelled"
        await core.close()
    asyncio.run(scenario())


def test_rewind_caller_cancellation_does_not_undo_thread_commit(tmp_path):
    async def scenario():
        core = await open_core(tmp_path)
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        point = (await session.safe_points())["items"][0]
        await turn(session, "A", "A")
        expected = branch(session)
        stored = session._stored
        original = stored.journal._append
        entered, release = threading.Event(), threading.Event()
        def held(data):
            entered.set()
            release.wait(5)
            original(data)
        stored.journal._append = held
        task = asyncio.create_task(session.rewind(operation_id="cancelled-waiter", point_id=point["pointId"], expected_head=expected))
        await asyncio.to_thread(entered.wait, 3)
        task.cancel()
        task.cancel()
        assert branch(session) == expected
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        stored.journal._append = original
        assert branch(session) != expected and stored.partial is None
        committed = branch(session)
        receipt = await session.rewind(operation_id="cancelled-waiter", point_id=point["pointId"], expected_head=expected)
        assert receipt["branch"] == committed
        await core.close()
    asyncio.run(scenario())


def test_branch_authorization_excludes_sibling_and_cancel_race(tmp_path):
    async def scenario():
        denied = False
        cancel_wait, cancel_release = asyncio.Event(), asyncio.Event()
        async def authorize(access):
            if access["action"] == "cancel":
                cancel_wait.set()
                await cancel_release.wait()
            return not (denied and access["action"] == "read" and ("secret" in access["sources"] or access.get("tool", {}).get("arguments") == {"query": "private"}))
        tool = define_tool(name="lookup", description="lookup", parameters={"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}, sources=["secret"], execute=lambda *_: {"data": "private evidence"})
        async def model(request):
            messages = request["payload"]["messages"]
            if messages[-1]["content"] == "private":
                yield dict(type="result", text="", stop="tools", toolCalls=[dict(id="same", name="lookup", arguments='{"query":"private"}')])
            else:
                yield dict(type="result", text="answer", stop="stop")
        core = await open_core(tmp_path, [chat(tools=["lookup"], conversation={**ROLE, "tools": ["lookup"]})], model, authorize, [tool])
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        await turn(session, "prefix", "prefix")
        prefix_head = branch(session)["head"]
        point = (await session.safe_points())["items"][-1]
        await turn(session, "A", "private")
        a = branch(session)
        old_turn = (await session.find_input("A"))["turnId"]
        cancelling = asyncio.create_task(session.cancel(branch_id=a["branchId"]))
        await cancel_wait.wait()
        denied = True
        await session.rewind(operation_id="fork", point_id=point["pointId"], expected_head=a)
        assert [m["content"] for m in (await session.messages())["items"]] == ["prefix", "answer"]
        assert (await session.find_input("prefix"))["historyHead"] == prefix_head
        duplicate = await session.submit(branch_id=branch(session)["branchId"], request_id="prefix", content="changed")
        assert not duplicate.created and duplicate.input["historyHead"] == prefix_head
        events = [event async for event in session.watch(request_id="prefix")]
        assert events[-1]["input"]["historyHead"] == prefix_head and events[-1]["type"] == "result"
        with pytest.raises(ServiceError, match="forbidden"):
            await session.messages(branch_id=a["branchId"])
        cancel_release.set()
        with pytest.raises(ServiceError, match="stale-branch"):
            await cancelling
        before = branch(session)
        exact = await session.cancel(branch_id=a["branchId"], turn_id=old_turn)
        assert exact["status"] == "completed" and branch(session) == before
        await core.close()
    asyncio.run(scenario())


def test_persistent_sequence_shared_tail_and_sparse_payload_reads():
    root = None
    for i in range(5000):
        root = append(root, str(i))
    old = tuple(entries(root))
    left, right = append(root, "A"), append(root, "B")
    assert tuple(entries(root)) == old
    assert at(left, 5000) == "A" and at(right, 5000) == "B"
    assert root.height < 15
    assert isinstance(root.left.entries, tuple)
    class Count(Records):
        reads = 0
        def __getitem__(self, key):
            if key.startswith("message:"):
                self.reads += 1
            return super().__getitem__(key)
    records = Count()
    messages, inputs = None, None
    for i in range(5000):
        key = f"message:h:{i}"
        records[key] = dict(role="assistant", content="body" * 50)
        if i in (2, 2000):
            records[key] = dict(role="user", content=str(i), turnId=str(i))
            records["turn:"+str(i)] = "input:"+str(i)
            records["input:"+str(i)] = dict(content=str(i), requestId=str(i), submissionId=str(i))
            inputs = append(inputs, (i, key))
        messages = append(messages, key)
    records.indexes.histories["r"] = History(messages, inputs)
    records["history:r"] = dict(conversationId="h", count=5000, entries=[])
    records["init"] = dict(kind="interactive", owner=OWNER)
    records["request:s"] = dict(result=dict(text="summary"))
    records["compaction:c"] = dict(historyId="h", historyRef="r", **{"from": 0, "to": 4995}, summary="s", replacement="new")
    payload = dict(model="m", maxOutputTokens=10, history=dict(id="h", ref="r", count=5000, compaction="c"))
    projected = read_payload(records, payload)["messages"]
    assert len(projected) == 8 and records.reads <= 10
    assert sum("Historical accepted input" in m["content"] for m in projected) == 2
    records.reads = 0
    span = select_range(records, payload, 0, "active", 0, lambda _: 1)
    assert span == {"from": 0, "to": 4999} and records.reads <= 6
    records.reads = 0
    source = summary_payload(records, payload, span)
    material = json.loads(source["messages"][1]["content"].split("\n", 1)[1])
    assert records.reads < 20
    assert {"message:h:2", "message:h:2000", "2", "2000"} <= set(material["references"])



def test_summary_notes_and_rolling_projection_use_original_gaps():
    messages = [dict(role="assistant", content=f"m{i}") for i in range(8)]
    records = {"init": dict(kind="interactive", owner=OWNER), **{f"message:h:{i}": m for i, m in enumerate(messages)}}
    history = dict(id="h", count=8, notes=[dict(before=i, content=f"note{i}") for i in (1, 2, 4, 8)])
    payload = dict(history=history, model="m", maxOutputTokens=10)
    material = json.loads(summary_payload(records, payload, {"from": 1, "to": 4})["messages"][1]["content"].split("\n", 1)[1])
    assert [m["content"] for m in material["messages"]] == ["note1", "m1", "note2", "m2", "m3"]
    records["request:s1"] = dict(result=dict(text="S1"))
    records["compaction:c1"] = dict(historyId="h", **{"from": 1, "to": 4}, summary="s1", replacement="r")
    history["compaction"] = "c1"
    material = json.loads(summary_payload(records, payload, {"from": 1, "to": 6})["messages"][1]["content"].split("\n", 1)[1])
    assert [m["content"] for m in material["messages"]][1:] == ["note4", "m4", "m5"]
    result = read_payload(records, payload)["messages"]
    assert sum(m["content"] == "note4" for m in result) == sum(m["content"] == "note8" for m in result) == 1


def test_failed_rewind_append_never_publishes_candidate_and_repairs_tail(tmp_path):
    async def scenario():
        core = await open_core(tmp_path)
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        point = (await session.safe_points())["items"][0]
        await turn(session, "A", "A")
        before = branch(session)
        stored, sid = session._stored, session.session_id
        roots = dict(stored.journal.records.indexes.versions)
        def fail(data):
            stored.journal._handle.write(data[:len(data)//2])
            raise ServiceError("storage-failed", 503)
        stored.journal._append = fail
        with pytest.raises(ServiceError, match="storage-failed"):
            await session.rewind(operation_id="half", point_id=point["pointId"], expected_head=before)
        assert branch(session) == before and stored.journal.faulted
        assert stored.journal.records.indexes.versions == roots
        await core.close()
        core = await open_core(tmp_path)
        try:
            session = await core.open_session(channel="chat", session_id=sid, principal=OWNER)
            assert branch(session) == before
            await session.resume()
            result = await session.rewind(operation_id="half", point_id=point["pointId"], expected_head=before)
            assert result["branch"] == branch(session) and result["branch"] != before
        finally:
            await core.close()
    asyncio.run(scenario())


def test_empty_forks_share_exact_version_and_sequence_allocations_are_bounded(tmp_path, monkeypatch):
    import solaris_agent.core.storage.timeline as timeline
    root = None
    for i in range(8192):
        root = append(root, i)
    allocated = []
    original = timeline.Sequence
    def counted(*args, **kwargs):
        allocated.append(1)
        return original(*args, **kwargs)
    monkeypatch.setattr(timeline, "Sequence", counted)
    extended = append(root, "last")
    assert len(allocated) < 3 * root.height + 3
    assert at(root, 8191) == 8191 and at(extended, 8192) == "last"
    visits = []
    iterator = timeline.entries
    def counted_entries(node, start=0, stop=None):
        visits.append(1)
        yield from iterator(node, start, stop)
    monkeypatch.setattr(timeline, "entries", counted_entries)
    assert list(timeline.entries(root, 8190, 8192)) == [8190, 8191]
    assert len(visits) < 3 * root.height
    async def scenario():
        core = await open_core(tmp_path)
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        point = (await session.safe_points())["items"][0]
        indexes = session._stored.journal.records.indexes
        version = indexes.versions[branch(session)["head"]]
        count = len(indexes.versions)
        for i in range(80):
            before = branch(session)
            await session.rewind(operation_id=f"empty-{i}", point_id=point["pointId"], expected_head=before)
            assert indexes.versions[branch(session)["head"]] is version
            with pytest.raises(ServiceError, match="stale-branch"):
                await session.rewind(operation_id=f"stale-{i}", point_id=point["pointId"], expected_head=before)
        assert len(indexes.versions) == count
        assert (await session.messages())["items"] == []
        await core.close()
    asyncio.run(scenario())


def test_damaged_original_node_or_message_rejected_on_reopen(tmp_path):
    async def make(directory):
        core = await open_core(directory)
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        await turn(session, "A", "A")
        path, sid = session._stored.journal.path, session.session_id
        await core.close()
        return path, sid
    for missing in ("node:", "message:"):
        directory = tmp_path/missing[:-1]
        path, sid = asyncio.run(make(directory))
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        target = next(change["id"] for row in rows for change in row["changes"] if change["id"].startswith(missing))
        for row in rows:
            row["changes"] = [change for change in row["changes"] if change["id"] != target]
        path.write_text("".join(json.dumps(row)+"\n" for row in rows))
        async def reopen():
            core = await open_core(directory)
            try:
                with pytest.raises(ServiceError, match="corrupt-session"):
                    await core.open_session(channel="chat", session_id=sid, principal=OWNER)
            finally:
                await core.close()
        asyncio.run(reopen())


def test_forged_safe_points_into_active_turn_or_unadopted_child_fail_cold_replay(tmp_path):
    async def scenario(kind):
        seen = asyncio.Event()
        if kind == "interactive":
            async def model(_):
                seen.set()
                await asyncio.Event().wait()
                yield dict(type="result", text="late", stop="stop")
            channels = [chat()]
            name = "chat"
        else:
            async def advance(cp, ctx):
                child = await ctx.investigate("child", "worker", "material")
                if child["status"] == "completed":
                    seen.set()
                    await asyncio.Event().wait()
            worker = {**ROLE, "end": {"type": "object"}}
            channels = [define_workflow_channel(name="flow", version="1", configurations=dict(worker=worker), initial=lambda _: {}, advance=advance, read_output=lambda text, _: text)]
            name = "flow"
            async def model(_):
                yield dict(type="result", text="", stop="tools", toolCalls=[dict(id="end", name="end", arguments="{}")])
        directory = tmp_path/kind
        core = await open_core(directory, channels, model)
        session = await core.create_session(channel=name, session_id=str(uuid4()), principal=OWNER)
        await session.submit(branch_id=branch(session)["branchId"], request_id="A", content="task")
        await asyncio.wait_for(seen.wait(), 3)
        sid, path, current = session.session_id, session._stored.journal.path, branch(session)
        workflow_key = "workflow:" + session._stored.input("A")["submissionId"]
        await core.close()
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        target = next(row for row in rows if any(item["id"] == "node:"+current["head"] for item in row["changes"]))
        point = dict(pointId="forged", branchId=current["branchId"], head=current["head"], commitSeq=target["seq"], kind="interactive-turn" if kind == "interactive" else "workflow-checkpoint", requestId="A")
        if kind == "workflow":
            point["workflowKey"] = workflow_key
        target["changes"].append(dict(id="point:forged", value=point))
        path.write_text("".join(json.dumps(row)+"\n" for row in rows))
        core = await open_core(directory, channels, model)
        try:
            with pytest.raises(ServiceError, match="corrupt-session"):
                await core.open_session(channel=name, session_id=sid, principal=OWNER)
        finally:
            await core.close()
    asyncio.run(scenario("interactive"))
    asyncio.run(scenario("workflow"))


def path_oracle(path, head):
    from journal_fixtures import is_encoded_change
    from solaris_agent.core.storage.response_storage import decode_change

    rows = {}
    state = Records()
    for line in path.read_text().splitlines():
        row = json.loads(line)
        changes = []
        candidate = state.copy()
        for raw in row["changes"]:
            entry = dict(raw)
            if is_encoded_change(entry["id"], entry["value"]):
                entry["value"] = decode_change(path.parent, entry["id"], entry["value"], candidate)
            changes.append(entry)
            candidate[entry["id"]] = entry["value"]
        state = candidate
        for entry in changes:
            if entry["id"].startswith("node:"):
                rows[entry["id"][5:]] = (entry["value"]["parent"], changes)
    chain = []
    while head:
        parent, changes = rows[head]
        chain.append(changes)
        head = parent
    records = {}
    for changes in reversed(chain):
        for entry in changes:
            key = entry["id"]
            if key == "current" or key.startswith(("node:", "branch:", "rewind:")):
                continue
            records[key] = entry["value"]
    return records


def test_complete_path_oracle_matches_hot_and_cold_versions(tmp_path):
    async def scenario():
        core = await open_core(tmp_path)
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        await turn(session, "A1", "A1")
        point = (await session.safe_points())["items"][-1]
        await turn(session, "A2", "A2")
        await session.rewind(operation_id="fork", point_id=point["pointId"], expected_head=branch(session))
        await turn(session, "B2", "B2")
        journal, sid = session._stored.journal, session.session_id
        versions = {head: path_oracle(journal.path, head) for head in journal.records.indexes.versions}
        for head, expected in versions.items():
            assert dict(journal.records.indexes.view(head)) == expected
        await core.close()
        core = await open_core(tmp_path)
        try:
            session = await core.open_session(channel="chat", session_id=sid, principal=OWNER)
            for head, expected in versions.items():
                assert dict(session._stored.journal.records.indexes.view(head)) == expected
        finally:
            await core.close()
    asyncio.run(scenario())


def test_same_message_root_separates_candidate_adoption_and_old_frozen_payload(tmp_path):
    async def scenario():
        core = await open_core(tmp_path)
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        await turn(session, "A1", "A1")
        await turn(session, "A2", "A2")
        stored = session._stored
        c = stored.records["conversation:main"]
        original = dict(model="m", maxOutputTokens=10, history=stored.model_history(c))
        original_payload = read_payload(stored.records, original)
        root = stored.records.indexes.histories[c["historyRef"]].messages
        point = (await session.safe_points())["items"][-1]
        origin = next(value for key, value in reversed(list(stored.records.items())) if key.startswith("request:"))
        summary = dict(requestRef="summary", owner={key: value for key, value in origin["owner"].items() if key != "conversationKey"}, summaryFor=origin["requestRef"], model="model/text", purpose="summary", payload=dict(model="text", maxOutputTokens=10, history=dict(id="summary", count=0)), result=dict(text="summary", stop="stop"))
        span = dict(historyId=c["id"], historyRef=c["historyRef"], **{"from": 1, "to": 3}, summary="summary")
        async with stored.storage:
            await stored.commit([dict(id="request:summary", value=summary), dict(id="compaction:span", value=span)])
        assert read_payload(stored.records, original) == original_payload
        candidate_head = branch(session)["head"]
        assert not stored.records.indexes.view(candidate_head)["conversation:main"].get("compaction")
        replacement = dict(requestRef="replacement", owner=origin["owner"], model="model/text", purpose="answer", payload=dict(model="text", maxOutputTokens=10, history={**stored.model_history(c), "compaction": "span"}))
        async with stored.storage:
            await stored.commit([dict(id="compaction:span", value={**span, "replacement": "replacement"}), dict(id="request:replacement", value=replacement), dict(id="conversation:main", value={**c, "compaction": "span"})])
        adopted_head = branch(session)["head"]
        assert stored.records.indexes.histories[c["historyRef"]].messages is root
        assert stored.records.indexes.view(candidate_head)["conversation:main"].get("compaction") is None
        assert stored.records.indexes.view(adopted_head)["conversation:main"]["compaction"] == "span"
        frozen = stored.records["request:replacement"]["payload"]
        projected = read_payload(stored.records, frozen)
        assert projected != original_payload and "Historical summary" in projected["messages"][1]["content"]
        assert read_payload(stored.records, original) == original_payload
        await session.rewind(operation_id="before-adoption", point_id=point["pointId"], expected_head=branch(session))
        assert stored.records["conversation:main"].get("compaction") is None
        assert read_payload(stored.records, frozen) == projected
        path, sid = stored.journal.path, session.session_id
        await core.close()
        core = await open_core(tmp_path)
        session = await core.open_session(channel="chat", session_id=sid, principal=OWNER)
        assert read_payload(session._stored.records, frozen) == projected
        await core.close()
        # The surviving summary cannot conceal a missing source message.
        from solaris_agent.core.context import message_refs
        source_key = next(message_refs(stored.records, original["history"], 1, 2))
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        for row in rows:
            row["changes"] = [entry for entry in row["changes"] if entry["id"] != source_key]
        path.write_text("".join(json.dumps(row)+"\n" for row in rows))
        core = await open_core(tmp_path)
        try:
            with pytest.raises(ServiceError, match="corrupt-session"):
                await core.open_session(channel="chat", session_id=sid, principal=OWNER)
        finally:
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("field", ["branchId", "pointId", "operationId", "from", "commitSeq"])
def test_malformed_rewind_receipt_rejected_by_cold_replay(tmp_path, field):
    async def scenario():
        core = await open_core(tmp_path)
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        point = (await session.safe_points())["items"][0]
        await turn(session, "A", "A")
        await session.rewind(operation_id="receipt", point_id=point["pointId"], expected_head=branch(session))
        await turn(session, "B", "B")
        path, sid = session._stored.journal.path, session.session_id
        await core.close()
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        receipt = next(entry["value"] for row in rows for entry in row["changes"] if entry["id"] == "rewind:receipt")
        if field == "branchId":
            del receipt["branch"]["branchId"]
        elif field == "pointId":
            receipt["pointId"] = "missing"
        elif field == "operationId":
            receipt["operationId"] = "other"
        elif field == "from":
            receipt["from"]["head"] = receipt["branch"]["head"]
        else:
            receipt["commitSeq"] += 1
        path.write_text("".join(json.dumps(row)+"\n" for row in rows))
        core = await open_core(tmp_path)
        try:
            with pytest.raises(ServiceError, match="corrupt-session"):
                await core.open_session(channel="chat", session_id=sid, principal=OWNER)
        finally:
            await core.close()
    asyncio.run(scenario())


def test_rewind_never_resumes_closed_or_read_only_runtime(tmp_path):
    async def scenario():
        actions = []
        core = await open_core(tmp_path, authorize=lambda access: actions.append(access["action"]) or True)
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        point = (await session.safe_points())["items"][0]
        await session.close()
        actions.clear()
        await session.rewind(operation_id="closed", point_id=point["pointId"], expected_head=branch(session))
        assert actions == ["rewind", "read"] and session._stored.ready is False
        sid = session.session_id
        await core.close()
        core = await open_core(tmp_path, authorize=lambda access: actions.append(access["action"]) or True)
        try:
            session = await core.open_session(channel="chat", session_id=sid, principal=OWNER)
            actions.clear()
            await session.rewind(operation_id="readonly", point_id=point["pointId"], expected_head=branch(session))
            assert actions == ["rewind", "read"] and session._stored.ready is False
            with pytest.raises(ServiceError, match="session-blocked"):
                await session.submit(branch_id=branch(session)["branchId"], request_id="needs-resume", content="task")
            await session.resume()
            assert (await turn(session, "explicit", "task"))["status"] == "completed"
        finally:
            await core.close()
    asyncio.run(scenario())


def test_rewind_requires_current_read_even_when_target_has_no_tool_calls(tmp_path):
    async def scenario():
        denied = False
        actions = []
        def authorize(access):
            actions.append(access["action"])
            return not (denied and access["action"] == "read")
        core = await open_core(tmp_path, authorize=authorize)
        try:
            session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
            point = (await session.safe_points())["items"][0]
            before = branch(session)
            denied = True
            actions.clear()
            with pytest.raises(ServiceError, match="forbidden"):
                await session.rewind(operation_id="no-read", point_id=point["pointId"], expected_head=before)
            assert actions == ["rewind", "read"] and branch(session) == before
            assert "rewind:no-read" not in session._stored.records
        finally:
            await core.close()
    asyncio.run(scenario())


def test_http_fixed_prefix_reads_do_not_authorize_revoked_suffix(tmp_path):
    from aiohttp.test_utils import TestClient, TestServer
    from http_server import create_http_app
    async def scenario():
        denied, basic_denied = False, False
        identity = dict(OWNER)
        accesses = []
        def authorize(access):
            accesses.append(access)
            if access["action"] == "read":
                return not basic_denied and not (denied and ("secret" in access["sources"] or access.get("tool", {}).get("arguments") == {"query": "private"}))
            return True
        tool = define_tool(name="lookup", description="lookup", parameters={"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}, sources=["secret"], execute=lambda *_: {"data": "secret evidence"})
        async def model(request):
            if request["payload"]["messages"][-1]["content"] == "private":
                yield dict(type="result", text="", stop="tools", toolCalls=[dict(id="lookup", name="lookup", arguments='{"query":"private"}')])
            else:
                yield dict(type="result", text="answer", stop="stop")
        core = await open_core(tmp_path, [chat(tools=["lookup"], conversation={**ROLE, "tools": ["lookup"]})], model, authorize, [tool])
        client = TestClient(TestServer(create_http_app(core, lambda _: dict(identity))))
        await client.start_server()
        try:
            sid = str(uuid4())
            path = f"/channels/chat/sessions/{sid}"
            response = await client.put(path, json={})
            assert response.status == 201
            initial = await response.json()
            branch_id = initial["branch"]["branchId"]
            session = await core.open_session(channel="chat", session_id=sid, principal=OWNER)
            response = await client.post(path+"/inputs", json=dict(branchId=branch_id, requestId="prefix", content="public"))
            assert response.status == 202
            assert (await session.submission("prefix").wait())["status"] == "completed"
            await settle(session)
            prefix = await session.find_input("prefix")
            frozen_page = await session.messages(branch_id=branch_id, head=prefix["historyHead"])
            response = await client.post(path+"/inputs", json=dict(branchId=branch_id, requestId="suffix", content="private"))
            assert response.status == 202
            assert (await session.submission("suffix").wait())["status"] == "completed"
            await settle(session)
            denied = True
            # A newly opened SDK handle has the same base read gate as HTTP.
            reopened = await core.open_session(channel="chat", session_id=sid, principal=OWNER)
            assert await reopened.find_input("prefix") == await session.find_input("prefix")
            accesses.clear()
            response = await client.get(path+"/inputs/prefix")
            assert response.status == 200 and (await response.json())["historyHead"] == prefix["historyHead"]
            assert accesses and all("secret" not in a["sources"] for a in accesses)
            response = await client.get(path+"/inputs/prefix/events")
            assert response.status == 200
            text = await response.text()
            assert "event: result" in text and prefix["historyHead"] in text
            response = await client.get(path+"/messages", params=dict(branchId=branch_id, head=prefix["historyHead"], untilCommit=frozen_page["untilCommit"]))
            assert response.status == 200 and await response.json() == frozen_page
            response = await client.post(path+"/inputs", json=dict(branchId=branch_id, requestId="prefix", content="changed"))
            assert response.status == 200 and (await response.json())["historyHead"] == prefix["historyHead"]
            for resource in ("", "/inputs/suffix", "/inputs/suffix/events", "/messages"):
                response = await client.get(path+resource)
                assert response.status == 403, (resource, response.status, await response.text())
            basic_denied = True
            response = await client.get(path+"/inputs/prefix")
            assert response.status == 403
            with pytest.raises(ServiceError, match="forbidden"):
                await core.open_session(channel="chat", session_id=sid, principal=OWNER)
            basic_denied = False
            identity["id"] = "other-owner"
            response = await client.get(path+"/inputs/prefix")
            assert response.status == 403
        finally:
            await client.close()
            await core.close()
    asyncio.run(scenario())
