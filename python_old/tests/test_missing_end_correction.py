import asyncio
import json

import pytest

from solaris_agent import ModelError, define_tool
from solaris_agent.core import MISSING_END_FEEDBACK
from solaris_agent.core.context import read_history
from test_tool_facts_end import Model, ROLE, OWNER, call, channel, finish, open_core, ref_for, response, session


def text(value="Candidate from existing evidence"):
    return {"type": "result", "text": value, "stop": "stop"}


def history(handle):
    c = handle._stored.records[ref_for(handle)]
    return read_history(handle._stored.records, {"id": c["id"], "count": c["messageCount"], "ref": c["historyRef"]})


def feedback(messages):
    return [m for m in messages if m["role"] == "system" and m["content"] == MISSING_END_FEEDBACK]


@pytest.mark.parametrize("kind", ["workflow", "loop"])
@pytest.mark.parametrize("before_tool", [True, False])
def test_plain_stop_continues_native_investigation_and_reuses_evidence(tmp_path, kind, before_tool):
    async def scenario():
        executions = []
        tool = define_tool(name="lookup", description="lookup", parameters={"type": "object"},
                           execute=lambda *_: executions.append(1) or {"data": "retained evidence"})
        lookup = response(call("lookup", {}, "lookup"))
        model = Model(([text(), lookup] if before_tool else [lookup, text()]) + [response(call())])
        core = await open_core(tmp_path, channel({**ROLE, "tools": ["lookup"]}, kind=kind), model, [tool])
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            original = handle._stored.input("run")
            assert (await finish(handle))["status"] == "completed"
            assert executions == [1] and len(model.requests) == 3
            messages = model.requests[-1]["payload"]["messages"]
            assert len(feedback(messages)) == 1
            assert sum(m["role"] == "tool" and m["callId"] == "lookup" for m in messages) == 1
            assert "retained evidence" in next(m["content"] for m in messages if m["role"] == "tool")
            assert len([k for k in handle._stored.records if k.startswith("input:")]) == 1
            assert handle._stored.input("run")["submissionId"] == original["submissionId"]
            c = handle._stored.records[ref_for(handle)]
            assert c["turn"]["modelCalls"] == 3 and c["turn"]["toolCalls"] == 2
            results = [v["result"] for k, v in handle._stored.records.items() if k.startswith("request:") and v.get("result", {}).get("stop") == "stop"]
            assert results == [{"text": text()["text"], "stop": "stop",
                                "blocks": [{"type": "text", "text": text()["text"]}]}]
            facts = (await handle.tool_facts(ref_for(handle), request_id="run"))["items"]
            assert [f["name"] for f in facts] == ["lookup", "end"]
        finally:
            await core.close()
    asyncio.run(scenario())


def test_repeated_and_empty_stops_preserve_result_without_empty_assistant_history(tmp_path):
    async def scenario():
        model = Model([text("first candidate"), text(""), text("  "), response(call())])
        core = await open_core(tmp_path, channel(), model)
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert (await finish(handle))["status"] == "completed"
            messages = history(handle)
            assert len(feedback(messages)) == 3
            assert [m["content"] for m in messages if m["role"] == "assistant" and not m.get("toolCalls")] == ["first candidate"]
            results = [v["result"]["text"] for k, v in handle._stored.records.items() if k.startswith("request:") and v.get("result", {}).get("stop") == "stop"]
            assert results == ["first candidate", "", "  "]
            assert len(model.requests) == 4
        finally:
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("limit", [1, 3])
def test_correction_uses_original_model_call_limit(tmp_path, limit):
    async def scenario():
        definition = channel()
        definition.config["limits"]["maxModelCalls"] = limit
        model = Model([text()] * limit)
        core = await open_core(tmp_path, definition, model)
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert await finish(handle) == {"status": "failed", "code": "model-call-limit"}
            assert len(model.requests) == limit and len(feedback(history(handle))) == limit
            assert handle._stored.records[ref_for(handle)]["turn"]["modelCalls"] == limit
        finally:
            await core.close()
    asyncio.run(scenario())


def test_stop_with_tool_calls_is_invalid_and_never_corrected_or_executed(tmp_path):
    async def scenario():
        model = Model([{**text(), "toolCalls": [call()]}])
        core = await open_core(tmp_path, channel(), model)
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert await finish(handle) == {"status": "failed", "code": "invalid-output"}
            assert len(model.requests) == 1 and feedback(history(handle)) == []
            assert not any(k.startswith("call:") for k in handle._stored.records)
        finally:
            await core.close()
    asyncio.run(scenario())


def test_correction_history_is_subject_to_original_context_budget(tmp_path):
    async def scenario():
        role = {**ROLE, "context": {"headroomTokens": 98000, "keepRecentTokens": 100}}
        model = Model([text("large candidate " * 1000)])
        core = await open_core(tmp_path, channel(role), model)
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert await finish(handle) == {"status": "failed", "code": "context-budget"}
            assert len(model.requests) == 1 and len(feedback(history(handle))) == 1
            assert handle._stored.records[ref_for(handle)]["turn"]["modelCalls"] == 2
        finally:
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("boundary", ["result", "correction", "next-request"])
def test_replay_at_each_correction_boundary_preserves_original_result_and_evidence(tmp_path, boundary):
    async def scenario():
        executions = []
        tool = define_tool(name="lookup", description="lookup", parameters={"type": "object"},
                           execute=lambda *_: executions.append(1) or {"data": "retained"})
        definition = channel({**ROLE, "tools": ["lookup"]})
        model = Model([response(call("lookup", {}, "lookup")), text()])
        core = await open_core(tmp_path, definition, model, [tool])
        handle = await session(core)
        sid, stored = handle.session_id, handle._stored
        original = stored.journal.acommit
        stopped = asyncio.Event()
        async def interrupt(changes):
            seq = await original(changes)
            hit = any(
                e["id"].startswith("request:") and e["value"].get("result", {}).get("stop") == "stop" if boundary == "result" else
                e["id"].startswith("message:") and e["value"].get("content") == MISSING_END_FEEDBACK if boundary == "correction" else
                e["id"].startswith("conversation:") and e["value"]["turn"]["modelCalls"] == 3 and e["value"]["turn"].get("request")
                for e in changes)
            if hit and not stopped.is_set():
                stored.ready = False
                stored.epoch += 1
                stopped.set()
            return seq
        stored.journal.acommit = interrupt
        try:
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            await asyncio.wait_for(stopped.wait(), 3)
            assert len(model.requests) == 2 and executions == [1]
            saved = next(v for k, v in stored.records.items() if k.startswith("request:") and v.get("result", {}).get("stop") == "stop")
            original_input = stored.input("run")
            frozen = next((v for k, v in stored.records.items() if k.startswith("request:") and not v.get("result")), None)
        finally:
            await core.close()
        recovered_model = Model([response(call())])
        core = await open_core(tmp_path, definition, recovered_model, [tool])
        try:
            handle = await core.open_session(channel="workflow", session_id=sid, principal=OWNER)
            assert recovered_model.requests == []
            await handle.resume()
            assert (await finish(handle))["status"] == "completed"
            assert len(recovered_model.requests) == 1 and executions == [1]
            assert len(feedback(history(handle))) == 1
            assert handle._stored.records["request:" + saved["requestRef"]] == saved
            assert handle._stored.input("run")["deadlineAt"] == original_input["deadlineAt"]
            if frozen:
                assert handle._stored.records["request:" + frozen["requestRef"]]["payload"] == frozen["payload"]
            assert len([k for k in handle._stored.records if k.startswith("input:")]) == 1
        finally:
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("decision", [False, "unknown", "cancel", "close", "deadline"])
def test_current_eligibility_and_child_deadline_win_before_correction(tmp_path, decision):
    async def scenario():
        checking, release = asyncio.Event(), asyncio.Event()
        stored, checks, resumed = None, 0, False
        async def authorize(access):
            nonlocal checks
            if (not resumed and stored and access["action"] == "execute"
                    and any(k.startswith("request:") and v.get("result", {}).get("stop") == "stop" for k, v in stored.records.items())):
                checks += 1
                if checks == 2:
                    checking.set()
                    await release.wait()
                    return decision if decision in (False, "unknown") else True
            return True
        async def advance(_, context):
            result = await context.investigate("analysis", "analyst", "task", deadline_at=child_deadline)
            if result["status"] == "completed":
                await context.finish("accepted")
        import time
        child_deadline = int(time.time()*1000) + (300 if decision == "deadline" else 10000)
        model = Model([text(), response(call())])
        definition = channel(advance=advance)
        core = await open_core(tmp_path, definition, model, authorize=authorize)
        handle = await session(core)
        stored = handle._stored
        try:
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            await asyncio.wait_for(checking.wait(), 3)
            if decision == "cancel":
                await handle.cancel(branch_id=handle._stored.records.get("current", {}).get("branchId"), )
            elif decision == "close":
                await handle.close()
            elif decision == "deadline":
                await asyncio.sleep(max(0, (child_deadline-int(time.time()*1000)+10)/1000))
            release.set()
            if decision == "unknown":
                for _ in range(200):
                    if not stored.ready:
                        break
                    await asyncio.sleep(.001)
                assert not stored.ready and stored.blocked == "authorization-unavailable"
                assert "terminal" not in stored.input("run")
                assert feedback(history(handle)) == []
                resumed = True
                await handle.resume()
                assert (await finish(handle))["status"] == "completed"
                assert len(feedback(history(handle))) == 1 and len(model.requests) == 2
            elif decision == "close":
                assert feedback(history(handle)) == [] and "terminal" not in stored.input("run")
            else:
                expected = {"status": "failed", "code": "authorization-revoked"} if decision is False else {"status": "cancelled", "code": "deadline" if decision == "deadline" else "cancelled"}
                result = await finish(handle)
                assert result == expected
                assert feedback(history(handle)) == [] and len(model.requests) == 1
        finally:
            release.set()
            await core.close()
    asyncio.run(scenario())


def test_correction_history_can_be_compacted_without_accepted_input_fabrication(tmp_path):
    async def scenario():
        main, summaries = [], []
        class CompactingModel:
            async def stream(self, request):
                messages = request["payload"]["messages"]
                if messages[0]["content"].startswith("Summarize only"):
                    summaries.append(request)
                    yield text("任务与约束\n保留任务。\n事实与证据\n原工具证据。\n已完成动作\n已查询。\n未决问题\n等待结束。\n当时的工作位置\n继续现有调查。")
                    return
                main.append(request)
                if len(main) == 4:
                    raise ModelError("context-overflow")
                yield text() if len(main) == 1 else response(call("lookup", {}, f"lookup-{len(main)}")) if len(main) < 4 else response(call())
        tool = define_tool(name="lookup", description="lookup", parameters={"type": "object"}, execute=lambda *_: {"data": "x" * 6000})
        role = {**ROLE, "tools": ["lookup"], "context": {"headroomTokens": 0, "keepRecentTokens": 500}}
        core = await open_core(tmp_path, channel(role), CompactingModel(), [tool])
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert (await finish(handle))["status"] == "completed"
            assert len(main) == 5 and len(summaries) == 1
            source = json.loads(summaries[0]["payload"]["messages"][1]["content"].split("\n", 1)[1])
            assert len(feedback(source["messages"])) == 1
            assert all("must call end" in r["payload"]["messages"][0]["content"] for r in main)
            assert any("Historical summary" in m["content"] for m in main[-1]["payload"]["messages"])
            assert len([k for k in handle._stored.records if k.startswith("input:")]) == 1
        finally:
            await core.close()
    asyncio.run(scenario())


CORRECTION_CHILD = r'''
import asyncio
import json
import sys
sys.path.insert(0, sys.argv[2])
from test_tool_facts_end import ROLE, Model, call, channel, open_core, response, session
from solaris_agent import define_tool

async def main():
    executions = 0
    def execute(*_):
        nonlocal executions
        executions += 1
        return {"data": "process evidence"}
    tool = define_tool(name="lookup", description="lookup", parameters={"type": "object"}, execute=execute)
    class ProcessModel:
        def __init__(self):
            self.calls = 0
        async def stream(self, request):
            self.calls += 1
            if self.calls == 3:
                print(json.dumps({"executions": executions, "payload": request["payload"]}), flush=True)
                await asyncio.Event().wait()
            yield response(call("lookup", {}, "lookup")) if self.calls == 1 else {"type": "result", "text": "candidate after evidence", "stop": "stop"}
    core = await open_core(sys.argv[1], channel({**ROLE, "tools": ["lookup"]}), ProcessModel(), [tool])
    handle = await core.create_session(channel="workflow", session_id="11111111-1111-4111-8111-111111111111", principal={"namespace": "facts", "id": "owner", "scope": "test"})
    await handle.submit(branch_id=(await handle.view()).get("branch", {}).get("branchId"), request_id="run", content="task")
    await asyncio.Event().wait()
asyncio.run(main())
'''


def test_sigkill_after_correction_preserves_feedback_frozen_request_and_tool_evidence(tmp_path):
    import signal
    import sys
    from pathlib import Path
    async def scenario():
        process = await asyncio.create_subprocess_exec(sys.executable, "-c", CORRECTION_CHILD, str(tmp_path), str(Path(__file__).parent),
                                                       stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        try:
            line = await asyncio.wait_for(process.stdout.readline(), 10)
            assert line, (await process.stderr.read()).decode()
            confirmed = json.loads(line)
            assert confirmed["executions"] == 1 and len(feedback(confirmed["payload"]["messages"])) == 1
        finally:
            if process.returncode is None:
                process.send_signal(signal.SIGKILL)
            await process.wait()
        assert process.returncode == -signal.SIGKILL
        executions = []
        tool = define_tool(name="lookup", description="lookup", parameters={"type": "object"}, execute=lambda *_: executions.append(1))
        model = Model([response(call())])
        core = await open_core(tmp_path, channel({**ROLE, "tools": ["lookup"]}), model, [tool])
        try:
            handle = await core.open_session(channel="workflow", session_id="11111111-1111-4111-8111-111111111111", principal=OWNER)
            assert len(feedback(history(handle))) == 1 and model.requests == []
            assert "terminal" not in handle._stored.input("run")
            await handle.resume()
            assert (await finish(handle))["status"] == "completed"
            assert model.requests[0]["payload"] == confirmed["payload"]
            assert executions == [] and len(model.requests) == 1
            assert len(feedback(history(handle))) == 1
        finally:
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("phase", ["saved-result", "correction"])
@pytest.mark.parametrize("decision", [False, "unknown"])
def test_child_deadline_during_result_authorization_precedes_denial_or_unknown(tmp_path, phase, decision):
    from unittest.mock import patch
    from solaris_agent.core import now
    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()
        stored, checks = None, 0
        child_deadline = now() + 10000
        async def authorize(access):
            nonlocal checks
            if (stored and access["action"] == "execute"
                    and any(k.startswith("request:") and v.get("result", {}).get("stop") == "stop" for k, v in stored.records.items())):
                checks += 1
                if checks == (1 if phase == "saved-result" else 2):
                    entered.set()
                    await release.wait()
                    return decision
            return True
        async def advance(_, context):
            await context.investigate("analysis", "analyst", "task", deadline_at=child_deadline)
        model = Model([text()])
        core = await open_core(tmp_path, channel(advance=advance), model, authorize=authorize)
        handle = await session(core)
        stored = handle._stored
        try:
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            await asyncio.wait_for(entered.wait(), 3)
            with patch("solaris_agent.core._state.now", return_value=child_deadline):
                release.set()
                assert await finish(handle) == {"status": "cancelled", "code": "deadline"}
            assert len(model.requests) == 1 and feedback(history(handle)) == []
            assert stored.input("run")["deadlineAt"] > child_deadline
        finally:
            release.set()
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("checkpoint", ["permit", "credential", "attempt"])
@pytest.mark.parametrize("decision", [False, "unknown"])
def test_child_deadline_before_corrected_request_dispatch_precedes_authorization(tmp_path, checkpoint, decision):
    from unittest.mock import patch
    from solaris_agent.core import now
    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()
        stored, checks = None, 0
        child_deadline = now() + 10000
        async def authorize(access):
            nonlocal checks
            if (stored and access["action"] == "execute" and access.get("model")
                    and feedback([v for k, v in stored.records.items() if k.startswith("message:")])):
                checks += 1
                if checks == {"permit": 2, "credential": 3, "attempt": 4}[checkpoint]:
                    entered.set()
                    await release.wait()
                    return decision
            return True
        async def advance(_, context):
            await context.investigate("analysis", "analyst", "task", deadline_at=child_deadline)
        model = Model([text()])
        core = await open_core(tmp_path, channel(advance=advance), model, authorize=authorize)
        handle = await session(core)
        stored = handle._stored
        try:
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            await asyncio.wait_for(entered.wait(), 3)
            with patch("solaris_agent.core._state.now", return_value=child_deadline):
                release.set()
                assert await finish(handle) == {"status": "cancelled", "code": "deadline"}
            assert len(model.requests) == 1 and len(feedback(history(handle))) == 1
            assert stored.input("run")["deadlineAt"] > child_deadline
        finally:
            release.set()
            await core.close()
    asyncio.run(scenario())
