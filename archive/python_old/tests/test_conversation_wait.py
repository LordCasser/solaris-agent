import asyncio
import json
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from solaris_agent import ServiceError
from solaris_agent.core.execution import _delegation as delegation


def conversation(identity, parent=None, terminal=False):
    return dict(id=identity, key=identity, ownerSubmissionId="submission", generation=0,
                parent=parent, turn=dict(id=identity + "-turn", batch=[], deadlineAt=10**15,
                                         terminal={"status": "completed"} if terminal else None))


def observe_call(ref, caller, targets, *, attempts=1, evidence=False, outcome=False):
    return dict(callRef=ref, conversationKey=caller["key"], turnId=caller["turn"]["id"],
                name="conversation_observe", attempts=attempts,
                prepared={"conversationIds": targets, "wait": True},
                **({"evidence": {"data": {}}} if evidence else {}),
                **({"outcome": "completed"} if outcome else {}))


def test_derived_wait_graph_covers_sibling_multilevel_self_and_implicit_join():
    root = conversation("root")
    a = conversation("a", dict(key="root", conversationId="root", turnId=root["turn"]["id"]))
    b = conversation("b", dict(key="root", conversationId="root", turnId=root["turn"]["id"]))
    d = conversation("d", dict(key="root", conversationId="root", turnId=root["turn"]["id"]))
    c = conversation("c", dict(key="a", conversationId="a", turnId=a["turn"]["id"]))
    root["turn"]["batch"] = ["root-wait"]
    a["turn"]["batch"] = ["a-wait"]
    b["turn"]["batch"] = ["b-wait"]
    records = {"conversation:" + item["key"]: item for item in (root, a, b, c, d)}
    records.update({"call:root-wait": observe_call("root-wait", root, ["b"]),
                    "call:a-wait": observe_call("a-wait", a, ["b"]),
                    "call:b-wait": observe_call("b-wait", b, ["d"])})
    stored = SimpleNamespace(records=records)

    # Existing A -> B and implicit root -> A/B mean B -> A and C -> root close cycles.
    assert delegation._wait_cycle_target(stored, b, [a]) is a
    assert delegation._wait_cycle_target(stored, c, [root]) is root
    assert delegation._wait_cycle_target(stored, d, [a]) is a
    assert delegation._wait_cycle_target(stored, a, [a]) is a
    with pytest.raises(ServiceError, match="conversation-forbidden"):
        delegation.target(stored, a, a["id"])
    assert delegation.target(stored, a, a["id"], allow_self=True) is a

    records["call:a-wait"]["outcome"] = "completed"
    assert delegation._wait_cycle_target(stored, b, [a]) is None


def test_wait_graph_ignores_message_and_terminal_targets_and_excludes_recovering_edge():
    root = conversation("root")
    a = conversation("a", dict(key="root", conversationId="root", turnId=root["turn"]["id"]))
    b = conversation("b", dict(key="root", conversationId="root", turnId=root["turn"]["id"]))
    root["turn"]["batch"] = ["root-wait"]
    a["turn"]["batch"] = ["a-wait"]
    records = {"conversation:" + item["key"]: item for item in (root, a, b)}
    records.update({"call:root-wait": observe_call("root-wait", root, ["b"]),
                    "call:a-wait": observe_call("a-wait", a, ["b"])})
    stored = SimpleNamespace(records=records)

    assert delegation._wait_cycle_target(stored, b, [a]) is a
    assert delegation._wait_cycle_target(stored, b, [a], "a-wait") is None
    records["inbox:message"] = dict(targetKey="a", targetTurn=a["turn"]["id"], delivery="pending")
    assert delegation._wait_cycle_target(stored, b, [a]) is None
    records.pop("inbox:message")
    b["turn"]["terminal"] = {"status": "failed"}
    assert delegation._wait_cycle_target(stored, a, [b]) is None


def test_sibling_mutual_wait_is_serialized_and_cycle_is_an_ordinary_tool_error(tmp_path, monkeypatch):
    async def scenario():
        root_stage = 0
        created = ["00000000-0000-4000-8000-00000000000a", "00000000-0000-4000-8000-00000000000b"]
        child_calls = {}
        allocated = iter([created[0], "00000000-0000-4000-8000-00000000000c", created[1],
                          "00000000-0000-4000-8000-00000000000d"])
        monkeypatch.setattr(delegation, "uuid4", lambda: UUID(next(allocated)))

        def receipts(payload):
            return [json.loads(message["content"]) for message in payload["messages"]
                    if message["role"] == "tool" and message.get("content", "").startswith("{")]

        def call(name, args):
            return {"id": str(uuid4()), "name": name,
                    "arguments": json.dumps(args, separators=(",", ":"))}

        class Model:
            async def stream(self, request):
                nonlocal root_stage
                payload = request["payload"]
                saved = receipts(payload)
                if payload["model"] == "parent":
                    root_stage += 1
                    if root_stage == 1:
                        yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [
                            call("conversation_create", {"key": "a", "target": "worker", "material": "A"}),
                            call("conversation_create", {"key": "b", "target": "worker", "material": "B"}),
                        ]}
                    elif root_stage == 2:
                        returned = [value["conversationId"] for value in saved if "conversationId" in value]
                        assert returned == created
                        yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [
                            call("conversation_observe", {"conversationIds": created, "wait": True})]}
                    else:
                        observed = next((value for value in reversed(saved) if "items" in value), {})
                        working = [item["conversationId"] for item in observed.get("items", [])
                                   if item["status"] == "working"]
                        if working:
                            yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [
                                call("conversation_observe", {"conversationIds": working, "wait": True})]}
                        else:
                            yield {"type": "result", "text": "done", "stop": "stop"}
                    return

                material = payload["messages"][1]["content"]
                label = "A" if material.endswith("A") else "B"
                child_calls[label] = child_calls.get(label, 0) + 1
                if child_calls[label] == 1:
                    own_index = 0 if label == "A" else 1
                    target_id = created[1-own_index]
                    yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [
                        call("conversation_observe", {"conversationIds": [target_id], "wait": True})]}
                else:
                    error = next((value.get("error") for value in saved if value.get("error")), None)
                    if error:
                        assert error["code"] == "wait-deadlock"
                        assert error["details"]["constraint"] == "wait-cycle"
                        assert error["details"]["conversationId"] in created
                        assert error["details"]["targetConversationId"] in created
                    else:
                        assert any(value.get("reason") == "completed" for value in saved)
                    yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [
                        call("end", {"result": label})]}

        from test_delegation import MAIN, ROLE
        from solaris_agent import create_agent_server, define_interactive_channel
        provider = {"id": "model", "type": "chat-completions", "baseUrl": "https://invalid.test/v1",
                    "auth": {"scheme": "bearer", "credentialRef": "key"},
                    "models": [{"id": name, "contextTokens": 100000, "maxOutputTokens": 256}
                               for name in ("parent", "worker")]}
        role = {**ROLE, "model": "model/worker", "instructions": "WAIT_CHILD"}
        main = {**MAIN, "model": "model/parent", "instructions": "ROOT_WAIT_TEST"}
        channel = define_interactive_channel(name="wait", version="1", conversation=main,
            delegation={"targets": {"worker": role}, "maxGeneration": 1, "maxChildren": 2},
            limits={"timeoutMs": 10000, "maxModelCalls": 20, "maxToolCalls": 40})
        owner = {"namespace": "wait-test", "id": "owner", "scope": "test"}
        core = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[provider],
            implementation_hashes={channel.name: "a"*64}, authorize=lambda _: True,
            resolve_credential=lambda *_: "key", protocol=Model(),
            max_concurrent_requests=1, max_concurrent_tools=1)
        session = await core.create_session(channel="wait", session_id=str(uuid4()), principal=owner)
        try:
            branch = (await session.view())["branch"]["branchId"]
            receipt = await session.submit(branch_id=branch, request_id="run", content="start")
            result = await asyncio.wait_for(receipt.wait(), 5)
            assert result == {"status": "completed", "output": "done"}
            calls = [value for key, value in session._stored.records.items()
                     if key.startswith("call:") and value["name"] == "conversation_observe"]
            failed = [value for value in calls if value.get("reason") == "wait-deadlock"]
            admitted = [value for value in calls if value.get("evidence", {}).get("data", {}).get("reason") == "completed"]
            assert len(failed) == 1 and failed[0]["attempts"] == 0
            assert any(value["attempts"] == 1 and "startedAt" in value for value in calls)
            assert len(admitted) >= 2
            assert all(child["turn"].get("terminal") for key, child in session._stored.records.items()
                       if key.startswith("conversation:") and child.get("parent"))
        finally:
            await core.close()
    asyncio.run(scenario())
