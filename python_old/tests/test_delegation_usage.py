"""Integration boundaries between supervised conversations and attempt usage."""
import asyncio
import json
from copy import deepcopy
from uuid import uuid4

import pytest

from solaris_agent import ServiceError, create_agent_server
from solaris_agent.core import _validate
from solaris_agent.core.context import read_payload
from solaris_agent.core.storage.journal import Journal
from solaris_agent.core.storage.timeline import overlay
from solaris_agent.core.projection.usage import project
from test_delegation import MAIN, OWNER, PROVIDER, ROLE, call, definition, receipts, response


@pytest.mark.parametrize("kind", ["interactive", "workflow"])
def test_delegation_usage_keeps_selected_identity_birth_scope_and_cold_facts(tmp_path, kind):
    async def scenario():
        samples, authorized = [], []
        base_only = False
        provider = {**PROVIDER, "models": [{"id": name, "wireModelId": "same-wire", "contextTokens": 100000, "maxOutputTokens": 256} for name in ("parent", "child")]}
        channel = definition(kind, main={**(MAIN if kind == "interactive" else {**ROLE, "instructions": "PARENT"}), "model": "model/parent"},
                             targets={"worker": {**ROLE, "model": "model/child"}})
        channel.config["knowledge"] = [dict(source="private", text="Fixed reference material.")]
        def authorize(access):
            if access.get("model"):
                authorized.append(access["model"])
            return not base_only or access["action"] == "read" and not access.get("model") and not access["sources"]
        class Model:
            async def stream(self, request):
                payload = request["payload"]
                assert request["provider"]["id"] == "model" and payload["model"] == "same-wire"
                samples.append(deepcopy(payload))
                yield dict(type="usage", usage=dict(input=10.0, output=2), finalFields=["input", "output"])
                if "inquiry" in payload["messages"][-2].get("content", ""):
                    assert not payload.get("tools")
                    yield dict(type="result", text="frozen answer", stop="stop")
                elif "PARENT" not in payload["messages"][0]["content"]:
                    yield response(call("end", {"result": "child done"}))
                else:
                    saved = receipts(payload)
                    if not saved:
                        yield response(call("conversation_create", dict(key="child", target="worker", material="task")))
                    elif not any("items" in value for value in saved):
                        yield response(call("conversation_observe", {"wait": True}))
                    elif not any("answer" in value for value in saved):
                        yield response(call("conversation_message", dict(mode="ask", conversationId=saved[0]["conversationId"], content="Summary")))
                    else:
                        yield response(call("end", {"result": "done"})) if kind == "workflow" else dict(type="result", text="done", stop="stop")
        core = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[provider], implementation_hashes={channel.name: "d"*64 for channel in [channel]},
                                         authorize=authorize, resolve_credential=lambda *_: "key", protocol=Model())
        handle = await core.create_session(channel="delegation", session_id=str(uuid4()), principal=OWNER)
        try:
            await (await handle.submit(request_id="run", content="task", branch_id=(await handle.view())["branch"]["branchId"])).wait()
            stored = handle._stored
            old, seq = stored.journal.records.copy(), stored.journal.seq
            usage = await handle.usage(request_id="run")
            assert usage["totals"]["attempts"] == len(samples) == 6
            assert usage["totals"]["tokens"]["total"] == 72
            assert {v["model"]: v["usage"]["attempts"] for v in usage["byModel"]} == {"model/parent": 4, "model/child": 2}
            assert {v["purpose"]: v["usage"]["attempts"] for v in usage["byPurpose"]} == {"answer": 5, "ask": 1}
            assert set(authorized) == {"model/parent", "model/child"}
            key, ask = next((k, v) for k, v in old.items() if k.startswith("request:") and v["purpose"] == "ask")
            child = next(v for k, v in old.items() if k.startswith("conversation:") and v.get("parent"))
            assert ask["model"] == "model/child" and ask["payload"]["model"] == "same-wire"
            assert child["turn"]["id"] != ask["owner"]["turnId"]
            assert child["ownerSubmissionId"] == ask["owner"]["submissionId"] == old["input:run"]["submissionId"]
            if kind == "workflow":
                parent_ref = "conversation:" + ask["owner"]["conversationKey"]
                child_ref = "conversation:" + child["key"]
                assert (await handle.usage(request_id="run", investigation_ref=parent_ref))["totals"] == usage["totals"]
                with pytest.raises(ServiceError, match="usage-scope-not-found"):
                    await handle.usage(request_id="run", investigation_ref=child_ref)
                # Summary ownership follows the served child request, independent of the summary's own conversation field.
                summarized = next(value for key, value in old.items() if key.startswith("request:") and value["purpose"] == "answer" and value["owner"].get("conversationKey") == child["key"])
                summary_records = old.copy()
                summary_records["request:summary-test"] = {**deepcopy(summarized), "requestRef": "summary-test", "purpose": "summary", "summaryFor": summarized["requestRef"], "owner": {key: value for key, value in summarized["owner"].items() if key != "conversationKey"}}
                summary_records["attempt:summary-test:1"] = dict(requestRef="summary-test", number=1, recordedAt=1, usage=dict(input=3, output=1), finalFields=["input", "output"])
                assert project(summary_records, seq, "run", parent_ref)["totals"]["tokens"]["total"] == 76
                assert {value["purpose"]: value["usage"]["attempts"] for value in project(summary_records, seq, "run", parent_ref)["byPurpose"]} == {"answer": 5, "ask": 1, "summary": 1}
            else:
                with pytest.raises(ServiceError, match="usage-scope-not-found"):
                    await handle.usage(request_id="run", investigation_ref="conversation:"+child["key"])
            frozen_payload = read_payload(old, ask["payload"])
            before_bytes = stored.journal.path.read_bytes()
            for field in ("requestRef", "model", "owner", "purpose"):
                bad = deepcopy(ask)
                del bad[field]
                # Fresh no-attempt facts must not disappear from statistics silently.
                if field != "requestRef":
                    bad["requestRef"] = "bad-" + field
                changes = [dict(id="request:bad-" + field, value=bad)]
                with pytest.raises(ServiceError, match="corrupt-session"):
                    stored.journal._prepare(changes)
                with pytest.raises(ServiceError, match="corrupt-session"):
                    _validate(overlay(old, changes), old)
                path = tmp_path / (field + ".jsonl")
                path.write_bytes(before_bytes + (json.dumps(dict(version=1, seq=seq+1, changes=changes))+"\n").encode())
                with pytest.raises(ServiceError, match="corrupt-session"):
                    Journal(path, _validate)
            for field, value in (("model", "model/parent"), ("sourceCommit", ask["sourceCommit"]+1), ("askTarget", "main")):
                changes = [dict(id=key, value={**ask, field: value})]
                with pytest.raises(ServiceError, match="corrupt-session"):
                    stored.journal._prepare(changes)
                with pytest.raises(ServiceError, match="corrupt-session"):
                    _validate(overlay(old, changes), old)
            assert stored.journal.seq == seq and stored.journal.path.read_bytes() == before_bytes
            assert project(old, seq, "run") == usage
            # Rewind selects another history; physical attempts and old request payloads stay fixed.
            point = (await handle.safe_points())["items"][0]
            await handle.rewind(operation_id="back", point_id=point["pointId"], expected_head=dict(stored.records["current"]))
            assert (await handle.usage())["totals"] == usage["totals"]
            assert read_payload(stored.journal.records, ask["payload"]) == frozen_payload
            assert project(old, seq, "run") == usage
            if kind == "workflow":
                assert (await handle.usage(request_id="run", investigation_ref=parent_ref))["totals"] == usage["totals"]
            base_only = True
            reopened_handle = await core.open_session(channel="delegation", session_id=handle.session_id, principal=OWNER)
            assert (await reopened_handle.usage(request_id="run"))["totals"] == usage["totals"]
            with pytest.raises(ServiceError, match="forbidden"):
                await reopened_handle.view()
            final_bytes = stored.journal.path.read_bytes()
        finally:
            await core.close()
        cold = await create_agent_server(data_dir=tmp_path, channels=[], providers=[], implementation_hashes={channel.name: "e"*64 for channel in []},
                                         authorize=lambda _: True, resolve_credential=lambda *_: (_ for _ in ()).throw(AssertionError()))
        try:
            handle = await cold.open_session(channel="delegation", session_id=handle.session_id, principal=OWNER)
            assert (await handle.usage(request_id="run"))["totals"] == usage["totals"]
            assert read_payload(handle._stored.journal.records, ask["payload"]) == frozen_payload
            assert handle._stored.journal.path.read_bytes() == final_bytes
            if kind == "workflow":
                assert (await handle.usage(request_id="run", investigation_ref=parent_ref))["totals"] == usage["totals"]
        finally:
            await cold.close()
    asyncio.run(scenario())
