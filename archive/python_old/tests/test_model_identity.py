import asyncio
from copy import deepcopy
from uuid import uuid4

import pytest

from solaris_agent import ServiceError, create_agent_server, define_generation_channel
from solaris_agent.core import _validate
from solaris_agent.core.storage.journal import Journal
from test_runtime import OWNER, HASH, Protocol


def definition(name, model):
    return define_generation_channel(name=name, version="1", generate=dict(model=model, instructions="answer", sampling=dict(maxOutputTokens=32)), read_output=lambda text, _: text)


def provider(name, models=None):
    return dict(id=name, type="chat-completions", baseUrl="https://example.invalid/v1", auth=dict(scheme="bearer", credentialRef=name),
                models=models or [dict(id="analysis", wireModelId="same-wire", contextTokens=8192, maxOutputTokens=128)])


def test_selected_keys_are_exact_distinct_and_sent_as_locked_wire_values(tmp_path):
    async def scenario():
        sent, access = [], []
        async def stream(request):
            sent.append(deepcopy(request))
            yield dict(type="result", text="done", stop="stop", model="untrusted-response-alias")
        keys = ["a/analysis", "b/analysis", "a/org/Model"]
        providers = [provider("a", [dict(id="analysis", wireModelId="same-wire", contextTokens=8192, maxOutputTokens=128),
            dict(id="org/Model", contextTokens=8192, maxOutputTokens=128)]), provider("b")]
        core = await create_agent_server(data_dir=tmp_path, channels=[definition("c"+str(i), key) for i, key in enumerate(keys)], providers=providers,
            implementation_hashes={channel.name: HASH for channel in [definition("c"+str(i), key) for i, key in enumerate(keys)]}, authorize=lambda value: access.append(value) or True, resolve_credential=lambda *_: "key", protocol=Protocol(stream))
        try:
            for i, key in enumerate(keys):
                session = await core.create_session(channel="c"+str(i), session_id=str(uuid4()), principal=OWNER)
                assert (await (await session.submit(request_id="q", content="input")).wait())["output"] == "done"
                request_key, request = next((k, v) for k, v in session._stored.records.items() if k.startswith("request:"))
                assert request["model"] == key and request["payload"]["model"] == ("org/Model" if i == 2 else "same-wire")
                old = session._stored.records.copy()
                with pytest.raises(ServiceError, match="corrupt-session"):
                    session._stored.journal._prepare([dict(id=request_key, value={**request, "model": "b/analysis" if i != 1 else "a/analysis"})])
                assert old[request_key]["model"] == key
                assert Journal(session._stored.journal.path, _validate).records[request_key]["model"] == key
            assert [r["provider"]["id"] for r in sent] == ["a", "b", "a"]
            assert set(keys) <= {a["model"] for a in access if a.get("model")}
        finally:
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("key", ["analysis", "/analysis", "a/", "A/analysis", "a/Analysis", "a/missing"])
def test_model_keys_do_not_fall_back_or_normalize(tmp_path, key):
    async def scenario():
        with pytest.raises(ServiceError):
            core = await create_agent_server(data_dir=tmp_path, channels=[definition("c", key)], providers=[provider("a")],
                implementation_hashes={channel.name: HASH for channel in [definition("c", key)]}, authorize=lambda _: True, resolve_credential=lambda *_: "key")
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("providers", [[provider("a"), provider("a")], [provider("a", [dict(id="x", contextTokens=1000, maxOutputTokens=100)]*2)], [provider("a/b")]])
def test_duplicate_or_invalid_provider_catalog_is_rejected(tmp_path, providers):
    async def scenario():
        with pytest.raises(ServiceError):
            await create_agent_server(data_dir=tmp_path, channels=[], providers=providers, implementation_hashes={channel.name: HASH for channel in []}, authorize=lambda _: True, resolve_credential=lambda *_: "key")
    asyncio.run(scenario())


def test_pending_request_keeps_original_model_and_blocks_configuration_drift(tmp_path):
    async def scenario():
        started = asyncio.Event()
        async def stream(_request):
            started.set()
            await asyncio.Event().wait()
            yield
        async def open(providers, protocol):
            return await create_agent_server(data_dir=tmp_path, channels=[definition("c", "a/analysis")], providers=providers,
                implementation_hashes={channel.name: HASH for channel in [definition("c", "a/analysis")]}, authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=protocol)
        core = await open([provider("a")], Protocol(stream))
        session = await core.create_session(channel="c", session_id=str(uuid4()), principal=OWNER)
        await session.submit(request_id="q", content="input")
        await asyncio.wait_for(started.wait(), 3)
        original = next(v for k, v in session._stored.records.items() if k.startswith("request:"))
        await core.close()
        changed = provider("a")
        changed["models"][0]["wireModelId"] = "different-wire"
        calls = []
        async def forbidden(request):
            calls.append(request)
            yield dict(type="result", text="wrong", stop="stop")
        core = await open([changed], Protocol(forbidden))
        try:
            reopened = await core.open_session(channel="c", session_id=session.session_id, principal=OWNER)
            await reopened.resume()
            assert reopened._stored.blocked == "implementation-unavailable" and not calls
            assert original["model"] == "a/analysis" and original["payload"]["model"] == "same-wire"
        finally:
            await core.close()
    asyncio.run(scenario())
