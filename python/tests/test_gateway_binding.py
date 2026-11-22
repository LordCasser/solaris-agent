"""Custom gateway drift and credential rotation through cold SDK recovery."""

import asyncio
from contextlib import asynccontextmanager
from uuid import uuid4

import pytest

from solaris_agent import (
    ServiceError,
    create_agent_server,
    define_interactive_channel,
    define_loop_channel,
    define_workflow_channel,
)

from .fakes import FakeProtocol, PRINCIPAL, PROVIDER


_BASE_URL = "https://gateway.example.test/v1"
_EXACT_URL = "https://gateway.example.test/custom/chat"
_AUTH = {"scheme": "x-api-key", "credentialRef": "gateway-key"}
_LEGACY = {
    "id": "gateway",
    "baseUrl": _BASE_URL,
    "auth": _AUTH,
    "models": PROVIDER["models"],
}
_QUERY = {"endpoint": {"query": {"api-version": "1"}}}
_EXPLICIT_DEFAULTS = {
    "type": "chat-completions",
    "outputLimitField": "max_completion_tokens",
    "auth": {**_AUTH, "header": "X-API-Key"},
}


async def _advance(_checkpoint, ctx):
    ctx.finish(await ctx.request("reply", "answer", "question"))


def _channel(location):
    config = {"model": "gateway/text", "instructions": "Answer briefly."}
    if location in ("workflow", "loop"):
        options = {
            "name": "gateway", "version": "1",
            "execute": {"configurations": {"answer": config}},
            "initial": lambda content: content, "advance": _advance,
        }
        if location == "loop":
            return define_loop_channel(interval_ms=3_600_000, **options)
        return define_workflow_channel(**options)

    delegation = None
    if location == "delegation":
        delegation = {
            "targets": {"answer": {**config, "end": {"type": "object"}}},
            "maxGeneration": 1,
            "maxChildren": 1,
        }
    return define_interactive_channel(
        name="gateway", version="1", instructions="Chat briefly.",
        model="prov/text" if delegation else "gateway/text", delegation=delegation,
    )


@asynccontextmanager
async def _deployment(data_dir, location, provider, *, authorize=lambda _: True,
                      credential="old-secret"):
    def resolve_credential(_principal, ref):
        return credential if ref == _AUTH["credentialRef"] else "other-secret"

    protocol = FakeProtocol(text="answer")
    server = create_agent_server(
        data_dir=data_dir, channels=[_channel(location)], providers=[PROVIDER, provider],
        authorize=authorize, resolve_credential=resolve_credential, protocol=protocol,
    )
    try:
        yield server, protocol
    finally:
        await server.close()


def _session(server, session_id, *, cold=False):
    entry = server.open_session if cold else server.create_session
    return entry(channel="gateway", session_id=session_id, principal=PRINCIPAL)


def _provider(**changes):
    provider = {**_LEGACY, **changes}
    if "url" in provider.get("endpoint", {}):
        del provider["baseUrl"]
    return provider


@pytest.mark.parametrize(("location", "before", "after"), [
    pytest.param("main", {"endpoint": {"url": _EXACT_URL}},
                 {"endpoint": {"url": _EXACT_URL + "/v2"}}, id="exact-url"),
    pytest.param("main", _QUERY, {"baseUrl": _BASE_URL + "/v2", **_QUERY},
                 id="base-url"),
    pytest.param("main", _QUERY, {"endpoint": {"url": _BASE_URL, **_QUERY["endpoint"]}},
                 id="address-selection"),
    pytest.param("main", _QUERY, {"endpoint": {"query": {"api-version": "2"}}},
                 id="query"),
    pytest.param("main", {"endpoint": {"headers": {"X-Tenant": "a"}}},
                 {"endpoint": {"headers": {"X-Tenant": "b"}}}, id="header-value"),
    pytest.param("main", {"endpoint": {"headers": {"X-Tenant": "a"}}},
                 {"endpoint": {"headers": {"X-Org": "a"}}}, id="header-name"),
    pytest.param("main", {"auth": {**_AUTH, "header": "Api-Key"}},
                 {"auth": {**_AUTH, "header": "Other-Key"}}, id="auth-header"),
    pytest.param("main", _QUERY, {**_QUERY, "auth": {**_AUTH, "scheme": "bearer"}},
                 id="auth-scheme"),
    pytest.param("main", _QUERY, {**_QUERY, "auth": {**_AUTH, "credentialRef": "new-ref"}},
                 id="credential-ref"),
    pytest.param("main", _QUERY, {**_QUERY, "outputLimitField": "max_tokens"},
                 id="output-limit"),
    pytest.param("workflow", {}, _QUERY, id="workflow-configuration"),
    pytest.param("loop", {}, _QUERY, id="loop-configuration"),
    pytest.param("delegation", {}, _QUERY, id="delegation-target"),
])
def test_cold_recover_refuses_gateway_drift(tmp_path, location, before, after):
    async def run():
        session_id = str(uuid4())

        def authorize(access):
            return None if access["action"] == "execute" else True

        async with _deployment(tmp_path, location, _provider(**before),
                               authorize=authorize) as (server, protocol):
            session = _session(server, session_id)
            submission = await session.submit(request_id="r1", content="question")
            assert await asyncio.wait_for(submission.wait(), 5) == {
                "status": "blocked", "code": "authorization-unavailable",
            }
            bound_hash = session.view()["implementation"]["boundHash"]
            original_input = session.find_input("r1")
            assert original_input is not None
            assert protocol.calls == 0

        async with _deployment(tmp_path, location, _provider(**after)) as (server, protocol):
            session = _session(server, session_id, cold=True)
            binding = session.view()["implementation"]
            assert session.find_input("r1") == original_input
            await asyncio.sleep(0)
            assert protocol.calls == 0

            with pytest.raises(ServiceError) as raised:
                server.recover()
            assert (raised.value.code, raised.value.status) == (
                "implementation-incompatible", 409,
            )
            await asyncio.sleep(0)
            assert protocol.calls == 0
            assert binding["boundHash"] == bound_hash
            assert binding["availableHash"] != bound_hash
            assert binding["compatible"] is False

    asyncio.run(run())


@pytest.mark.parametrize("custom_header", [False, True], ids=["default-auth", "custom-auth"])
def test_cold_recover_uses_rotated_credential_for_equivalent_gateway(tmp_path, custom_header):
    async def run():
        session_id = str(uuid4())
        before = _provider(endpoint={
            "query": {"api-version": "1", "empty": ""},
            "headers": {"X-Tenant": "a"},
        })
        after = _provider(**_EXPLICIT_DEFAULTS, endpoint={
            "query": {"empty": "", "api-version": "1"},
            "headers": {"x-tenant": "a"},
        })
        if custom_header:
            before["auth"] = {**_AUTH, "header": "Api-Key"}
            after["auth"] = {**_AUTH, "header": "api-key"}

        execute = True

        def authorize(access):
            return execute if access["action"] == "execute" else True

        async with _deployment(tmp_path, "main", before, authorize=authorize) as (server, protocol):
            session = _session(server, session_id)
            first = await session.submit(request_id="r1", content="previous question")
            assert (await asyncio.wait_for(first.wait(), 5))["status"] == "completed"
            assert [request["secret"] for request in protocol.requests] == ["old-secret"]
            execute = None
            blocked = await session.submit(request_id="r2", content="question")
            assert (await asyncio.wait_for(blocked.wait(), 5))["status"] == "blocked"
            binding = session.view()["implementation"]
            history = session.messages()["messages"]

        async with _deployment(tmp_path, "main", after,
                               credential="rotated-secret") as (server, protocol):
            session = _session(server, session_id, cold=True)
            assert session.view()["implementation"] == binding
            assert binding["compatible"] is True
            assert session.messages()["messages"] == history
            submission = await session.submit(request_id="r2", content="question")
            assert (await asyncio.wait_for(submission.wait(), 5))["status"] == "blocked"
            assert protocol.calls == 0

            server.recover()
            assert await asyncio.wait_for(submission.wait(), 5) == {
                "status": "completed", "output": "answer",
            }
            [request] = protocol.requests
            assert request["provider"]["auth"]["credentialRef"] == _AUTH["credentialRef"]
            assert request["secret"] == "rotated-secret"

    asyncio.run(run())


# Captured through SDK assembly before the descriptor included gateway fields.
@pytest.mark.parametrize(("location", "legacy_hash"), [
    ("main", "84ae46f223d8f49c32baf8abb1c11ddb686568a4e7b9aa7e3a8d6ec0f1843eb9"),
    ("workflow", "d12751d639fe7a370da57d9e714e058c93bcdf3f6b0d79dfb39af50b76580bc2"),
    ("loop", "39b75aa1a39dfc15df507a3bce9e99aa2f4914d46603b5826158abfe7f5c4005"),
    ("delegation", "3999cb5e2e2abd142b1d42820b8461ea73e8bad05dbc2b506cf4d7de24a0bd38"),
])
def test_legacy_binding_hash_survives_empty_gateway_options(tmp_path, location, legacy_hash):
    async def run():
        session_id = str(uuid4())
        expected = {"boundHash": legacy_hash, "availableHash": legacy_hash, "compatible": True}
        for index, provider in enumerate([
            _LEGACY,
            _provider(**_EXPLICIT_DEFAULTS, endpoint={}),
            _provider(**_EXPLICIT_DEFAULTS, endpoint={"query": {}, "headers": {}}),
            _provider(baseUrl=_BASE_URL + "/v2", outputLimitField="max_tokens",
                      auth={"scheme": "bearer", "credentialRef": "new-ref"}),
        ]):
            async with _deployment(tmp_path, location, provider) as (server, protocol):
                session = _session(server, session_id, cold=index > 0)
                assert session.view()["implementation"] == expected
                if index > 0:
                    server.recover()
                assert protocol.calls == 0

    asyncio.run(run())
