import asyncio
from contextlib import asynccontextmanager
import json

from aiohttp import web
import pytest

from solaris_agent import create_agent_server, define_generation_channel
from solaris_agent.errors import ModelError, ServiceError
from solaris_agent.protocol import ChatCompletions


ANSWER = ('data: {"choices":[{"index":0,"delta":{"content":"OK"},"finish_reason":"stop"}]}\n\n'
          'data: [DONE]\n\n')


@asynccontextmanager
async def model_server(handler):
    app = web.Application()
    app.router.add_post("/v1/chat/completions", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        yield f"http://localhost:{port}/v1"
    finally:
        await runner.cleanup()


def request(url, secret="key", scheme="bearer"):
    return {"provider": {"baseUrl": url, "auth": {"scheme": scheme}},
            "payload": {"model": "text", "messages": [{"role": "user", "content": "hello"}],
                        "maxOutputTokens": 20}, "secret": secret}


async def collect(protocol, req):
    return [event async for event in protocol.stream(req)]


def test_reuses_connection_without_sharing_credentials_or_cookies():
    async def scenario():
        seen = []
        async def handler(req):
            seen.append((req.transport, req.headers.get("Authorization"), req.headers.get("X-API-Key"),
                         req.headers.get("Cookie"), await req.json()))
            response = web.Response(text=ANSWER, content_type="text/event-stream")
            response.set_cookie("provider", "untrusted")
            return response
        protocol = ChatCompletions()
        assert protocol._session is None
        async with model_server(handler) as url:
            try:
                requests = [request(url, "first"), request(url, "second", "x-api-key"), request(url, "third")]
                frozen = json.loads(json.dumps(requests))
                for req in requests:
                    assert (await collect(protocol, req))[-1]["text"] == "OK"
                assert requests == frozen
                assert len({id(item[0]) for item in seen}) == 1
                assert [(item[1], item[2], item[3]) for item in seen] == [
                    ("Bearer first", None, None), (None, "second", None), ("Bearer third", None, None)]
                await asyncio.gather(collect(protocol, request(url, "fourth")),
                                     collect(protocol, request(url, "fifth", "x-api-key")))
                assert {(item[1], item[2], item[3]) for item in seen[3:]} == {
                    ("Bearer fourth", None, None), (None, "fifth", None)}
                assert len(seen) == 5
                assert not protocol._session.connector._acquired
            finally:
                await protocol.close()
            assert protocol._session.closed
            with pytest.raises(ModelError, match="protocol-closed"):
                await collect(protocol, request(url))
            assert len(seen) == 5
    asyncio.run(scenario())


def test_shared_pool_does_not_add_a_capacity_limit():
    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()
        count = 0
        async def handler(req):
            nonlocal count
            await req.read()
            count += 1
            if count == 101:
                entered.set()
            await release.wait()
            return web.Response(text=ANSWER, content_type="text/event-stream")
        protocol = ChatCompletions()
        async with model_server(handler) as url:
            tasks = [asyncio.create_task(collect(protocol, request(url))) for _ in range(101)]
            try:
                await asyncio.wait_for(entered.wait(), 5)
                assert count == 101
                release.set()
                await asyncio.wait_for(asyncio.gather(*tasks), 5)
                assert not protocol._session.connector._acquired
            finally:
                release.set()
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                await protocol.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("failure", ["http", "stream"])
def test_failure_releases_response_and_next_request_is_sent_once(failure):
    async def scenario():
        calls = 0
        async def handler(req):
            nonlocal calls
            calls += 1
            await req.read()
            if calls == 1:
                if failure == "http":
                    return web.json_response({"error": {"code": "unavailable"}}, status=503)
                return web.Response(text="data: {broken}\n\n", content_type="text/event-stream")
            return web.Response(text=ANSWER, content_type="text/event-stream")
        protocol = ChatCompletions()
        async with model_server(handler) as url:
            try:
                with pytest.raises(ModelError) as error:
                    await collect(protocol, request(url))
                assert error.value.code == ("transport" if failure == "http" else "invalid-stream")
                assert calls == 1
                assert not protocol._session.connector._acquired
                assert (await asyncio.wait_for(collect(protocol, request(url)), 3))[-1]["text"] == "OK"
                assert calls == 2
                assert not protocol._session.connector._acquired
            finally:
                await protocol.close()
    asyncio.run(scenario())


def test_cancel_releases_an_active_response_before_client_close():
    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()
        calls = 0
        async def handler(req):
            nonlocal calls
            calls += 1
            await req.read()
            if calls > 1:
                return web.Response(text=ANSWER, content_type="text/event-stream")
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(req)
            await response.write(b'data: {"choices":[{"index":0,"delta":{"content":"start"}}]}\n\n')
            entered.set()
            await release.wait()
            return response
        protocol = ChatCompletions()
        async with model_server(handler) as url:
            task = asyncio.create_task(collect(protocol, request(url)))
            try:
                await asyncio.wait_for(entered.wait(), 3)
                session = protocol._session
                connector = session.connector
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                assert not connector._acquired
                assert (await asyncio.wait_for(collect(protocol, request(url)), 3))[-1]["text"] == "OK"
                assert calls == 2
                await asyncio.wait_for(asyncio.gather(protocol.close(), protocol.close()), 3)
                assert session.closed
                assert not connector._acquired
            finally:
                release.set()
                await protocol.close()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)
    asyncio.run(scenario())


def test_core_close_stops_active_stream_before_closing_client(tmp_path):
    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()
        calls = 0
        async def handler(req):
            nonlocal calls
            calls += 1
            await req.read()
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(req)
            entered.set()
            await release.wait()
            return response
        async with model_server(handler) as url:
            channel = define_generation_channel(
                name="text", version="1",
                generate={"model": "model/text",
                          "instructions": "Answer", "sampling": {"maxOutputTokens": 128}},
                read_output=lambda text, _input: text)
            provider = {"id": "model", "type": "chat-completions", "baseUrl": url,
                        "auth": {"scheme": "bearer", "credentialRef": "key"},
                        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}]}
            core = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[provider],
                                             implementation_hashes={channel.name: "a" * 64 for channel in [channel]}, authorize=lambda _: True,
                                             resolve_credential=lambda *_: "key")
            try:
                session = await core.create_session(channel="text", session_id="11111111-1111-4111-8111-111111111111",
                                                    principal={"namespace": "test", "id": "owner", "scope": "test"})
                receipt = await session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="active", content="question")
                observer = asyncio.create_task(receipt.wait())
                await asyncio.wait_for(entered.wait(), 3)
                http = core._protocol._session
                connector = http.connector
                await asyncio.wait_for(asyncio.gather(core.close(), core.close()), 3)
                assert http.closed
                assert not connector._acquired
                assert calls == 1
                assert session._stored.job is None
                assert "stop" not in session._stored.input("active")
                assert "terminal" not in session._stored.input("active")
                with pytest.raises(ServiceError, match="session-closed|server-closed"):
                    await asyncio.wait_for(observer, 3)
                assert not session._stored.watchers
            finally:
                release.set()
                await core.close()
    asyncio.run(scenario())


def test_core_owns_default_protocol_but_not_injected_protocol(tmp_path):
    async def scenario():
        async def make(directory, **options):
            return await create_agent_server(data_dir=directory, channels=[], providers=[],
                                            implementation_hashes={channel.name: "a" * 64 for channel in []}, authorize=lambda _: True,
                                            resolve_credential=lambda *_: "key", **options)
        core = await make(tmp_path / "default")
        protocol = core._protocol
        await asyncio.gather(core.close(), core.close())
        assert protocol._closing is not None and protocol._closing.done()
        assert protocol._session is None
        with pytest.raises(ModelError, match="protocol-closed"):
            await collect(protocol, request("https://example.invalid/v1"))

        class Injected:
            def __bool__(self):
                return False
            async def close(self):
                raise AssertionError("host owns this object")
        injected = Injected()
        core = await make(tmp_path / "injected", protocol=injected)
        assert core._protocol is injected
        await asyncio.gather(core.close(), core.close())
    asyncio.run(scenario())


@pytest.mark.parametrize("failure", ["session", "protocol", "both"])
def test_core_cleanup_failure_still_closes_resources_and_releases_volume(tmp_path, failure):
    async def scenario():
        core = await create_agent_server(data_dir=tmp_path, channels=[], providers=[],
                                         implementation_hashes={channel.name: "a" * 64 for channel in []}, authorize=lambda _: True,
                                         resolve_credential=lambda *_: "key")
        protocol = core._protocol
        closed = []
        class Journal:
            def close(self):
                closed.append("journal")
        class Stored:
            journal = Journal()
            async def close(self):
                if failure in ("session", "both"):
                    raise RuntimeError("session cleanup failed")
        core._sessions["broken"] = Stored()
        close_protocol = protocol._close
        async def fail_protocol():
            await close_protocol()
            raise RuntimeError("protocol cleanup failed")
        if failure in ("protocol", "both"):
            protocol._close = fail_protocol
        async def handler(req):
            await req.read()
            return web.Response(text=ANSWER, content_type="text/event-stream")
        async with model_server(handler) as url:
            await collect(protocol, request(url))
            results = await asyncio.gather(core.close(), core.close(), return_exceptions=True)
            assert all(isinstance(error, RuntimeError) for error in results)
            assert results[0] is results[1]
            assert str(results[0]) == ("protocol cleanup failed" if failure == "protocol" else "session cleanup failed")
            assert protocol._session.closed
            assert closed == ["journal"]
        reopened = await create_agent_server(data_dir=tmp_path, channels=[], providers=[],
                                             implementation_hashes={channel.name: "a" * 64 for channel in []}, authorize=lambda _: True,
                                             resolve_credential=lambda *_: "key")
        await reopened.close()
    asyncio.run(scenario())
