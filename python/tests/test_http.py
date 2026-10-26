import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from aiohttp.test_utils import TestClient, TestServer

from solaris_agent import create_agent_server, define_generation_channel
from solaris_agent.http import create_http_app


PRINCIPAL = {"namespace": "test", "id": "a", "scope": "team"}


class HttpTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.readable = True
        self.current_id = "a"

        async def stream(_request):
            yield {"type": "result", "text": "answer", "stop": "stop"}

        async def authorize(access):
            return access["action"] != "read" or "materials" not in access["sources"] or self.readable

        self.core = await create_agent_server(
            data_dir=Path(self.temp.name), implementation_hash="a" * 64,
            channels=[define_generation_channel(
                name="text", version="1", knowledge=[{"source": "materials", "text": "private"}],
                generate={"model": {"endpoint": "test", "modelId": "x"}, "instructions": "Answer",
                          "sampling": {"maxOutputTokens": 50}}, read_output=lambda text, _parsed=None: {"text": text})],
            endpoints=[{"id": "test", "type": "chat-completions", "baseUrl": "https://example.invalid",
                        "auth": {"scheme": "bearer", "credentialRef": "key"},
                        "models": [{"id": "x", "contextTokens": 4096, "maxOutputTokens": 100}]}],
            authorize=authorize, resolve_credential=lambda _principal, _ref: "secret",
            protocol=type("Protocol", (), {"stream": staticmethod(stream)})())

        async def authenticate(request):
            if request.headers.get("Authorization") != "Bearer token":
                return None
            return {"namespace": "test", "id": self.current_id, "scope": "team"}

        self.client = TestClient(TestServer(create_http_app(self.core, authenticate)))
        await self.client.start_server()

    async def asyncTearDown(self):
        await self.client.close()
        await self.core.close()
        self.temp.cleanup()

    async def request(self, path, method="GET", value=None):
        kwargs = {"headers": {"Authorization": "Bearer token"}}
        if value is not None:
            kwargs["json"] = value
        return await self.client.request(method, path, **kwargs)

    async def make_session(self):
        session_id = "123e4567-e89b-12d3-a456-426614174000"
        path = f"/channels/text/sessions/{session_id}"
        response = await self.request(path, "PUT", {})
        self.assertEqual(response.status, 201)
        return session_id, path

    async def test_routes_statuses_deduplication_and_pages(self):
        session_id, path = await self.make_session()
        response = await self.request(path, "PUT", {})
        self.assertEqual(response.status, 200)
        response = await self.request(path + "/inputs", "POST", {"requestId": "q", "content": "hello"})
        self.assertEqual(response.status, 202)
        self.assertEqual(response.headers["Location"], path + "/inputs/q")
        first = await response.json()
        self.assertEqual(first["status"], "accepted")
        response = await self.request(path + "/inputs", "POST", {"requestId": "q", "content": "changed"})
        self.assertEqual(response.status, 200)
        self.assertEqual((await response.json())["requestId"], "q")
        self.assertEqual((await (await self.request(path + "/inputs?limit=1")).json())["items"][0]["requestId"], "q")
        self.assertEqual((await (await self.request("/channels/text/sessions")).json())["items"][0]["sessionId"], session_id)
        self.assertEqual((await self.request(path + "/inputs/missing")).status, 404)
        self.assertEqual((await self.request(path, "DELETE")).status, 405)

    async def test_disconnecting_observer_does_not_cancel_work(self):
        entered, release = asyncio.Event(), asyncio.Event()

        async def stream(_request):
            entered.set()
            await release.wait()
            yield {"type": "result", "text": "finished", "stop": "stop"}

        self.core._protocol.stream = stream
        session_id, path = await self.make_session()
        await self.request(path + "/inputs", "POST", {"requestId": "q", "content": "hello"})
        await entered.wait()
        response = await self.client.get(path + "/inputs/q/events", headers={"Authorization": "Bearer token"})
        self.assertIn(b"event: snapshot", await response.content.readline())
        response.close()
        release.set()
        session = await self.core.open_session(channel="text", session_id=session_id, principal=PRINCIPAL)
        result = await asyncio.wait_for(session.submission("q").wait(), 2)
        self.assertEqual(result["status"], "completed", session._stored.input("q"))

    async def _assert_revocation_closes_stream(self, *, identity=False):
        entered, release = asyncio.Event(), asyncio.Event()

        async def stream(_request):
            entered.set()
            await release.wait()
            yield {"type": "result", "text": "private-answer-marker", "stop": "stop"}

        self.core._protocol.stream = stream
        _, path = await self.make_session()
        await self.request(path + "/inputs", "POST", {"requestId": "q", "content": "hello"})
        await entered.wait()
        response = await self.client.get(path + "/inputs/q/events", headers={"Authorization": "Bearer token"})
        self.assertIn(b"event: snapshot", await response.content.readline())
        if identity:
            self.current_id = "other"
        else:
            self.readable = False
        release.set()
        tail = await asyncio.wait_for(response.content.read(), 2)
        response.close()
        self.assertNotIn(b"private-answer-marker", tail)

    async def test_identity_change_closes_sse_without_leaking_result(self):
        await self._assert_revocation_closes_stream(identity=True)

    async def test_material_read_revocation_closes_sse_without_leaking_result(self):
        await self._assert_revocation_closes_stream()


if __name__ == "__main__":
    unittest.main()
