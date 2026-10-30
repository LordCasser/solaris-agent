import asyncio
import tempfile
import unittest
from pathlib import Path
from aiohttp.test_utils import TestClient, TestServer
from yarl import URL

from solaris_agent import create_agent_server, define_generation_channel
from solaris_agent.http import create_http_app


class HttpAuditTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.current_id = "a"

        async def stream(_request):
            await asyncio.Event().wait()
            yield {"type": "result", "text": "never", "stop": "stop"}

        async def authorize(_access):
            return True

        self.core = await create_agent_server(
            data_dir=Path(self.temp.name), implementation_hashes={channel.name: "a" * 64 for channel in [define_generation_channel(
                name="text", version="1", generate={
                    "model": "test/x",
                    "instructions": "Answer", "sampling": {"maxOutputTokens": 50},
                }, read_output=lambda text, _parsed=None: {"text": text},
            )]},
            channels=[define_generation_channel(
                name="text", version="1", generate={
                    "model": "test/x",
                    "instructions": "Answer", "sampling": {"maxOutputTokens": 50},
                }, read_output=lambda text, _parsed=None: {"text": text},
            )],
            providers=[{"id": "test", "type": "chat-completions", "baseUrl": "https://example.invalid",
                        "auth": {"scheme": "bearer", "credentialRef": "key"},
                        "models": [{"id": "x", "contextTokens": 4096, "maxOutputTokens": 100}]}],
            authorize=authorize, resolve_credential=lambda _principal, _ref: "secret",
            protocol=type("Protocol", (), {"stream": staticmethod(stream)})(),
        )

        async def authenticate(request):
            if request.headers.get("Authorization") != "Bearer token":
                return None
            return {"namespace": "test", "id": self.current_id, "scope": "team"}

        self.client = TestClient(TestServer(create_http_app(self.core, authenticate)))
        await self.client.start_server()
        self.path = "/channels/text/sessions/123e4567-e89b-12d3-a456-426614174000"

    async def asyncTearDown(self):
        await self.client.close()
        await self.core.close()
        self.temp.cleanup()

    async def request(self, path, method="GET", *, data=None, headers=None):
        return await self.client.request(
            method, path, data=data,
            headers={"Authorization": "Bearer token", **(headers or {})},
        )

    async def test_first_sse_snapshot_is_reauthorized_before_headers(self):
        await self.request(self.path, "PUT", data="{}", headers={"Content-Type": "application/json"})
        await self.request(self.path + "/inputs", "POST", data='{"requestId":"q","content":"hello"}',
                           headers={"Content-Type": "application/json"})
        original_open = self.core.open_session

        async def open_session(**kwargs):
            session = await original_open(**kwargs)
            original_watch = session.watch

            async def revoke_before_first_delivery(**watch_args):
                async for event in original_watch(**watch_args):
                    self.current_id = "other"
                    yield event

            session.watch = revoke_before_first_delivery
            return session

        self.core.open_session = open_session
        response = await self.client.get(self.path + "/inputs/q/events", headers={"Authorization": "Bearer token"})
        self.assertEqual(response.status, 403)
        self.assertEqual(response.content_type, "application/json")
        self.assertEqual(await response.json(), {"error": {"code": "forbidden", "message": "forbidden"}})

    async def test_disconnect_closes_the_watch_generator(self):
        await self.request(self.path, "PUT", data="{}", headers={"Content-Type": "application/json"})
        await self.request(self.path + "/inputs", "POST", data='{"requestId":"q","content":"hello"}',
                           headers={"Content-Type": "application/json"})
        closed = asyncio.Event()
        original_open = self.core.open_session

        async def open_session(**kwargs):
            session = await original_open(**kwargs)
            original_watch = session.watch

            async def watched(**watch_args):
                try:
                    async for event in original_watch(**watch_args):
                        yield event
                finally:
                    closed.set()

            session.watch = watched
            return session

        self.core.open_session = open_session
        response = await self.client.get(self.path + "/inputs/q/events", headers={"Authorization": "Bearer token"})
        self.assertEqual(response.status, 200)
        self.assertIn(b"event: snapshot", await response.content.readline())
        response.close()
        await asyncio.wait_for(closed.wait(), 2)

    async def test_invalid_json_and_malformed_encoded_route_parameter_are_safe(self):
        invalid = await self.request(self.path, "PUT", data="{", headers={"Content-Type": "application/json"})
        self.assertEqual(invalid.status, 400)
        self.assertEqual(await invalid.json(), {"error": {"code": "invalid-json", "message": "invalid-json"}})
        malformed = await self.client.get(URL("/channels/text/sessions/%ZZ", encoded=True),
                                          headers={"Authorization": "Bearer token"})
        self.assertEqual(malformed.status, 400)
        self.assertEqual(await malformed.json(), {"error": {"code": "invalid-request", "message": "invalid-request"}})
        encoded_separator = await self.client.get(
            URL("/channels/text/sessions/123e4567-e89b-12d3-a456-426614174000%2Fextra", encoded=True),
            headers={"Authorization": "Bearer token"},
        )
        self.assertEqual(encoded_separator.status, 400)
        self.assertEqual(await encoded_separator.json(), {
            "error": {"code": "invalid-session-id", "message": "invalid-session-id"}
        })

    async def test_authenticator_must_return_a_complete_identity(self):
        app = create_http_app(self.core, lambda _request: {"namespace": "test", "id": "", "scope": "team"})
        client = TestClient(TestServer(app))
        await client.start_server()
        try:
            response = await client.get(self.path)
            self.assertEqual(response.status, 401)
            self.assertEqual(await response.json(), {"error": {"code": "unauthenticated", "message": "unauthenticated"}})
        finally:
            await client.close()


if __name__ == "__main__":
    unittest.main()
