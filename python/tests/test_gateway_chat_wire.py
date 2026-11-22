"""Exercise a configured gateway through the default SDK transport."""

import asyncio
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase
from uuid import uuid4

import pytest

from solaris_agent import create_agent_server, define_generation_channel

from .fakes import PRINCIPAL


class ChatGatewayWireTests(IsolatedAsyncioTestCase):
    async def test_exact_gateway_receives_one_configured_post(self):
        web = pytest.importorskip("aiohttp.web")
        test_utils = pytest.importorskip("aiohttp.test_utils")
        received = []

        async def handle(request):
            received.append((request, await request.json()))
            return web.Response(
                content_type="text/event-stream",
                text=(
                    'data: {"choices":[{"index":0,"delta":{"content":"answer"},'
                    '"finish_reason":"stop"}]}\n\n'
                    'data: [DONE]\n\n'
                ),
            )

        data_dir = self.enterContext(TemporaryDirectory())
        gateway = await self.enterAsyncContext(test_utils.RawTestServer(handle))
        path = "/tenants/team%2Fblue/deployments/chat/respond"
        query = {"api-version": "2026-11-03", "地区 &+": "東京 &+", "empty": ""}
        provider = {
            "id": "gateway",
            "endpoint": {
                "url": str(gateway.make_url(path)),
                "query": query,
                "headers": {"X-Tenant-Id": "team blue"},
            },
            "auth": {
                "scheme": "x-api-key",
                "credentialRef": "gateway-key",
                "header": "Api-Key",
            },
            "models": [{
                "id": "text",
                "wireModelId": "gateway-model",
                "contextTokens": 8192,
                "maxOutputTokens": 512,
            }],
        }
        channel = define_generation_channel(
            name="gen", version="1", model="gateway/text",
            instructions="Answer briefly.", sampling={"maxOutputTokens": 128},
        )
        credentials = {"gateway-key": "wire-secret"}
        server = create_agent_server(
            data_dir=data_dir, channels=[channel], providers=[provider],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, ref: credentials[ref],
        )
        # The default protocol owns its HTTP session and needs separate cleanup.
        self.addAsyncCleanup(server._protocol.close)
        self.addAsyncCleanup(server.close)
        session = server.create_session(
            channel="gen", session_id=str(uuid4()), principal=PRINCIPAL,
        )
        submission = await session.submit(request_id="r1", content="question")
        result = await asyncio.wait_for(submission.wait(), timeout=5)

        assert result == {"status": "completed", "output": "answer"}
        assert len(received) == 1
        request, body = received[0]
        assert request.method == "POST"
        assert request.raw_path.partition("?")[0] == path
        assert sorted(request.query.items()) == sorted(query.items())
        assert request.headers.getall("X-Tenant-Id") == ["team blue"]
        assert request.headers.getall("Api-Key") == ["wire-secret"]
        assert "x-api-key" not in request.headers
        assert "authorization" not in request.headers
        assert request.headers.getall("Content-Type") == ["application/json"]
        assert request.headers.getall("Accept") == ["text/event-stream"]
        assert body["model"] == "gateway-model"
        assert body["max_completion_tokens"] == 128
        assert body["stream"] is True
