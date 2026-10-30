import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from aiohttp.test_utils import TestClient, TestServer

from solaris_agent import create_agent_server, define_generation_channel, define_interactive_channel
from solaris_agent.http import create_http_app


PRINCIPAL = {"namespace": "test", "id": "a", "scope": "team"}


class HttpTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.readable = True
        self.configure_allowed = True
        self.delete_allowed = True
        self.current_id = "a"

        async def stream(_request):
            yield {"type": "result", "text": "answer", "stop": "stop"}

        async def authorize(access):
            if access["action"] == "configure":
                return self.configure_allowed
            if access["action"] == "delete":
                return self.delete_allowed
            return access["action"] != "read" or "materials" not in access["sources"] or self.readable

        self.core = await create_agent_server(
            data_dir=Path(self.temp.name), implementation_hashes={channel.name: "a" * 64 for channel in [define_generation_channel(
                name="text", version="1", knowledge=[{"source": "materials", "text": "private"}],
                generate={"model": "test/x", "instructions": "Answer",
                          "sampling": {"maxOutputTokens": 50}}, read_output=lambda text, _parsed=None: {"text": text},
                configuration={"conversations": {"generate": {
                    "instructions": {"review": {"label": "Review", "value": "PRIVATE_REVIEW"}},
                }}}), define_interactive_channel(
                name="chat", version="1", conversation={"model": "test/x", "instructions": "Chat",
                                                           "sampling": {"maxOutputTokens": 50}},
                configuration={"conversations": {"main": {
                    "instructions": {"review": {"label": "Review", "value": "PRIVATE_REVIEW"}},
                }}})]},
            channels=[define_generation_channel(
                name="text", version="1", knowledge=[{"source": "materials", "text": "private"}],
                generate={"model": "test/x", "instructions": "Answer",
                          "sampling": {"maxOutputTokens": 50}}, read_output=lambda text, _parsed=None: {"text": text},
                configuration={"conversations": {"generate": {
                    "instructions": {"review": {"label": "Review", "value": "PRIVATE_REVIEW"}},
                }}}), define_interactive_channel(
                name="chat", version="1", conversation={"model": "test/x", "instructions": "Chat",
                                                           "sampling": {"maxOutputTokens": 50}},
                configuration={"conversations": {"main": {
                    "instructions": {"review": {"label": "Review", "value": "PRIVATE_REVIEW"}},
                }}})],
            providers=[{"id": "test", "type": "chat-completions", "baseUrl": "https://example.invalid",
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

    async def make_session(self, channel="text"):
        session_id = "123e4567-e89b-12d3-a456-426614174000"
        path = f"/channels/{channel}/sessions/{session_id}"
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
        unsupported = await self.request(path, "PATCH")
        self.assertEqual(unsupported.status, 405)
        self.assertEqual(unsupported.headers["Allow"], "GET, PUT, DELETE")

    async def test_http_metadata_create_retry_list_and_delete(self):
        session_id = "123e4567-e89b-12d3-a456-426614174001"
        path = f"/channels/text/sessions/{session_id}"
        first = await self.request(path, "PUT", {"metadata": {"businessId": "shared", "label": "一"}})
        self.assertEqual(first.status, 201)
        self.assertEqual((await first.json())["metadata"], {"businessId": "shared", "label": "一"})
        retry = await self.request(path, "PUT", {"metadata": {"businessId": "different", "label": "二"}})
        self.assertEqual(retry.status, 200)
        self.assertEqual((await retry.json())["metadata"], {"businessId": "shared", "label": "一"})
        page = await (await self.request("/channels/text/sessions")).json()
        listed, = [item for item in page["items"] if item["sessionId"] == session_id]
        self.assertEqual(listed["metadata"], {"businessId": "shared", "label": "一"})

        self.delete_allowed = False
        denied = await self.request(path, "DELETE")
        self.assertEqual(denied.status, 403)
        self.delete_allowed = True
        deleted = await self.request(path, "DELETE")
        self.assertEqual(deleted.status, 204)
        self.assertEqual(await deleted.read(), b"")
        missing = await self.request(path)
        self.assertEqual(missing.status, 404)
        missing_delete = await self.request(path, "DELETE")
        self.assertEqual(missing_delete.status, 404)
        for value in (None, [], "scalar", 7):
            invalid = await self.request(path, "PUT", {"metadata": value})
            self.assertEqual(invalid.status, 400)
            self.assertEqual((await invalid.json())["error"]["code"], "invalid-metadata")

    async def test_configuration_http_get_put_and_permission(self):
        _, path = await self.make_session()
        response = await self.request(path + "/configuration")
        self.assertEqual(response.status, 200)
        value = await response.json()
        self.assertEqual(value["options"]["conversations"]["generate"]["instructions"],
                         {"review": {"label": "Review"}})
        self.assertNotIn("PRIVATE_REVIEW", json.dumps(value))
        query = await self.request(path + "/configuration?branchId=anything")
        self.assertEqual(query.status, 400)
        self.assertEqual((await query.json())["error"]["code"], "invalid-configuration")
        bad_branch_type = await self.request(path + "/configuration", "PUT", {"values": {}, "branchId": 7})
        self.assertEqual(bad_branch_type.status, 400)
        self.assertEqual((await bad_branch_type.json())["error"]["code"], "invalid-branch-id")

        self.configure_allowed = False
        denied = await self.request(path + "/configuration", "PUT", {
            "values": {"conversations": {"generate": {"instructions": "review"}}},
        })
        self.assertEqual(denied.status, 403)
        self.assertEqual((await (await self.request(path + "/configuration")).json())["values"], {})

        self.configure_allowed = True
        updated = await self.request(path + "/configuration", "PUT", {
            "values": {"conversations": {"generate": {"instructions": "review"}}},
        })
        self.assertEqual(updated.status, 200)
        self.assertEqual((await updated.json())["values"],
                         {"conversations": {"generate": {"instructions": "review"}}})
        self.assertEqual((await (await self.request(path + "/configuration")).json())["values"],
                         {"conversations": {"generate": {"instructions": "review"}}})
        invalid = await self.request(path + "/configuration", "PUT", {"values": {"knowledge": []}})
        self.assertEqual(invalid.status, 400)
        self.assertEqual((await invalid.json())["error"]["code"], "invalid-configuration")

    async def test_branch_configuration_requires_current_branch_id(self):
        _, path = await self.make_session("chat")
        current = await (await self.request(path)).json()
        branch_id = current["branch"]["branchId"]
        values = {"values": {"conversations": {"main": {"instructions": "review"}}}}
        missing = await self.request(path + "/configuration", "PUT", values)
        self.assertEqual(missing.status, 400)
        self.assertEqual((await missing.json())["error"]["code"], "invalid-branch-id")
        invalid = await self.request(path + "/configuration", "PUT", {**values, "branchId": 7})
        self.assertEqual(invalid.status, 400)
        self.assertEqual((await invalid.json())["error"]["code"], "invalid-branch-id")
        stale = await self.request(path + "/configuration", "PUT", {**values, "branchId": "old-branch"})
        self.assertEqual(stale.status, 409)
        self.assertEqual((await stale.json())["error"]["code"], "stale-branch")
        empty_string = await self.request(path + "/configuration", "PUT", {**values, "branchId": ""})
        self.assertEqual(empty_string.status, 409)
        self.assertEqual((await empty_string.json())["error"]["code"], "stale-branch")
        success = await self.request(path + "/configuration", "PUT", {**values, "branchId": branch_id})
        self.assertEqual(success.status, 200)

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

    async def test_response_resource_reads_only_accepted_result_and_rechecks_read_access(self):
        _, path = await self.make_session()
        await self.request(path + "/inputs", "POST", {"requestId": "q", "content": "hello"})
        session = await self.core.open_session(channel="text", session_id=path.split("/")[4], principal=PRINCIPAL)
        await asyncio.wait_for(session.submission("q").wait(), 2)
        ref = (await session.activity())["requests"][0]["requestRef"]
        response = await self.request(path + "/responses/unknown")
        self.assertEqual(response.status, 404)
        self.assertEqual((await response.json())["error"]["code"], "response-not-found")
        response = await self.request(path + "/responses/" + ref)
        self.assertEqual(response.status, 200)
        value = await response.json()
        self.assertEqual(value["text"], "answer")
        self.assertEqual(value["blocks"], [{"type": "text", "text": "answer"}])
        context_url = path + "/context?requestRef=" + ref
        context_response = await self.request(context_url)
        self.assertEqual(context_response.status, 200)
        context = await context_response.json()
        self.assertEqual(set(context), {"sessionId", "requestRef", "commitSeq", "model", "contextTokens",
                                        "estimatedInputTokens", "reservedOutputTokens", "headroomTokens",
                                        "remainingInputTokens"})
        self.assertEqual((context["model"], context["contextTokens"], context["reservedOutputTokens"]),
                         ("test/x", 4096, 50))
        invalid_context = await self.request(path + "/context")
        self.assertEqual(invalid_context.status, 400)
        self.assertEqual((await invalid_context.json())["error"]["code"], "invalid-context-scope")
        duplicate_context = await self.request(path + "/context?requestRef=" + ref + "&requestRef=" + ref)
        self.assertEqual(duplicate_context.status, 400)
        self.assertEqual((await duplicate_context.json())["error"]["code"], "invalid-context-scope")
        unknown_context = await self.request(path + "/context?requestRef=unknown")
        self.assertEqual(unknown_context.status, 404)
        self.assertEqual((await unknown_context.json())["error"]["code"], "request-not-found")
        self.readable = False
        denied = await self.request(path + "/responses/" + ref)
        self.assertEqual(denied.status, 403)
        denied_context = await self.request(context_url)
        self.assertEqual(denied_context.status, 403)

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
