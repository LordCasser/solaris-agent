import asyncio
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ServiceError, create_agent_server, define_generation_channel


PRINCIPAL = {"namespace": "snapshot-test", "id": "owner", "scope": "team"}
ANSWER = "snapshot answer"


async def within(awaitable):
    return await asyncio.wait_for(awaitable, 3)


class HeldProtocol:
    def __init__(self):
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def stream(self, _request):
        self.entered.set()
        await self.release.wait()
        yield {"type": "result", "text": ANSWER, "stop": "stop"}


class SnapshotTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-read-snapshot-")
        self.read_entered = asyncio.Event()
        self.read_release = asyncio.Event()
        self.pause_next_read = False
        self.deny_all_read = False
        self.readable = True
        self.protocol = HeldProtocol()

        async def authorize(access):
            if access["action"] == "read" and self.deny_all_read:
                return False
            if access["action"] == "read" and "materials" in access["sources"] and not self.readable:
                return False
            if access["action"] == "read" and self.pause_next_read:
                self.pause_next_read = False
                self.read_entered.set()
                await self.read_release.wait()
            return True

        self.core = await within(create_agent_server(
            data_dir=Path(self.temp.name), implementation_hashes={channel.name: "a" * 64 for channel in [define_generation_channel(
                name="text", version="1", knowledge=[{"source": "materials", "text": "private"}],
                generate={"model": "model/text", "instructions": "Answer.",
                          "sampling": {"maxOutputTokens": 64}},
                read_output=lambda text, _parsed=None: {"text": text},
            )]},
            channels=[define_generation_channel(
                name="text", version="1", knowledge=[{"source": "materials", "text": "private"}],
                generate={"model": "model/text", "instructions": "Answer.",
                          "sampling": {"maxOutputTokens": 64}},
                read_output=lambda text, _parsed=None: {"text": text},
            )],
            providers=[{"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
                        "auth": {"scheme": "bearer", "credentialRef": "key"},
                        "models": [{"id": "text", "contextTokens": 4096, "maxOutputTokens": 128}]}],
            authorize=authorize, resolve_credential=lambda _principal, _ref: "secret", protocol=self.protocol,
        ))
        self.session = await within(self.core.create_session(
            channel="text", session_id=str(uuid4()), principal=PRINCIPAL,
        ))

    async def asyncTearDown(self):
        await within(self.core.close())
        self.temp.cleanup()

    async def assert_snapshot_query(self, query, snapshot_view):
        receipt = await within(self.session.submit(branch_id=self.session._stored.records.get("current", {}).get("branchId"), request_id="q", content="hello"))
        await within(self.protocol.entered.wait())

        self.pause_next_read = True
        query_task = asyncio.create_task(query())
        await within(self.read_entered.wait())

        self.protocol.release.set()
        result = await within(receipt.wait())
        self.assertEqual(result, {"status": "completed", "output": {"text": ANSWER}})
        completed = await within(self.session.find_input("q"))
        self.assertEqual(completed["status"], "completed")

        self.read_release.set()
        snapshot = await within(query_task)
        old_status, old_seq, _old_output = snapshot_view(snapshot)
        self.assertEqual(old_status, "working")
        self.assertLess(old_seq, completed["commitSeq"])

        fresh = await within(query())
        fresh_status, fresh_seq, output = snapshot_view(fresh)
        self.assertEqual(fresh_status, "completed")
        self.assertEqual(fresh_seq, completed["commitSeq"])
        self.assertEqual(output, {"text": ANSWER})

    async def test_find_input_returns_the_captured_working_snapshot(self):
        await self.assert_snapshot_query(
            lambda: self.session.find_input("q"),
            lambda value: (value["status"], value["commitSeq"], value.get("output")),
        )

    async def test_view_returns_the_captured_working_snapshot(self):
        await self.assert_snapshot_query(
            self.session.view,
            lambda value: (value["latestInput"]["status"], value["commitSeq"], value["latestInput"].get("output")),
        )

    async def test_list_inputs_returns_the_captured_working_snapshot(self):
        await self.assert_snapshot_query(
            lambda: self.session.list_inputs(limit=10),
            lambda value: (value["items"][0]["status"], value["items"][0]["commitSeq"], value["items"][0].get("output")),
        )

    async def test_response_and_context_check_basic_read_before_request_lookup(self):
        self.protocol.release.set()
        receipt = await within(self.session.submit(request_id="private", content="hello"))
        await within(receipt.wait())
        request_ref = (await within(self.session.activity()))["requests"][0]["requestRef"]

        self.readable = False
        for method, missing_code in ((self.session.context, "request-not-found"),
                                     (self.session.response, "response-not-found")):
            with self.assertRaises(ServiceError) as known:
                await within(method(request_ref))
            with self.assertRaises(ServiceError) as unknown:
                await within(method("random-unknown-ref"))
            self.assertEqual((known.exception.code, known.exception.status), ("forbidden", 403))
            self.assertEqual((unknown.exception.code, unknown.exception.status), (missing_code, 404))

        self.deny_all_read = True
        for method in (self.session.context, self.session.response):
            errors = []
            for ref in (request_ref, "random-unknown-ref"):
                with self.assertRaises(ServiceError) as caught:
                    await within(method(ref))
                errors.append((caught.exception.code, caught.exception.status))
            self.assertEqual(errors, [("forbidden", 403), ("forbidden", 403)])


if __name__ == "__main__":
    unittest.main()
