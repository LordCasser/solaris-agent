"""Run the same public interrupt scenario against the checkout or installed wheel."""

import asyncio
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ServiceError, create_agent_server, define_interactive_channel, define_tool

NOTICE = "本轮回答采样已被打断。"


def call(name, **arguments):
    return {"type": "result", "text": "", "stop": "tools", "toolCalls": [
        {"id": name, "name": name, "arguments": json.dumps(arguments)}]}


class Scenario:
    def __init__(self):
        self.slow = asyncio.Event()
        self.sent = asyncio.Event()
        self.release = asyncio.Event()
        self.finish_child = asyncio.Event()
        self.continued = asyncio.Event()
        self.calls = 0
        self.executions = 0
        self.parent_id = None
        self.continuation = []

    async def stream(self, request):
        self.calls += 1
        messages = request["payload"]["messages"]
        last = messages[-1]
        if "Research independently" in messages[0]["content"]:
            if last["role"] == "user":
                await self.slow.wait()
                yield call("conversation_message", mode="send", conversationId=self.parent_id, content="child finding")
            else:
                self.sent.set()
                await self.finish_child.wait()
                yield call("end", answer="investigation complete")
        elif last["content"] == "investigate":
            yield call("evidence")
        elif last.get("callId") == "evidence":
            yield call("conversation_create", key="worker", target="probe", material="inspect")
        elif last["content"] == "use correction":
            self.continuation = [m["content"] for m in messages]
            self.continued.set()
            yield {"type": "result", "text": "complete answer", "stop": "stop",
                   "usage": {"input": 15, "output": 3}, "finalFields": ["input", "output"]}
        else:
            yield {"type": "usage", "usage": {"input": 10}, "finalFields": ["input"]}
            yield {"type": "delta", "kind": "text", "text": "obsolete preview"}
            self.slow.set()
            try:
                await self.release.wait()
            except asyncio.CancelledError:
                await self.release.wait()
            yield {**call("evidence"), "text": "obsolete answer"}

    def assemble(self, directory):
        def evidence(ctx):
            self.executions += 1
            return "document read"
        tool = define_tool(name="evidence", description="Read document", parameters={"type": "object"}, execute=evidence)
        channel = define_interactive_channel(name="chat", version="1", model="p/m", instructions="Investigate.",
            tools=["evidence"], delegation={"maxGeneration": 1, "maxChildren": 1, "targets": {"probe": {
                "model": "p/m", "instructions": "Research independently.", "end": {"type": "object",
                "properties": {"answer": {"type": "string"}}, "required": ["answer"]}}}})
        provider = {"id": "p", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
                    "auth": {"scheme": "bearer", "credentialRef": "fixture"},
                    "models": [{"id": "m", "contextTokens": 8192, "maxOutputTokens": 512}]}
        return create_agent_server(data_dir=directory, channels=[channel], providers=[provider], registered_tools=[tool],
                                   authorize=lambda _: True, resolve_credential=lambda *_: "fixture", protocol=self)


class InterruptMilestone(unittest.IsolatedAsyncioTestCase):
    async def test_live_child_and_recovery(self):
        with tempfile.TemporaryDirectory() as tmp:
            for child in (True, False):
                with self.subTest(live_child=child):
                    async with asyncio.timeout(8):
                        await self.run_scenario(Path(tmp) / str(child), child)

    async def run_scenario(self, directory, child):
        driver = Scenario()
        server = driver.assemble(directory)
        options = dict(channel="chat", session_id=str(uuid4()), principal={"namespace": "test", "id": "reader"})
        try:
            session = server.create_session(**options)
            driver.parent_id = session.activity()["conversations"][0]["conversationId"]
            original = await session.submit(request_id="root", content="investigate" if child else "hold")
            await driver.slow.wait()
            if child:
                await driver.sent.wait()
            turn = session.find_input("root")["turnId"]
            self.assertIn("obsolete preview", str(session.activity().get("partials")))
            with self.assertRaisesRegex(ServiceError, "unsupported-capability"):
                await session.submit(request_id="fix", content="use correction", mode="interrupt", turn_id=turn,
                                     submitter=options["principal"])
            fix = await session.submit(request_id="fix", content="use correction", mode="interrupt", turn_id=turn)
            with self.assertRaisesRegex(ServiceError, "submitter-conflict"):
                await session.submit(request_id="fix", content="ignored", submitter=options["principal"])
            pending = session.find_input("fix")
            self.assertEqual((pending["status"], pending["delivery"], pending["progress"], pending["turnId"]),
                             ("accepted", "pending", {"phase": "pending"}, turn))
            self.assertNotIn("output", pending)
            self.assertEqual(session.usage(request_id="fix")["totals"]["attempts"], 0)
            self.assertNotIn("obsolete preview", str(session.activity()))
            with self.assertRaisesRegex(ServiceError, "investigation-forbidden"):
                session.tool_facts(request_id="fix", conversation_id=driver.parent_id)
            page = session.messages(limit=1)
            while page["messages"][0].get("kind") != "interrupt":
                cursor = page["nextCursor"]
                self.assertIsInstance(cursor, str)
                page = session.messages(cursor=cursor, limit=1)
            [notice] = page["messages"]
            self.assertEqual((notice["role"], notice["content"], notice["requestId"]), ("system", NOTICE, "fix"))
            if not child:
                cold_dir = directory.with_name("cold")
                shutil.copytree(directory, cold_dir, ignore=shutil.ignore_patterns(".solaris-agent.lock*"))
            driver.release.set()
            await driver.continued.wait()
            if child:
                finding = next(i for i, m in enumerate(driver.continuation) if "child finding" in m)
                self.assertLess(finding, driver.continuation.index("use correction"))
                self.assertTrue(session.view()["active"])
                driver.finish_child.set()
            self.assertNotIn(NOTICE, "".join(driver.continuation))
            expected = {"status": "completed", "output": "complete answer"}
            self.assertEqual(await fix.wait(), expected)
            self.assertEqual(await original.wait(), expected)
            await session.when_idle()
            self.assertEqual(driver.executions, int(child))
            self.assertEqual(session.find_input("fix")["output"], expected["output"])
            messages = session.messages()["messages"]
            self.assertEqual([m for m in messages if m.get("kind") == "interrupt"], [notice])
            self.assertNotIn("obsolete", str(messages))
            statuses = [r["status"] for r in session.activity()["requests"]]
            self.assertEqual(statuses.count("cancelled"), 1)
            totals = session.usage(request_id="fix")["totals"]
            self.assertEqual((totals["tokens"]["input"]["observed"], totals["tokens"]["output"]["observed"]), (25, 3))
        finally:
            driver.release.set()
            driver.finish_child.set()
            await server.close()
        reopened = Scenario()
        server = reopened.assemble(directory if child else cold_dir)
        try:
            session = server.open_session(**options)
            replay = await session.submit(request_id="fix", content="ignored")
            self.assertEqual([m for m in session.messages()["messages"] if m.get("kind") == "interrupt"], [notice])
            self.assertEqual(session.messages(cursor=cursor, limit=1)["messages"], [notice])
            self.assertEqual(reopened.calls, 0)
            if not child:
                self.assertEqual(session.find_input("fix")["delivery"], "pending")
                self.assertTrue(session.recover())
            self.assertEqual(await replay.wait(), expected)
            self.assertEqual(reopened.calls, int(not child))
        finally:
            await server.close()


if __name__ == "__main__":
    unittest.main()
