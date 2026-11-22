"""Skill bodies count in the budget of the copy that is actually sent.

The frozen request stores skill ids, not bodies. The provider copy appends
each selected body from the session snapshot. A request that fits before
that copy and reaches or exceeds the window afterwards fails as
context-budget with zero provider calls. Conversation answers still get
the one existing compaction; generation and a direct workflow request do
not. Recovery checks the same snapshot, and a historical read keeps the
estimate saved with the request.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ModelError, ServiceError, create_agent_server,
                           define_generation_channel,
                           define_interactive_channel,
                           define_workflow_channel)
from solaris_agent.llm import estimate_input_tokens

from .fakes import PRINCIPAL, FakeProtocol


WINDOW = 4096
OUTPUT = 256
SKILL_ID = "review"
SKILL_SOURCE = "skill:" + SKILL_ID
BODY = "S" * 25000
PROVIDER = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "contextTokens": WINDOW,
                "maxOutputTokens": OUTPUT}],
}


def _write(root, relative, text):
    directory = root.joinpath(*relative.split("/"))
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "SKILL.md").write_text(text, encoding="utf-8")


def _knowledge(root, ids=None):
    declared = {"directory": str(root)}
    if ids is not None:
        declared["ids"] = ids
    return declared


class SkillBudgetTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-skill-budget-")
        self.data_dir = Path(self.temp.name) / "data"
        self.skills = Path(self.temp.name) / "skills"
        self.skills.mkdir()
        _write(self.skills, SKILL_ID, BODY)
        self.server = None
        self.protocol = FakeProtocol(text="ok")
        self.decisions = {}

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await self.server.close()
        finally:
            self.temp.cleanup()

    def authorize(self, access):
        if access.get("action") == "read" and access.get("sources"):
            key = tuple(access["sources"])
            if key in self.decisions:
                return self.decisions[key]
        return True

    def make_server(self, channel, protocol=None):
        self.protocol = protocol or FakeProtocol(text="ok")
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            protocol=self.protocol, authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server

    async def reopen(self, channel, protocol=None):
        if self.server is not None:
            await self.server.close()
            self.server = None
        return self.make_server(channel, protocol)

    def create(self, name):
        return self.server.create_session(
            channel=name, session_id=str(uuid4()), principal=PRINCIPAL)

    def journal(self, session, name):
        return self.data_dir / name / (session.session_id + ".jsonl")

    def snapshot_path(self, session, name):
        return self.data_dir / name / (session.session_id + ".skills")

    def records(self, session):
        return session._journal.records

    def requests(self, session):
        return [value for key, value in self.records(session).items()
                if key.startswith("request:") and isinstance(value, dict)]

    def answer(self, session):
        return next(value for value in self.requests(session)
                    if value.get("purpose") == "answer"
                    and "replaces" not in value)

    def attempts(self, session):
        return [value for key, value in self.records(session).items()
                if key.startswith("attempt:")]

    def compactions(self, session):
        return [value for key, value in self.records(session).items()
                if key.startswith("compaction:")]

    def assert_budget_failure(self, result):
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["code"], "context-budget")
        self.assertEqual(self.protocol.calls, 0)
        self.assertEqual(self.protocol.requests, [])

    def assert_saved_projection(self, session, request):
        view = session.context(self._ref(session, request))
        projected = self._projected(session, request)
        self.assertEqual(request["contextBudget"]["estimatedInputTokens"],
                         projected)
        self.assertEqual(view["estimatedInputTokens"], projected)
        self.assertGreaterEqual(
            projected + request["maxOutputTokens"], WINDOW)
        logical = estimate_input_tokens(request)
        self.assertLess(logical + request["maxOutputTokens"], WINDOW)

    def _ref(self, session, request):
        return next(key.removeprefix("request:")
                    for key, value in self.records(session).items()
                    if value is request)

    def _projected(self, session, request):
        body = session.skill_snapshot[SKILL_ID]
        projected = {**request, "messages": [
            *request["messages"],
            {"role": "system", "content": SKILL_SOURCE + "\n" + body}]}
        return estimate_input_tokens(projected)

    def select(self, session, ids):
        """Select skills. Interactive and workflow must name the real branch."""
        view = session.configuration()
        if "branchId" in view:
            session.configure({"knowledge": ids}, branch_id=view["branchId"])
        else:
            session.configure({"knowledge": ids})

    def generation(self):
        return define_generation_channel(
            name="gen", version="1", model="prov/text",
            instructions="Answer.", sampling={"maxOutputTokens": OUTPUT},
            configuration={"knowledge": _knowledge(self.skills, [SKILL_ID])})

    def interactive(self):
        return define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat.", sampling={"maxOutputTokens": OUTPUT},
            configuration={"knowledge": _knowledge(self.skills, [SKILL_ID])})

    def workflow(self, advance):
        return define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {
                "ask": {"model": "prov/text", "instructions": "Ask.",
                        "sampling": {"maxOutputTokens": OUTPUT}}}},
            initial=lambda content: {"question": content}, advance=advance,
            configuration={"knowledge": _knowledge(self.skills, [SKILL_ID])})

    async def test_generation_skill_body_fails_before_send(self):
        self.make_server(self.generation())
        session = self.create("gen")
        self.select(session, [SKILL_ID])
        result = await (await session.submit(
            request_id="one", content="hi")).wait()
        self.assert_budget_failure(result)
        self.assertEqual(self.attempts(session), [])
        self.assert_saved_projection(session, self.answer(session))

    async def test_conversation_without_a_closed_range_does_not_send(self):
        self.make_server(self.interactive())
        session = self.create("chat")
        self.select(session, [SKILL_ID])
        result = await (await session.submit(
            request_id="one", content="hi")).wait()
        self.assert_budget_failure(result)
        self.assertEqual(self.compactions(session), [])
        self.assertEqual(self.attempts(session), [])
        self.assert_saved_projection(session, self.answer(session))

    async def test_closed_range_does_not_send_when_summary_cannot_fit(self):
        protocol = FakeProtocol(text="first")
        self.make_server(self.interactive(), protocol)
        session = self.create("chat")
        self.select(session, [])
        first = await (await session.submit(
            request_id="one", content="remember this")).wait()
        self.assertEqual(first["status"], "completed")
        self.assertEqual(protocol.calls, 1)
        self.select(session, [SKILL_ID])
        second = await (await session.submit(
            request_id="two", content="tail")).wait()
        self.assertEqual(second["status"], "failed")
        self.assertEqual(second["code"], "context-budget")
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(len(protocol.requests), 1)
        self.assertEqual(self.compactions(session), [])
        self.assertEqual(len(self.attempts(session)), 1)

    async def test_direct_workflow_does_not_compact(self):
        async def advance(_state, ctx):
            await ctx.request("ask", "ask", "hi")
            ctx.finish({"done": True})

        self.make_server(self.workflow(advance))
        session = self.create("flow")
        self.select(session, [SKILL_ID])
        result = await (await session.submit(
            request_id="one", content="{}")).wait()
        self.assert_budget_failure(result)
        self.assertEqual(self.compactions(session), [])
        self.assertEqual(self.attempts(session), [])
        self.assert_saved_projection(session, self.answer(session))

    async def test_recovery_keeps_the_snapshot_and_the_saved_estimate(self):
        self.make_server(self.generation())
        session = self.create("gen")
        self.select(session, [SKILL_ID])
        result = await (await session.submit(
            request_id="one", content="hi")).wait()
        self.assertEqual(result["code"], "context-budget")
        frozen = self.answer(session)
        saved = frozen["contextBudget"]["estimatedInputTokens"]
        ref = self._ref(session, frozen)
        session_id = session.session_id
        _write(self.skills, SKILL_ID, "short replacement")
        channel = self.generation()
        session = (await self.reopen(channel)).create_session(
            channel="gen", session_id=session_id, principal=PRINCIPAL)
        self.assertEqual(session.skill_snapshot[SKILL_ID], BODY)
        self.assertEqual(session.context(ref)["estimatedInputTokens"], saved)
        self.assertEqual(self.protocol.calls, 0)

    async def test_recovered_over_budget_request_is_not_sent(self):
        protocol = FakeProtocol(text="ok")
        self.make_server(self.generation(), protocol)

        def hold(_principal, _ref):
            raise ServiceError("authorization-unavailable", 503)

        session = self.create("gen")
        self.select(session, [SKILL_ID])
        session.resolve_credential = hold
        blocked = await (await session.submit(
            request_id="one", content="hi")).wait()
        self.assertEqual(blocked["status"], "blocked")
        self.assertEqual(protocol.calls, 0)
        session_id = session.session_id
        channel = self.generation()
        session = (await self.reopen(channel)).create_session(
            channel="gen", session_id=session_id, principal=PRINCIPAL)
        self.assertTrue(session.recover())
        result = await session._submissions["one"].wait()
        self.assert_budget_failure(result)

    async def test_direct_failure_replay_ignores_a_rebuilt_estimate(self):
        calls = {"n": 0}

        class Once:
            def stream(self, request):
                calls["n"] += 1
                self.request = request
                return self._stream()

            async def _stream(self):
                raise ModelError("model-error")
                yield {"type": "result", "text": "nope", "stop": "stop"}

        async def advance(_state, ctx):
            await ctx.request("ask", "ask", "hi")
            ctx.finish({"done": True})

        protocol = Once()
        _write(self.skills, SKILL_ID, "short")
        self.make_server(self.workflow(advance), protocol)
        session = self.create("flow")
        self.select(session, [SKILL_ID])
        submitted = await session.submit(request_id="one", content="{}")
        original = session._fail_input

        def crash(*_args, **_kwargs):
            asyncio.current_task().cancel()
            raise asyncio.CancelledError

        session._fail_input = crash
        try:
            await submitted._join()
        finally:
            session._fail_input = original
        self.assertEqual(calls["n"], 1)
        snapshot = self.snapshot_path(session, "flow")
        bodies = json.loads(snapshot.read_text(encoding="utf-8"))
        bodies[SKILL_ID] = BODY
        snapshot.write_text(json.dumps(bodies), encoding="utf-8")
        session_id = session.session_id
        channel = self.workflow(advance)
        session = (await self.reopen(channel, protocol)).create_session(
            channel="flow", session_id=session_id, principal=PRINCIPAL)
        self.assertTrue(session.recover())
        result = await (await session.submit(
            request_id="one", content="{}")).wait()
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["code"], "model-error")
        self.assertEqual(calls["n"], 1)
        frozen = self.requests(session)
        self.assertEqual(len(frozen), 1)

    async def test_revoked_skill_is_forbidden_before_the_budget_branch(self):
        self.make_server(self.generation())
        session = self.create("gen")
        self.select(session, [SKILL_ID])

        def revoke(_principal, _ref):
            self.decisions[(SKILL_SOURCE,)] = False
            return "secret"

        session.resolve_credential = revoke
        result = await (await session.submit(
            request_id="one", content="hi")).wait()
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["code"], "forbidden")
        self.assertEqual(self.protocol.calls, 0)
        self.assertEqual(self.attempts(session), [])

    async def test_stop_wins_over_an_over_budget_skill(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def advance(_state, ctx):
            started.set()
            await release.wait()
            await ctx.request("ask", "ask", "hi")
            ctx.finish({"done": True})

        self.make_server(self.workflow(advance))
        session = self.create("flow")
        self.select(session, [SKILL_ID])
        submitted = await session.submit(request_id="one", content="{}")
        await started.wait()
        stopped = await session.cancel()
        release.set()
        result = await submitted.wait()
        self.assertEqual(stopped["status"], "cancelled")
        self.assertEqual(result["status"], "cancelled")
        self.assertEqual(self.protocol.calls, 0)
        self.assertEqual(self.attempts(session), [])
