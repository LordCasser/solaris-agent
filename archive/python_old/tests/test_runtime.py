import asyncio
from contextvars import ContextVar
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (
    ModelError,
    ServiceError,
    create_agent_server,
    define_generation_channel,
    define_interactive_channel,
    define_loop_channel,
    define_tool,
    define_workflow_channel,
)
from solaris_agent.core.context import read_payload


OWNER = {"namespace": "runtime-test", "id": "alice", "scope": "team"}
HASH = "a" * 64
PROVIDER = {
    "id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "test-key"},
    "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 1024}],
}
ROLE = {"model": "model/text", "instructions": "Use supplied evidence.",
        "sampling": {"maxOutputTokens": 256}}


async def within(awaitable):
    return await asyncio.wait_for(awaitable, 2)


class Protocol:
    def __init__(self, stream):
        self._stream = stream

    def stream(self, request):
        return self._stream(request)


def immediate(text="answer", stop="stop", tool_calls=None):
    async def stream(_request):
        yield {"type": "result", "text": text, "stop": stop, **({"toolCalls": tool_calls} if tool_calls is not None else {})}
    return Protocol(stream)


def generation(*, read_output=None, limits=None):
    def parse(value):
        return value
    return define_generation_channel(
        name="generate", version="1", limits=limits or {},
        generate={"model": ROLE["model"], "instructions": "Generate.", "sampling": {"maxOutputTokens": 128}},
        parse_input=parse,
        render_input=lambda value: value["prompt"],
        read_output=read_output or (lambda text, _value: {"text": text}),
    )


def chat(*, limits=None, tools=(), conversation=None):
    return define_interactive_channel(name="chat", version="1", tools=list(tools), limits=limits or {},
                                      conversation=conversation or ROLE)


class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-runtime-")
        self.data_dir = Path(self._temp.name)
        self.servers = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await within(server.close())
        self._temp.cleanup()

    async def open_server(self, *, channels=None, providers=None, protocol=None, authorize=None, tools=(), data_dir=None):
        server = await within(create_agent_server(
            data_dir=data_dir or self.data_dir,
            channels=channels or [generation()],
            providers=providers or [PROVIDER], implementation_hashes={channel.name: HASH for channel in channels or [generation()]},
            authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _owner, _ref: "test-secret",
            protocol=protocol or immediate(), registered_tools=tools,
        ))
        self.servers.append(server)
        return server

    async def create(self, server, channel="generate"):
        return await within(server.create_session(channel=channel, session_id=str(uuid4()), principal=OWNER))

    async def finish(self, receipt):
        return await within(receipt.wait())

    async def test_reasoning_and_body_share_the_visible_output_limit(self):
        async def stream(_request):
            yield {"type": "delta", "kind": "text", "text": "t" * (600 * 1024)}
            yield {"type": "delta", "kind": "reasoning", "text": "r" * (500 * 1024)}
            yield {"type": "result", "text": "t" * (600 * 1024), "stop": "stop"}

        server = await self.open_server(channels=[chat()], protocol=Protocol(stream))
        session = await self.create(server, "chat")
        receipt = await session.submit(branch_id=session._stored.records["current"]["branchId"],
                                       request_id="limited", content="hello")
        result = await self.finish(receipt)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(session._stored.input("limited")["terminal"]["code"], "output-too-large")
        self.assertEqual(session._stored.partials, {})
        self.assertFalse(session._stored.records["request:" + next(
            request["requestRef"] for key, request in session._stored.records.items()
            if key.startswith("request:") and request.get("owner", {}).get("submissionId") == session._stored.input("limited")["submissionId"]
        )].get("result"))

    async def test_custom_protocol_reasoning_delta_falls_back_to_accumulated_blocks(self):
        async def stream(_request):
            yield {"type": "delta", "kind": "reasoning", "text": "check source"}
            yield {"type": "delta", "kind": "text", "text": "answer"}
            yield {"type": "result", "text": "answer", "stop": "stop"}

        server = await self.open_server(channels=[chat()], protocol=Protocol(stream))
        session = await self.create(server, "chat")
        receipt = await session.submit(branch_id=session._stored.records["current"]["branchId"],
                                       request_id="typed", content="hello")
        self.assertEqual((await self.finish(receipt))["status"], "completed")
        request_ref = (await session.activity())["requests"][0]["requestRef"]
        expected = [{"type": "reasoning", "text": "check source"}, {"type": "text", "text": "answer"}]
        self.assertEqual((await session.response(request_ref))["blocks"], expected)
        message = next(item for item in (await session.messages())["items"] if item["role"] == "assistant")
        self.assertEqual(message["blocks"], expected)

    async def test_generation_idempotency_conflict_and_output_validation(self):
        calls = 0

        async def stream(_request):
            nonlocal calls
            calls += 1
            yield {"type": "result", "text": "validated", "stop": "stop"}

        server = await self.open_server(channels=[generation(read_output=lambda _text, _input: (_ for _ in ()).throw(ValueError()))],
                                        protocol=Protocol(stream))
        session = await self.create(server)
        first = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="same", content={"prompt": "one"}))
        result = await self.finish(first)
        self.assertEqual(result, {"status": "failed", "code": "invalid-output"})
        duplicate = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="same", content={"prompt": "different"}))
        self.assertFalse(duplicate.created)
        self.assertEqual((await within(session.find_input("same")))["error"]["code"], "invalid-output")
        self.assertEqual(calls, 1)
        with self.assertRaises(ServiceError) as error:
            await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="new", content={"prompt": "two"}))
        self.assertEqual(error.exception.code, "input-limit")

    async def test_session_configuration_is_private_metadata_and_atomic(self):
        channel = define_generation_channel(
            name="generate", version="1", limits={},
            generate={**ROLE, "sampling": {"maxOutputTokens": 128}},
            parse_input=lambda value: value,
            render_input=lambda value: value["prompt"],
            read_output=lambda text, _value: {"text": text},
            configuration={"conversations": {"generate": {
                "instructions": {"review": {"label": "Review", "value": "private instructions"}},
                "model": ["model/text"],
                "maxOutputTokens": {"min": 1, "max": 1024},
            }}, "limits": {"timeoutMs": {"min": 1000, "max": 120000}}},
        )
        server = await self.open_server(channels=[channel])
        session = await self.create(server)
        before = await within(session.configuration())
        self.assertEqual(before["options"]["conversations"]["generate"]["instructions"], {"review": {"label": "Review"}})
        self.assertNotIn("private instructions", str(before))
        updated = await within(session.configure(values={"conversations": {"generate": {"instructions": "review"}},
                                                        "limits": {"timeoutMs": 5000}}))
        self.assertEqual(updated["values"]["limits"]["timeoutMs"], 5000)
        with self.assertRaises(ServiceError) as error:
            await within(session.configure(values={"conversations": {"missing": {"model": "model/text"}}}))
        self.assertEqual(error.exception.code, "invalid-configuration")
        self.assertEqual((await within(session.configuration()))["values"], updated["values"])
        with self.assertRaises(ServiceError) as error:
            await within(session.configure(values={"knowledge": []}))
        self.assertEqual(error.exception.code, "invalid-configuration")
        self.assertEqual((await within(session.configuration()))["values"], updated["values"])
        with self.assertRaises(ServiceError) as error:
            await within(session.configure(values={
                "conversations": {"generate": {"maxOutputTokens": 64}},
                "limits": [],
            }))
        self.assertEqual(error.exception.code, "invalid-configuration")
        self.assertEqual((await within(session.configuration()))["values"], updated["values"])

    async def test_session_configuration_combines_model_and_output_before_validation(self):
        channel = define_generation_channel(
            name="generate", version="1", limits={},
            generate={**ROLE, "sampling": {"maxOutputTokens": 800}},
            parse_input=lambda value: value,
            render_input=lambda value: value["prompt"],
            read_output=lambda text, _value: {"text": text},
            configuration={"conversations": {"generate": {
                "model": ["model/text", "model/small"],
                "maxOutputTokens": {"min": 1, "max": 1000},
            }}},
        )
        provider = {**PROVIDER, "models": [
            {"id": "text", "contextTokens": 8192, "maxOutputTokens": 1024},
            {"id": "small", "contextTokens": 4096, "maxOutputTokens": 512},
        ]}
        server = await self.open_server(channels=[channel], providers=[provider])
        session = await self.create(server)
        value = await within(session.configure(values={"conversations": {"generate": {
            "model": "model/small", "maxOutputTokens": 400,
        }}}))
        self.assertEqual(value["values"]["conversations"]["generate"], {"model": "model/small", "maxOutputTokens": 400})

    async def test_unconfigured_session_empty_configuration_is_authorized_noop(self):
        server = await self.open_server()
        session = await self.create(server)
        result = await within(session.configure(values={}))
        self.assertEqual(result["options"], {})
        self.assertEqual(result["values"], {})

    async def test_configure_authorization_ignores_retained_tool_sources(self):
        root = self.data_dir / "configure-skills"
        (root / "review").mkdir(parents=True)
        (root / "review" / "SKILL.md").write_text("review material", encoding="utf-8")
        allow_private = True
        configure_sources = []

        async def authorize(access):
            if access["action"] == "configure":
                configure_sources.append(access["sources"])
            return allow_private or not any(source in ("private", "skill:review") for source in access["sources"])

        turns = 0

        async def stream(_request):
            nonlocal turns
            turns += 1
            if turns == 1:
                yield {"type": "result", "text": "", "stop": "tools",
                       "toolCalls": [{"id": "query-1", "name": "query", "arguments": "{}"}]}
            else:
                yield {"type": "result", "text": "answer", "stop": "stop"}

        tool = define_tool(name="query", description="Query private material", parameters={"type": "object"},
                           sources=["private"], execute=lambda *_: {"data": "evidence"})
        channel = define_interactive_channel(
            name="chat", version="1", tools=["query"], conversation=ROLE,
            configuration={
                "knowledge": {"directory": str(root)},
                "conversations": {"main": {"instructions": {"review": {"label": "Review", "value": "private instructions"}}}},
            },
        )
        server = await self.open_server(channels=[channel], tools=[tool], protocol=Protocol(stream), authorize=authorize)
        session = await self.create(server, "chat")
        branch_id = (await within(session.view()))["branch"]["branchId"]
        self.assertEqual(await self.finish(await within(session.submit(branch_id=branch_id, request_id="query", content="query"))),
                         {"status": "completed", "output": "answer"})

        allow_private = False
        with self.assertRaises(ServiceError) as error:
            await within(session.configure(values={"knowledge": ["review"]}, branch_id=branch_id))
        self.assertEqual(error.exception.code, "forbidden")
        await within(session.configure(values={"conversations": {"main": {"instructions": "review"}}}, branch_id=branch_id))
        self.assertEqual(configure_sources[-1], [])

    async def test_configuration_waiter_cannot_commit_after_close(self):
        entered, release = asyncio.Event(), asyncio.Event()

        async def authorize(access):
            if access["action"] == "configure":
                entered.set()
                await release.wait()
            return True

        server = await self.open_server(channels=[generation()], authorize=authorize)
        session = await self.create(server)
        task = asyncio.create_task(session.configure(values={}))
        await within(entered.wait())
        await within(server.close())
        release.set()
        with self.assertRaises(ServiceError) as error:
            await within(task)
        self.assertEqual(error.exception.status, 503)
        self.assertEqual(session._stored.records.get("configuration"), None)

    async def test_submit_reauthorizes_defaults_after_configuration_changes_during_auth(self):
        entered, release = asyncio.Event(), asyncio.Event()
        execute_checks = 0
        authorized_models = []

        async def authorize(access):
            nonlocal execute_checks
            if access["action"] == "execute":
                authorized_models.append(access.get("model"))
                execute_checks += 1
                if execute_checks == 2:
                    entered.set()
                    await release.wait()
            return True

        channel = define_generation_channel(
            name="generate", version="1", limits={},
            generate={**ROLE, "sampling": {"maxOutputTokens": 128}},
            parse_input=lambda value: value,
            render_input=lambda value: value["prompt"],
            read_output=lambda text, _input: {"text": text},
            configuration={"conversations": {"generate": {"model": ["model/text", "model/new"]}}},
        )
        provider = {**PROVIDER, "models": [
            {"id": "text", "contextTokens": 8192, "maxOutputTokens": 1024},
            {"id": "new", "contextTokens": 8192, "maxOutputTokens": 1024},
        ]}
        server = await self.open_server(channels=[channel], providers=[provider], authorize=authorize)
        session = await self.create(server)
        submit_task = asyncio.create_task(session.submit(request_id="raced", content={"prompt": "hello"}))
        await within(entered.wait())
        await within(session.configure(values={"conversations": {"generate": {"model": "model/new"}}}))
        release.set()
        receipt = await within(submit_task)
        self.assertTrue(receipt.created)
        self.assertEqual(session._stored.input("raced")["configurationValues"],
                         {"conversations": {"generate": {"model": "model/new"}}})
        self.assertIn("model/new", authorized_models)

    async def test_submit_rejects_old_authorization_then_retries_latest_selection(self):
        root = self.data_dir / "admission-race-skills"
        (root / "review").mkdir(parents=True)
        (root / "review" / "SKILL.md").write_text("LATEST_SKILL", encoding="utf-8")
        entered, release = asyncio.Event(), asyncio.Event()
        execute_old_checks = 0
        allow_new = True
        payloads = []
        accesses = []

        async def authorize(access):
            nonlocal execute_old_checks
            accesses.append((access["action"], access.get("model"), tuple(access["sources"])))
            if access["action"] == "execute" and access.get("model") == "model/text":
                execute_old_checks += 1
                if execute_old_checks == 1:
                    entered.set()
                    await release.wait()
            if access["action"] == "execute" and access.get("model") == "model/new":
                return allow_new
            return True

        async def stream(request):
            payloads.append(request["payload"])
            yield {"type": "result", "text": "accepted with latest config", "stop": "stop"}

        channel = define_interactive_channel(
            name="chat", version="1", conversation={**ROLE, "model": "model/text"},
            configuration={
                "conversations": {"main": {
                    "model": ["model/text", "model/new"],
                    "maxOutputTokens": {"min": 1, "max": 4000},
                }},
                "knowledge": {"directory": str(root)},
            },
        )
        provider = {**PROVIDER, "models": [
            {"id": "text", "contextTokens": 8192, "maxOutputTokens": 4096},
            {"id": "new", "contextTokens": 8192, "maxOutputTokens": 4096},
        ]}
        server = await self.open_server(channels=[channel], providers=[provider], protocol=Protocol(stream), authorize=authorize)
        session = await self.create(server, "chat")
        branch_id = (await within(session.view()))["branch"]["branchId"]
        pending = asyncio.create_task(session.submit(branch_id=branch_id, request_id="admission-race", content="go"))
        await within(entered.wait())
        await within(session.configure(values={
            "conversations": {"main": {"model": "model/new", "maxOutputTokens": 2000}},
            "knowledge": ["review"],
        }, branch_id=branch_id))
        self.assertEqual(session._stored.configuration_values(), {
            "conversations": {"main": {"model": "model/new", "maxOutputTokens": 2000}},
            "knowledge": ["review"],
        })
        self.assertFalse(payloads)
        allow_new = False
        release.set()
        try:
            await within(pending)
        except ServiceError as error:
            self.assertEqual(error.code, "forbidden")
        else:
            self.fail(f"old selection was accepted: accesses={accesses!r}")
        self.assertIsNone(await within(session.find_input("admission-race")))
        self.assertEqual(payloads, [])

        allow_new = True
        result = await self.finish(await within(session.submit(branch_id=branch_id, request_id="admission-race", content="go")))
        self.assertEqual(result, {"status": "completed", "output": "accepted with latest config"})
        serialized = json.dumps(payloads[0]["messages"], ensure_ascii=False)
        self.assertEqual((payloads[0]["model"], payloads[0]["maxOutputTokens"]), ("new", 2000))
        self.assertIn("LATEST_SKILL", serialized)
        attempts = (await within(session.usage()))["totals"]["attempts"]
        self.assertEqual((len(payloads), attempts), (1, 1))

    async def test_generation_submit_checks_selected_model_without_implicit_default_read(self):
        reject_old = False
        checked_models = []

        async def authorize(access):
            if access["action"] == "read":
                self.assertIn(access.get("model"), (None, "model/new"))
                return True
            if access["action"] == "execute" and access.get("model"):
                checked_models.append(access["model"])
                return not (reject_old and access["model"] == "model/text")
            return True

        payloads = []

        async def stream(request):
            payloads.append(request["payload"])
            yield {"type": "result", "text": "selected model", "stop": "stop"}

        channel = define_generation_channel(
            name="generate", version="1", limits={},
            generate={**ROLE, "sampling": {"maxOutputTokens": 128}},
            parse_input=lambda value: value,
            render_input=lambda value: value["prompt"],
            read_output=lambda text, _input: {"text": text},
            configuration={"conversations": {"generate": {"model": ["model/text", "model/new"]}}},
        )
        provider = {**PROVIDER, "models": [
            {"id": "text", "contextTokens": 8192, "maxOutputTokens": 1024},
            {"id": "new", "contextTokens": 8192, "maxOutputTokens": 1024},
        ]}
        server = await self.open_server(channels=[channel], providers=[provider], protocol=Protocol(stream), authorize=authorize)
        session = await self.create(server)
        await within(session.configure(values={"conversations": {"generate": {"model": "model/new"}}}))
        checked_models.clear()
        reject_old = True
        await within(session.configuration())
        result = await self.finish(await within(session.submit(request_id="selected-model", content={"prompt": "go"})))
        self.assertEqual(result, {"status": "completed", "output": {"text": "selected model"}})
        self.assertEqual(payloads[0]["model"], "new")
        self.assertIn("model/new", checked_models)
        self.assertNotIn("model/text", checked_models)

    async def test_raced_duplicate_request_rechecks_read_authorization(self):
        first_execute_entered = asyncio.Event()
        second_execute_entered, release_second = asyncio.Event(), asyncio.Event()
        allow_read = True
        submit_tag = ContextVar("submit_tag", default=None)

        async def authorize(access):
            if access["action"] == "read":
                return allow_read
            if access["action"] == "execute":
                if submit_tag.get() == "first":
                    first_execute_entered.set()
                    await release_first.wait()
                elif submit_tag.get() == "second":
                    second_execute_entered.set()
                    await release_second.wait()
            return True

        async def submit(tag, content):
            token = submit_tag.set(tag)
            try:
                return await session.submit(branch_id=branch_id, request_id="same", content=content)
            finally:
                submit_tag.reset(token)

        server = await self.open_server(channels=[chat()], authorize=authorize)
        session = await self.create(server, "chat")
        branch_id = (await within(session.view()))["branch"]["branchId"]
        release_first = asyncio.Event()
        first = asyncio.create_task(submit("first", "first"))
        await within(first_execute_entered.wait())
        second = asyncio.create_task(submit("second", "different"))
        await within(second_execute_entered.wait())
        release_first.set()
        await within(first)
        allow_read = False
        release_second.set()
        with self.assertRaises(ServiceError) as error:
            await within(second)
        self.assertEqual(error.exception.code, "forbidden")

    async def test_shared_tool_budget_does_not_block_safe_retry_after_recovery(self):
        entered = asyncio.Event()
        tool_attempts = 0
        model_calls = []

        async def execute(_args, _context):
            nonlocal tool_attempts
            tool_attempts += 1
            if tool_attempts == 1:
                entered.set()
                await asyncio.Future()
            return {"data": "safe replay result"}

        tool = define_tool(name="lookup", description="Lookup", parameters={"type": "object"},
                           replay="safe", execute=execute)

        async def stream(request):
            model_calls.append(request["payload"])
            if len(model_calls) == 1:
                yield {"type": "result", "text": "", "stop": "tools",
                       "toolCalls": [{"id": "lookup-1", "name": "lookup", "arguments": "{}"}]}
            else:
                yield {"type": "result", "text": "recovered", "stop": "stop"}

        channel = define_interactive_channel(
            name="chat", version="1", tools=["lookup"], conversation={**ROLE, "tools": ["lookup"]},
            limits={"maxModelCalls": 8, "maxToolCalls": 8},
            configuration={"limits": {"maxToolCalls": {"min": 1, "max": 8}}},
        )
        server = await self.open_server(channels=[channel], tools=[tool], protocol=Protocol(stream))
        session_id = str(uuid4())
        session = await within(server.create_session(channel="chat", session_id=session_id, principal=OWNER))
        branch_id = (await within(session.view()))["branch"]["branchId"]
        await within(session.configure(values={"limits": {"maxToolCalls": 1}}, branch_id=branch_id))
        receipt = await within(session.submit(branch_id=branch_id, request_id="safe-retry", content="run"))
        await within(entered.wait())
        await within(server.close())

        recovered_server = await self.open_server(channels=[channel], tools=[tool], protocol=Protocol(stream))
        recovered = await within(recovered_server.open_session(channel="chat", session_id=session_id, principal=OWNER))
        await within(recovered.resume())
        self.assertEqual(await self.finish(recovered.submission("safe-retry")), {"status": "completed", "output": "recovered"})
        self.assertEqual(tool_attempts, 2)
        saved_call = next(value for key, value in recovered._stored.records.items() if key.startswith("call:"))
        self.assertEqual(saved_call["attempts"], 2)

    async def test_rewind_restores_configuration_at_safe_point(self):
        requests = []

        async def stream(request):
            requests.append(request["payload"])
            yield {"type": "result", "text": "answer", "stop": "stop"}

        channel = define_interactive_channel(
            name="chat", version="1", conversation=ROLE,
            configuration={"conversations": {"main": {
                "instructions": {"review": {"label": "Review", "value": "PRIVATE_REVIEW"}},
            }}},
        )
        server = await self.open_server(channels=[channel], protocol=Protocol(stream))
        session = await self.create(server, "chat")
        branch_id = (await within(session.view()))["branch"]["branchId"]
        await within(session.configure(values={"conversations": {"main": {"instructions": "review"}}}, branch_id=branch_id))
        await self.finish(await within(session.submit(branch_id=branch_id, request_id="first", content="first")))
        safe = await within(session.safe_points(branch_id=branch_id))
        point = next(item for item in safe["items"] if item.get("requestId") == "first")
        await within(session.configure(values={}, branch_id=branch_id))
        await self.finish(await within(session.submit(branch_id=branch_id, request_id="second", content="second")))
        expected_head = (await within(session.view()))["branch"]
        rewind = await within(session.rewind(operation_id=str(uuid4()), point_id=point["pointId"], expected_head=expected_head))
        self.assertEqual((await within(session.configuration()))["values"], {"conversations": {"main": {"instructions": "review"}}})
        with self.assertRaises(ServiceError) as error:
            await within(session.configure(values={}, branch_id=branch_id))
        self.assertEqual(error.exception.code, "stale-branch")
        await self.finish(await within(session.submit(branch_id=rewind["branch"]["branchId"], request_id="after-rewind", content="third")))
        self.assertIn("PRIVATE_REVIEW", json.dumps(requests[-1]["messages"], ensure_ascii=False))

    async def test_workflow_continuation_retains_seed_skill_authorization(self):
        from solaris_agent import define_workflow_channel

        root = self.data_dir / "continuation-skills"
        skill = root / "review" / "SKILL.md"
        skill.parent.mkdir(parents=True)
        skill.write_text("PRIVATE_SKILL", encoding="utf-8")
        checkpointed, release = asyncio.Event(), asyncio.Event()
        allow_skill = True

        async def authorize(access):
            return allow_skill or not any(source == "skill:review" for source in access["sources"])

        async def advance(checkpoint, context):
            if checkpoint["stage"] == 0:
                await context.save({"stage": 1})
            else:
                checkpointed.set()
                await release.wait()
                await context.finish("done")

        channel = define_workflow_channel(
            name="flow", version="1", configurations={}, initial=lambda _value: {"stage": 0}, advance=advance,
            read_output=lambda text, _value: {"text": text},
            configuration={"knowledge": {"directory": str(root)}},
        )
        server = await self.open_server(channels=[channel], authorize=authorize)
        session = await self.create(server, "flow")
        branch_id = (await within(session.view()))["branch"]["branchId"]
        await within(session.configure(values={"knowledge": ["review"]}, branch_id=branch_id))
        submitted = await within(session.submit(branch_id=branch_id, request_id="seed", content="task"))
        await within(checkpointed.wait())
        points = await within(session.safe_points(branch_id=branch_id))
        point = next(item for item in points["items"] if item["kind"] == "workflow-checkpoint")
        await within(session.cancel(branch_id=branch_id))
        self.assertEqual((await within(submitted.wait()))["status"], "cancelled")
        new_branch = await within(session.rewind(operation_id=str(uuid4()), point_id=point["pointId"],
                                                 expected_head=(await within(session.view()))["branch"]))
        await within(session.configure(values={}, branch_id=new_branch["branch"]["branchId"]))
        allow_skill = False
        with self.assertRaises(ServiceError) as error:
            await within(session.submit(branch_id=new_branch["branch"]["branchId"], request_id="continuation", continuation=True))
        self.assertEqual(error.exception.code, "forbidden")
        release.set()

    async def test_session_configuration_skills_freeze_deep_ids_and_ignore_symlinks(self):
        from solaris_agent import define_generation_channel

        root = self.data_dir / "skills"
        first = root / "a" / "review" / "SKILL.md"
        second = root / "b" / "review" / "SKILL.md"
        first.parent.mkdir(parents=True)
        second.parent.mkdir(parents=True)
        first.write_text("private alpha", encoding="utf-8")
        second.write_text("private beta", encoding="utf-8")
        outside = self.data_dir / "outside"
        outside.mkdir()
        (outside / "SKILL.md").write_text("not discovered", encoding="utf-8")
        (root / "linked").symlink_to(outside, target_is_directory=True)

        channel = define_generation_channel(
            name="generate", version="1", limits={},
            generate={**ROLE, "sampling": {"maxOutputTokens": 128}},
            parse_input=lambda value: value,
            render_input=lambda value: value["prompt"],
            read_output=lambda text, _value: {"text": text},
            configuration={"knowledge": {"directory": str(root)}},
        )
        requests = []

        async def stream(request):
            requests.append(request)
            yield {"type": "result", "text": "answer", "stop": "stop"}

        allow_skill = True

        async def authorize(access):
            return allow_skill or not any(source.startswith("skill:") for source in access["sources"])

        server = await self.open_server(channels=[channel], protocol=Protocol(stream), authorize=authorize)
        session = await self.create(server)
        public = await within(session.configuration())
        self.assertEqual(public["options"]["knowledge"], ["a/review", "b/review"])
        self.assertNotIn(str(root), str(public))
        self.assertNotIn("private alpha", str(public))
        await within(session.configure(values={"knowledge": ["b/review"]}))
        first.write_text("changed after server creation", encoding="utf-8")
        accepted = await within(session.submit(request_id="skill-run", content={"prompt": "do it"}))
        input_record = session._stored.input("skill-run")
        self.assertEqual(input_record["configurationValues"]["knowledge"], ["b/review"])
        await self.finish(accepted)
        messages = requests[0]["payload"]["messages"]
        self.assertTrue(any("Reference material (skill:b/review)" in item["content"] and "private beta" in item["content"] for item in messages))
        self.assertFalse(any("changed after server creation" in item.get("content", "") for item in messages))
        allow_skill = False
        await within(session.configure(values={}))
        self.assertEqual((await within(session.configuration()))["values"], {})

    async def test_frozen_skills_restore_without_directory_and_new_sessions_read_latest(self):
        root = self.data_dir / "lifecycle-skills"
        skill = root / "review" / "SKILL.md"
        skill.parent.mkdir(parents=True)
        skill.write_text("SKILL_VERSION_ONE", encoding="utf-8")
        data_dir = self.data_dir / "lifecycle-data"
        channel = define_interactive_channel(
            name="chat", version="1", conversation=ROLE,
            configuration={"knowledge": {"directory": str(root)}},
        )
        payloads = []

        async def stream(request):
            payloads.append(request["payload"])
            yield {"type": "result", "text": "answer", "stop": "stop"}

        server = await self.open_server(channels=[channel], protocol=Protocol(stream), data_dir=data_dir)
        first_id = str(uuid4())
        first = await within(server.create_session(channel="chat", session_id=first_id, principal=OWNER))
        first_branch = (await within(first.view()))["branch"]["branchId"]
        await within(first.configure(values={"knowledge": ["review"]}, branch_id=first_branch))
        await self.finish(await within(first.submit(branch_id=first_branch, request_id="first", content="first")))
        self.assertIn("SKILL_VERSION_ONE", json.dumps(payloads[-1]["messages"]))

        skill.write_text("SKILL_VERSION_TWO", encoding="utf-8")
        second_id = str(uuid4())
        second = await within(server.create_session(channel="chat", session_id=second_id, principal=OWNER))
        second_branch = (await within(second.view()))["branch"]["branchId"]
        await within(second.configure(values={"knowledge": ["review"]}, branch_id=second_branch))
        await self.finish(await within(second.submit(branch_id=second_branch, request_id="second", content="second")))
        self.assertIn("SKILL_VERSION_TWO", json.dumps(payloads[-1]["messages"]))

        await within(server.close())
        skill.unlink()
        skill.parent.rmdir()
        root.rmdir()
        restored_server = await self.open_server(channels=[channel], protocol=Protocol(stream), data_dir=data_dir)
        restored = await within(restored_server.open_session(channel="chat", session_id=first_id, principal=OWNER))
        self.assertEqual((await within(restored.configuration()))["values"], {"knowledge": ["review"]})
        branch = (await within(restored.view()))["branch"]["branchId"]
        call_count = len(payloads)
        self.assertFalse(restored._stored.ready)
        await within(restored.configure(values={}, branch_id=branch))
        await within(restored.configure(values={"knowledge": ["review"]}, branch_id=branch))
        self.assertEqual(len(payloads), call_count)
        self.assertFalse(restored._stored.ready)
        await within(restored_server.recover())
        self.assertTrue(restored._stored.ready, restored._stored.blocked)
        await self.finish(await within(restored.submit(branch_id=branch, request_id="restored", content="restored")))
        self.assertIn("SKILL_VERSION_ONE", json.dumps(payloads[-1]["messages"]))
        self.assertNotIn("SKILL_VERSION_TWO", json.dumps(payloads[-1]["messages"]))

    async def test_retained_interactive_skill_history_requires_current_read_access(self):
        root = self.data_dir / "retained-skills"
        skill = root / "review" / "SKILL.md"
        skill.parent.mkdir(parents=True)
        skill.write_text("private review context", encoding="utf-8")
        allow_skill = True
        payloads = []

        async def authorize(access):
            return allow_skill or not any(source == "skill:review" for source in access["sources"])

        async def stream(request):
            payloads.append(request["payload"])
            yield {"type": "result", "text": "retained result", "stop": "stop"}

        channel = define_interactive_channel(
            name="chat", version="1", conversation=ROLE,
            configuration={"knowledge": {"directory": str(root)}},
        )
        server = await self.open_server(channels=[channel], protocol=Protocol(stream), authorize=authorize)
        session = await self.create(server, "chat")
        branch_id = (await within(session.view()))["branch"]["branchId"]
        await within(session.configure(values={"knowledge": ["review"]}, branch_id=branch_id))
        first = await within(session.submit(branch_id=branch_id, request_id="with-skill", content="use review"))
        self.assertEqual(await self.finish(first), {"status": "completed", "output": "retained result"})
        self.assertTrue(any("private review context" in message["content"] for message in payloads[0]["messages"]))

        allow_skill = False
        await within(session.configure(values={}, branch_id=branch_id))
        with self.assertRaises(ServiceError) as error:
            await within(session.submit(branch_id=branch_id, request_id="without-skill", content="continue"))
        self.assertEqual(error.exception.code, "forbidden")
        self.assertEqual(len(payloads), 1)

    async def test_workflow_active_request_uses_its_frozen_model_selection(self):
        provider = {**PROVIDER, "models": [
            {"id": "text", "contextTokens": 8192, "maxOutputTokens": 1024},
            {"id": "new", "contextTokens": 8192, "maxOutputTokens": 1024},
        ]}
        requests, authorized_models = [], []

        async def authorize(access):
            if "model" in access:
                authorized_models.append(access["model"])
            return True

        async def stream(request):
            requests.append((request["provider"]["id"], request["payload"]["model"]))
            yield {"type": "result", "text": "workflow answer", "stop": "stop"}

        async def advance(_checkpoint, context):
            result = await context.request("task", "task", "do work")
            if result["status"] == "completed":
                await context.finish(result["text"])

        channel = define_workflow_channel(
            name="flow", version="1", configurations={"task": {**ROLE, "model": "model/text"}},
            initial=lambda _value: {}, advance=advance, read_output=lambda text, _value: {"text": text},
            configuration={"conversations": {"task": {"model": ["model/text", "model/new"]}}},
        )
        server = await self.open_server(channels=[channel], providers=[provider], protocol=Protocol(stream), authorize=authorize)
        session = await self.create(server, "flow")
        branch_id = (await within(session.view()))["branch"]["branchId"]
        await within(session.configure(values={"conversations": {"task": {"model": "model/new"}}}, branch_id=branch_id))
        result = await self.finish(await within(session.submit(branch_id=branch_id, request_id="workflow-model", content="task")))
        self.assertEqual(result, {"status": "completed", "output": {"text": "workflow answer"}})
        self.assertTrue(requests and all(provider_id == "model" and wire_model == "new" for provider_id, wire_model in requests))
        self.assertIn("model/new", authorized_models)

    async def test_close_reopen_requires_explicit_recovery_and_reuses_frozen_request(self):
        started = asyncio.Event()

        async def stalled(request):
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                raise
            yield {"type": "result", "text": request["payload"]["messages"][-1]["content"], "stop": "stop"}

        channel = generation()
        server = await self.open_server(channels=[channel], protocol=Protocol(stalled))
        session = await self.create(server)
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="recover", content={"prompt": "frozen prompt"}))
        await within(started.wait())
        await within(server.close())
        reopened_protocol = immediate("recovered")
        reopened = await self.open_server(channels=[generation()], protocol=reopened_protocol)
        handle = await within(reopened.open_session(channel="generate", session_id=session.session_id, principal=OWNER))
        self.assertEqual((await within(handle.find_input("recover")))["status"], "blocked")
        await within(handle.resume())
        self.assertEqual(await self.finish(handle.submission("recover")), {"status": "completed", "output": {"text": "recovered"}})

    async def test_late_generation_result_after_cancel_is_ignored(self):
        started, release = asyncio.Event(), asyncio.Event()

        async def ignoring_cancel(_request):
            started.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                await release.wait()
            yield {"type": "result", "text": "late", "stop": "stop"}

        server = await self.open_server(protocol=Protocol(ignoring_cancel))
        session = await self.create(server)
        receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="cancel", content={"prompt": "work"}))
        await within(started.wait())
        aborting = asyncio.create_task(session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), ))
        stored = server._sessions[("generate", session.session_id)]
        await within(stored.signal.wait())
        release.set()
        self.assertEqual((await within(aborting))["status"], "cancelled")
        self.assertEqual(await self.finish(receipt), {"status": "cancelled", "code": "cancelled"})
        self.assertEqual((await within(session.find_input("cancel")))["error"]["code"], "cancelled")

    async def test_unknown_authorization_blocks_until_explicit_resume(self):
        authorization = {"value": True}
        started, release = asyncio.Event(), asyncio.Event()
        calls = 0

        async def stream(_request):
            nonlocal calls
            calls += 1
            started.set()
            await release.wait()
            yield {"type": "result", "text": "saved", "stop": "stop"}

        server = await self.open_server(authorize=lambda access: authorization["value"] if access["action"] == "execute" else True,
                                        protocol=Protocol(stream))
        session = await self.create(server)
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="blocked", content={"prompt": "task"}))
        await within(started.wait())
        authorization["value"] = "unknown"
        release.set()
        for _ in range(100):
            view = await within(session.find_input("blocked"))
            if view["status"] == "blocked":
                break
            await within(asyncio.sleep(0.01))
        self.assertEqual(view["status"], "blocked")
        authorization["value"] = True
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="blocked", content={"prompt": "changed"}))
        self.assertEqual(calls, 1)
        await within(session.resume())
        self.assertEqual(await self.finish(session.submission("blocked")), {"status": "completed", "output": {"text": "saved"}})
        self.assertEqual(calls, 1)

    async def test_workflow_tool_pairing_checkpoint_and_recovery(self):
        evidence_started, checkpoint_saved = asyncio.Event(), asyncio.Event()
        gate = asyncio.Event()
        tool_calls = 0
        model_calls = []

        tool = define_tool(name="lookup", description="Look up evidence.",
                           parameters={"type": "object", "properties": {"key": {"type": "string"}}, "required": ["key"]},
                           replay="safe", sources=["records"], execute=lambda _args, _context: {"data": {"finding": "observed"}})

        async def advance(checkpoint, context):
            if checkpoint["phase"] == 0:
                result = await context.investigate("evidence", "analyst", context.input["prompt"])
                if result["status"] == "completed":
                    await context.save({"phase": 1, "evidence": result["candidate"]["value"]["report"]})
                    checkpoint_saved.set()
                    await gate.wait()
            else:
                result = await context.request("report", "reporter", checkpoint["evidence"])
                if result["status"] == "completed":
                    await context.finish(result["text"])

        workflow = define_workflow_channel(
            name="workflow", version="1", tools=["lookup"],
            configurations={"analyst": {**ROLE, "tools": ["lookup"], "end": {"type": "object", "properties": {"report": {"type": "string"}}, "required": ["report"]}}, "reporter": ROLE},
            initial=lambda _value: {"phase": 0}, progress=lambda cp: {"phase": cp["phase"]},
            parse_input=lambda value: value,
            advance=advance, read_output=lambda text, _input: {"report": text},
        )

        async def stream(request):
            nonlocal tool_calls
            model_calls.append(request)
            payload = request["payload"]
            if payload.get("tools"):
                if any(message["role"] == "tool" for message in payload["messages"]):
                    yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": "end-call", "name": "end", "arguments": '{"report":"finding confirmed"}'}]}
                else:
                    tool_calls += 1
                    evidence_started.set()
                    yield {"type": "result", "text": "", "stop": "tools",
                           "toolCalls": [{"id": "provider-call", "name": "lookup", "arguments": '{"key":"x"}'}]}
            else:
                yield {"type": "result", "text": "final report", "stop": "stop"}

        server = await self.open_server(channels=[workflow], tools=[tool], protocol=Protocol(stream))
        session = await self.create(server, "workflow")
        receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="run", content={"prompt": "investigate this"}))
        await within(evidence_started.wait())
        await within(checkpoint_saved.wait())
        await within(server.close())
        gate.set()

        reopened = await self.open_server(channels=[workflow], tools=[tool], protocol=Protocol(stream))
        handle = await within(reopened.open_session(channel="workflow", session_id=session.session_id, principal=OWNER))
        await within(reopened.recover())
        self.assertEqual(await self.finish(handle.submission("run")), {"status": "completed", "output": {"report": "final report"}})
        self.assertEqual(tool_calls, 1)
        self.assertTrue(any(request["payload"].get("tools") for request in model_calls))
        stored = reopened._sessions[("workflow", session.session_id)]
        conversation = next(value for key, value in stored.records.items() if key.startswith("conversation:"))
        from solaris_agent.core.context import read_history
        history = read_history(stored.records, {"id": conversation["id"], "count": conversation["messageCount"], "ref": conversation["historyRef"]})
        assistant = next(message for message in history if message.get("toolCalls"))
        tool_message = next(message for message in history if message["role"] == "tool")
        self.assertEqual(assistant["toolCalls"][0]["id"], "provider-call")
        self.assertEqual(tool_message["callId"], "provider-call")
        self.assertEqual(conversation["messageCount"], len(history))

    async def test_interactive_queue_fixed_message_page_and_old_turn_cancel_is_scoped(self):
        first_started, release_first, second_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
        calls = 0

        async def stream(_request):
            nonlocal calls
            calls += 1
            if calls == 1:
                first_started.set()
                await release_first.wait()
                yield {"type": "result", "text": "first answer", "stop": "stop"}
            else:
                second_started.set()
                await asyncio.Event().wait()
                yield {"type": "result", "text": "second answer", "stop": "stop"}

        server = await self.open_server(channels=[chat(limits={"maxQueuedInputs": 2})], protocol=Protocol(stream))
        session = await self.create(server, "chat")
        first = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="one", content="first question"))
        await within(first_started.wait())
        before = await within(session.messages(limit=1))
        second = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="two", content="second question"))
        self.assertEqual(second.input["delivery"], "queued")
        release_first.set()
        await within(second_started.wait())
        old_page = await within(session.messages(until_commit=before["untilCommit"], limit=10))
        self.assertEqual([item["content"] for item in old_page["items"]], [item["content"] for item in before["items"]])
        old_turn = first.input["turnId"]
        self.assertEqual((await within(session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), turn_id=old_turn)))["status"], "completed")
        self.assertEqual((await within(session.find_input("two")))["status"], "working")
        self.assertEqual(calls, 2)
        await within(session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), ))

    async def test_loop_runs_on_interval_and_stop_prevents_later_ticks(self):
        interval = 40
        rounds = 0
        next_round = asyncio.Event()

        async def advance(_checkpoint, context):
            nonlocal rounds
            rounds += 1
            if rounds == 2:
                next_round.set()
            await context.finish("done")

        loop = define_loop_channel(name="ticker", version="1", interval_ms=interval,
                                   configurations={}, initial=lambda value: value, advance=advance,
                                   read_output=lambda text, _value: {"text": text})
        server = await self.open_server(channels=[loop])
        session = await self.create(server, "ticker")
        first = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="start", content="fixed"))
        self.assertEqual((await self.finish(first))["status"], "completed")
        await within(next_round.wait())
        self.assertEqual((await within(session.view()))["loop"]["status"], "working")
        self.assertEqual((await within(session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), )))["status"], "stopped")
        stopped_count = len((await within(session.list_inputs()))["items"])
        await within(asyncio.sleep(interval / 1000 * 2))
        self.assertEqual(len((await within(session.list_inputs()))["items"]), stopped_count)
        self.assertEqual((await within(session.view()))["loop"]["status"], "stopped")

    async def test_compaction_preserves_original_question_and_rejects_bad_candidate(self):
        compact_provider = {**PROVIDER, "models": [{"id": "text", "contextTokens": 2000, "maxOutputTokens": 256}]}
        channel = define_interactive_channel(
            name="compact", version="1", conversation={**ROLE, "context": {"headroomTokens": 0, "keepRecentTokens": 300}},
            limits={"timeoutMs": 10000},
        )
        invalid = "任务与约束\n只保留范围。\n事实与证据\n历史事实。\n已完成动作\n已完成查询。\n未决问题\n无记录。\n工作位置\n历史位置。"
        summary_requests = []
        regular_requests = []

        async def stream(request):
            messages = request["payload"]["messages"]
            if messages[0]["content"].startswith("Summarize only"):
                summary_requests.append(request)
                yield {"type": "result", "text": invalid, "stop": "stop"}
            else:
                regular_requests.append(request)
                yield {"type": "result", "text": "answer " + "x" * 100, "stop": "stop"}

        server = await self.open_server(channels=[channel], providers=[compact_provider], protocol=Protocol(stream))
        session = await self.create(server, "compact")
        for index in range(4):
            receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id=f"q{index}", content=f"question {index}; preserve this exact text"))
            self.assertEqual((await self.finish(receipt))["status"], "completed")
        trigger = "question with an exact retained constraint " + "z" * 5000
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="trigger", content=trigger))
        result = await self.finish(session.submission("trigger"))
        self.assertEqual(result, {"status": "failed", "code": "context-budget"})
        self.assertEqual(len(summary_requests), 1)
        records = server._sessions[("compact", session.session_id)].records
        span = next(value for key, value in records.items() if key.startswith("compaction:"))
        self.assertNotIn("replacement", span)
        source = records["request:" + span["source"]]
        frozen = read_payload(records, source["payload"])["messages"]
        self.assertTrue(any(message["content"] == trigger for message in frozen))
        self.assertTrue(any(message["content"] == "question 0; preserve this exact text" for message in frozen))


if __name__ == "__main__":
    unittest.main()
