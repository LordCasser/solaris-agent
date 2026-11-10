import asyncio
import tempfile
from pathlib import Path
from uuid import uuid4

from solaris_agent import ModelError, ServiceError, create_agent_server, define_interactive_channel, define_workflow_channel


OWNER = {"namespace": "workflow-audit", "id": "owner", "scope": "team"}
HASH = "e" * 64
PROVIDER = {
    "id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "test-key"},
    "models": [{"id": "text", "contextTokens": 5000, "maxOutputTokens": 1024}],
}
ROLE = {"model": "model/text", "instructions": "Use supplied history.",
        "sampling": {"maxOutputTokens": 128}, "context": {"headroomTokens": 0, "keepRecentTokens": 500}}
LONG_ANSWER = "historical answer " + "x" * 3500
SUMMARY = "任务与约束\n保留原范围。\n事实与证据\n历史事实。\n已完成动作\n已完成查询。\n未决问题\n无记录\n当时的工作位置\n历史建议，不构成授权。"


async def within(awaitable):
    return await asyncio.wait_for(awaitable, 3)


class Protocol:
    def __init__(self, stream):
        self._stream = stream

    def stream(self, request):
        return self._stream(request)


def is_summary(request):
    return request["payload"]["messages"][0]["content"].startswith("Summarize only")


async def open_server(path, *, channels, protocol):
    return await create_agent_server(
        data_dir=path, channels=channels, providers=[PROVIDER], implementation_hashes={channel.name: HASH for channel in channels},
        authorize=lambda _access: True, resolve_credential=lambda _owner, _ref: "secret", protocol=protocol,
    )


def test_finish_makes_workflow_context_stale_before_later_request_can_create_records():
    async def scenario():
        with tempfile.TemporaryDirectory(prefix="solaris-workflow-finish-") as directory:
            stale_codes = []

            async def advance(_checkpoint, context):
                await context.finish("finished candidate")
                try:
                    await context.request("late-request", "writer", "must not be dispatched")
                except ServiceError as error:
                    stale_codes.append(error.code)

            channel = define_workflow_channel(
                name="finish-audit", version="1", configurations={"writer": ROLE}, initial=lambda _input: {},
                advance=advance, read_output=lambda text, _input: text,
            )

            async def stream(_request):
                raise AssertionError("stale request must not reach the model")
                yield

            server = await within(open_server(Path(directory), channels=[channel], protocol=Protocol(stream)))
            session = await within(server.create_session(channel="finish-audit", session_id=str(uuid4()), principal=OWNER))
            receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="finished", content="task"))
            assert await within(receipt.wait()) == {"status": "completed", "output": "finished candidate"}
            records = session._stored.records
            assert stale_codes == ["stale-invocation"]
            assert not any(key.startswith("request:w:") or key.startswith("conversation:") for key in records)
            workflow = next(value for key, value in records.items() if key.startswith("workflow:"))
            assert workflow["candidate"] == "finished candidate"
            assert "active" not in workflow
            await within(server.close())

    asyncio.run(scenario())


def test_nonretryable_or_exhausted_summary_attempts_end_as_context_budget():
    async def scenario():
        for failure, expected_summary_calls in (("model-auth", 1), ("transport", 2)):
            with tempfile.TemporaryDirectory(prefix="solaris-workflow-summary-") as directory:
                active = False
                answer_calls = 0
                summary_calls = 0

                async def stream(request):
                    nonlocal answer_calls, summary_calls
                    if is_summary(request):
                        summary_calls += 1
                        raise ModelError(failure, failure == "transport")
                    if active:
                        answer_calls += 1
                        if answer_calls == 1:
                            raise ModelError("context-overflow")
                    yield {"type": "result", "text": LONG_ANSWER, "stop": "stop"}

                channel = define_interactive_channel(
                    name="chat", version="1", conversation=ROLE, limits={"timeoutMs": 15000},
                )
                server = await within(open_server(Path(directory), channels=[channel], protocol=Protocol(stream)))
                session = await within(server.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER))
                for index in range(2):
                    result = await within((await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id=f"seed-{index}", content=f"history {index}"))).wait())
                    assert result["status"] == "completed"
                active = True
                receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="trigger", content="trigger compaction"))
                assert await within(receipt.wait()) == {"status": "failed", "code": "context-budget"}
                assert summary_calls == expected_summary_calls
                assert answer_calls == 1
                span = next(value for key, value in session._stored.records.items() if key.startswith("compaction:"))
                assert "replacement" not in span
                await within(server.close())

    asyncio.run(scenario())
