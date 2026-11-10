import asyncio
import tempfile
from pathlib import Path
from uuid import uuid4

from solaris_agent import create_agent_server, define_generation_channel, define_interactive_channel, define_loop_channel


OWNER = {"namespace": "lifecycle-audit", "id": "owner", "scope": "team"}
HASH = "d" * 64
PROVIDER = {
    "id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "test-key"},
    "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 1024}],
}
ROLE = {"model": "model/text", "instructions": "Answer.",
        "sampling": {"maxOutputTokens": 128}}


async def within(awaitable):
    return await asyncio.wait_for(awaitable, 3)


class Protocol:
    def __init__(self, stream):
        self._stream = stream

    def stream(self, request):
        return self._stream(request)


def generation():
    return define_generation_channel(
        name="generate", version="1",
        generate={"model": ROLE["model"], "instructions": "Generate", "sampling": {"maxOutputTokens": 128}},
        parse_input=lambda value: value,
        render_input=lambda value: value["prompt"],
        read_output=lambda text, _value: text,
    )


def interactive():
    return define_interactive_channel(
        name="interactive", version="1", conversation=ROLE, limits={"maxQueuedInputs": 2},
    )


async def make_server(path, *, channels=None, protocol=None, authorize=None):
    return await create_agent_server(
        data_dir=path, channels=channels or [generation()], providers=[PROVIDER],
        implementation_hashes={channel.name: HASH for channel in channels or [generation()]}, authorize=authorize or (lambda _access: True),
        resolve_credential=lambda _owner, _reference: "secret", protocol=protocol,
    )


def test_new_explicit_resume_rechecks_authorization_and_old_completion_keeps_new_handle():
    async def scenario():
        with tempfile.TemporaryDirectory(prefix="solaris-lifecycle-resume-") as directory:
            data_dir = Path(directory)
            entered = {1: asyncio.Event(), 2: asyncio.Event(), 3: asyncio.Event()}
            release_old, release_third = asyncio.Event(), asyncio.Event()
            checks = 0
            armed = False

            async def authorize(access):
                nonlocal checks
                if armed and access["action"] == "execute":
                    checks += 1
                    current = checks
                    if current in entered:
                        entered[current].set()
                    if current == 1:
                        await release_old.wait()
                    elif current == 3:
                        await release_third.wait()
                return True

            server = await within(make_server(data_dir, authorize=authorize))
            session = await within(server.create_session(channel="generate", session_id=str(uuid4()), principal=OWNER))
            await within(session.close())
            armed = True

            old = asyncio.create_task(session.resume())
            await within(entered[1].wait())
            await within(session.close())

            fresh = asyncio.create_task(session.resume())
            await within(entered[2].wait())
            await within(fresh)
            stored = session._stored
            assert stored.ready

            await within(session.close())
            newer = asyncio.create_task(session.resume())
            await within(entered[3].wait())
            new_resume_handle = stored.resuming
            assert new_resume_handle is not None and not new_resume_handle.done()

            release_old.set()
            await within(old)
            assert not stored.ready
            assert stored.resuming is new_resume_handle

            joined = asyncio.create_task(session.resume())
            await asyncio.sleep(0)
            assert checks == 3
            release_third.set()
            await within(asyncio.gather(newer, joined))
            assert stored.ready
            await within(server.close())

    asyncio.run(scenario())


def test_late_loop_timer_authorization_after_abort_cannot_admit_or_reschedule():
    async def scenario():
        with tempfile.TemporaryDirectory(prefix="solaris-lifecycle-loop-") as directory:
            gate, entered = asyncio.Event(), asyncio.Event()
            block_timer = False
            rounds = 0

            async def authorize(access):
                if block_timer and access["action"] == "execute":
                    entered.set()
                    await gate.wait()
                return True

            async def advance(_checkpoint, context):
                nonlocal rounds
                rounds += 1
                await context.finish("done")

            channel = define_loop_channel(
                name="ticker", version="1", interval_ms=25, configurations={},
                initial=lambda value: value, advance=advance, read_output=lambda text, _value: text,
            )
            server = await within(make_server(Path(directory), channels=[channel], authorize=authorize))
            session = await within(server.create_session(channel="ticker", session_id=str(uuid4()), principal=OWNER))
            first = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="first", content="fixed input"))
            assert await within(first.wait()) == {"status": "completed", "output": "done"}

            block_timer = True
            await within(entered.wait())
            assert (await within(session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), )))["status"] == "stopped"
            gate.set()
            await asyncio.sleep(0.08)

            inputs = (await within(session.list_inputs()))["items"]
            assert [item["requestId"] for item in inputs] == ["first"]
            assert rounds == 1
            assert (await within(session.view()))["loop"]["status"] == "stopped"
            assert session._stored.timer is None
            await within(server.close())

    asyncio.run(scenario())


def test_queued_input_cancelled_during_recovery_is_not_started_after_resume_auth_returns():
    async def scenario():
        with tempfile.TemporaryDirectory(prefix="solaris-lifecycle-queue-") as directory:
            data_dir = Path(directory)
            first_started, first_release = asyncio.Event(), asyncio.Event()
            resume_entered, resume_release = asyncio.Event(), asyncio.Event()
            block_resume = False
            model_calls = 0

            async def first_stream(_request):
                nonlocal model_calls
                model_calls += 1
                first_started.set()
                await first_release.wait()
                yield {"type": "result", "text": "first", "stop": "stop"}

            async def authorize(access):
                if block_resume and access["action"] == "execute":
                    resume_entered.set()
                    await resume_release.wait()
                return True

            server = await within(make_server(data_dir, channels=[interactive()], authorize=authorize,
                                              protocol=Protocol(first_stream)))
            session = await within(server.create_session(channel="interactive", session_id=str(uuid4()), principal=OWNER))
            await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="active", content="first question"))
            await within(first_started.wait())
            queued = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="queued", content="must stay discarded"))
            accepted_deadline = queued.input["deadlineAt"]
            await within(server.close())

            async def recovered_stream(_request):
                nonlocal model_calls
                model_calls += 1
                yield {"type": "result", "text": "must not run", "stop": "stop"}

            block_resume = True
            reopened = await within(make_server(data_dir, channels=[interactive()], authorize=authorize,
                                                protocol=Protocol(recovered_stream)))
            handle = await within(reopened.open_session(channel="interactive", session_id=session.session_id, principal=OWNER))
            resume = asyncio.create_task(handle.resume())
            await within(resume_entered.wait())

            assert (await within(handle.cancel(branch_id=handle._stored.records.get("current", {}).get("branchId"), )))["status"] == "cancelled"
            queued_result = await within(handle.submission("queued").wait())
            assert queued_result == {"status": "discarded", "code": "cancelled"}
            resume_release.set()
            await within(resume)

            stored = handle._stored
            assert stored.input("queued")["requestId"] == "queued"
            assert stored.input("queued")["deadlineAt"] == accepted_deadline
            assert stored.input("queued")["delivery"] == "discarded"
            assert stored.input("queued")["terminal"] == {"status": "discarded", "code": "cancelled"}
            assert model_calls == 1
            assert not any(key.startswith("message:") and message.get("content") == "must stay discarded"
                            for key, message in stored.records.items())
            first_release.set()
            await within(reopened.close())

    asyncio.run(scenario())
