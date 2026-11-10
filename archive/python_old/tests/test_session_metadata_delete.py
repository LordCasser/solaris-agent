import asyncio
from functools import wraps
import threading
from uuid import uuid4
from unittest.mock import patch

import pytest

from solaris_agent import (ServiceError, create_agent_server, define_generation_channel,
                           define_interactive_channel, define_loop_channel)

OWNER = {"namespace": "session-management", "id": "owner", "scope": "test"}
OTHER = {"namespace": "session-management", "id": "other", "scope": "test"}
HASH = "a" * 64
PROVIDER = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 4096, "maxOutputTokens": 512}]}
ROLE = {"model": "model/text", "instructions": "Answer", "sampling": {"maxOutputTokens": 100}}


def run_async(function):
    @wraps(function)
    def wrapped(*args, **kwargs):
        asyncio.run(function(*args, **kwargs))
    return wrapped


def interactive():
    return define_interactive_channel(name="chat", version="1", conversation=ROLE)


def loop_channel():
    async def advance(checkpoint, context):
        await context.finish("done")

    return define_loop_channel(name="ticker", version="1", interval_ms=60_000,
                               configurations={"main": ROLE}, initial=lambda _: {}, advance=advance,
                               read_output=lambda text, _: text)


class ImmediateProtocol:
    def __init__(self):
        self.calls = 0

    async def stream(self, _request):
        self.calls += 1
        yield {"type": "result", "text": "done", "stop": "stop"}


class HeldProtocol:
    def __init__(self):
        self.entered, self.release = asyncio.Event(), asyncio.Event()
        self.calls = 0

    async def stream(self, _request):
        self.calls += 1
        self.entered.set()
        await self.release.wait()
        yield {"type": "result", "text": "done", "stop": "stop"}


async def open_server(path, *, channels=None, protocol=None, authorize=None, implementation_hash=HASH):
    channels = channels or [interactive()]
    return await create_agent_server(
        data_dir=path, channels=channels, providers=[PROVIDER],
        implementation_hashes={channel.name: implementation_hash for channel in channels},
        authorize=authorize or (lambda _access: True),
        resolve_credential=lambda *_: "key", protocol=protocol or ImmediateProtocol(),
    )


async def assert_error(awaitable, code, status=None):
    with pytest.raises(ServiceError) as raised:
        await awaitable
    assert raised.value.code == code
    if status is not None:
        assert raised.value.status == status


@run_async
async def test_metadata_is_atomic_immutable_json_and_scoped_by_session(tmp_path):
    core = await open_server(tmp_path)
    try:
        first = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER,
                                          metadata={"businessId": "same", "nested": [None, {"label": "雪"}]})
        first_view = await first.view()
        assert first_view["metadata"] == {"businessId": "same", "nested": [None, {"label": "雪"}]}
        first_view["metadata"]["nested"].append("mutated")
        assert (await first.view())["metadata"]["nested"] == [None, {"label": "雪"}]

        retry = await core.create_session(channel="chat", session_id=first.session_id, principal=OWNER,
                                          metadata={"businessId": "different"})
        assert not retry.created
        assert (await retry.view())["metadata"] == {"businessId": "same", "nested": [None, {"label": "雪"}]}

        other = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER,
                                          metadata={"businessId": "same"})
        assert (await other.view())["metadata"] == {"businessId": "same"}
        omitted = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        assert "metadata" not in await omitted.view()
        with pytest.raises(ServiceError) as invalid:
            await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER, metadata=[])
        assert invalid.value.code == "invalid-metadata"

        page = await core.list_sessions(channel="chat", principal=OWNER)
        visible = {item["sessionId"]: item for item in page["items"]}
        assert visible[first.session_id]["metadata"]["businessId"] == "same"
        assert visible[other.session_id]["metadata"]["businessId"] == "same"
        assert "metadata" not in visible[omitted.session_id]
        assert (await core.list_sessions(channel="chat", principal=OTHER))["items"] == []
        await assert_error(core.open_session(channel="chat", session_id=first.session_id, principal=OTHER), "forbidden", 403)
    finally:
        await core.close()


@run_async
async def test_metadata_cold_read_does_not_resume_pending_work(tmp_path):
    protocol = HeldProtocol()
    core = await open_server(tmp_path, protocol=protocol)
    session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER,
                                        metadata={"businessId": "cold"})
    branch_id = (await session.view())["branch"]["branchId"]
    receipt = await session.submit(branch_id=branch_id, request_id="pending", content="hold")
    await asyncio.wait_for(protocol.entered.wait(), 2)
    await core.close()

    reopened = await open_server(tmp_path, protocol=ImmediateProtocol())
    try:
        cold = await reopened.open_session(channel="chat", session_id=session.session_id, principal=OWNER)
        assert (await cold.view())["metadata"] == {"businessId": "cold"}
        assert protocol.calls == 1
        await assert_error(reopened.delete_session(channel="chat", session_id=session.session_id, principal=OWNER),
                           "session-busy", 409)
        assert protocol.calls == 1
    finally:
        await reopened.close()
        protocol.release.set()
        del receipt


@run_async
async def test_delete_uses_current_delete_permission_without_historical_read_permission(tmp_path):
    allow_history = True

    async def authorize(access):
        if access["action"] == "delete":
            return True
        return allow_history or not access["sources"]

    channel = define_interactive_channel(
        name="chat", version="1", knowledge=[{"source": "private", "text": "secret"}],
        conversation=ROLE,
    )
    core = await open_server(tmp_path, channels=[channel], authorize=authorize)
    session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
    try:
        allow_history = False
        await assert_error(session.view(), "forbidden", 403)
        await core.delete_session(channel="chat", session_id=session.session_id, principal=OWNER)
        await assert_error(core.open_session(channel="chat", session_id=session.session_id, principal=OWNER),
                           "session-not-found", 404)
    finally:
        await core.close()


@run_async
async def test_delete_and_recreate_make_old_handles_permanently_stale(tmp_path):
    core = await open_server(tmp_path)
    old = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER,
                                    metadata={"generation": "A"})
    observer = old.watch()
    assert (await anext(observer))["type"] == "snapshot"
    try:
        await core.delete_session(channel="chat", session_id=old.session_id, principal=OWNER)
        await assert_error(old.view(), "session-closed", 503)
        with pytest.raises(ServiceError) as ended:
            await anext(observer)
        assert ended.value.code == "session-closed"
        fresh = await core.create_session(channel="chat", session_id=old.session_id, principal=OWNER,
                                          metadata={"generation": "B"})
        assert fresh.created and (await fresh.view())["metadata"] == {"generation": "B"}
        await assert_error(old.submit(request_id="stale", content="must not write"), "session-closed", 503)
        assert await fresh.find_input("stale") is None
    finally:
        await observer.aclose()
        await core.close()


@run_async
async def test_delete_refuses_active_and_queued_inputs_then_allows_after_completion(tmp_path):
    protocol = HeldProtocol()
    core = await open_server(tmp_path, protocol=protocol)
    session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
    branch_id = (await session.view())["branch"]["branchId"]
    first = await session.submit(branch_id=branch_id, request_id="first", content="hold")
    await asyncio.wait_for(protocol.entered.wait(), 2)
    second = await session.submit(branch_id=branch_id, request_id="queued", content="wait")
    assert (await session.find_input("queued"))["delivery"] == "queued"
    await assert_error(core.delete_session(channel="chat", session_id=session.session_id, principal=OWNER),
                       "session-busy", 409)
    protocol.release.set()
    assert (await first.wait())["status"] == "completed"
    assert (await second.wait())["status"] == "completed"
    await core.delete_session(channel="chat", session_id=session.session_id, principal=OWNER)
    await core.close()


@run_async
async def test_waiting_loop_is_busy_until_explicitly_stopped(tmp_path):
    core = await open_server(tmp_path, channels=[loop_channel()])
    session = await core.create_session(channel="ticker", session_id=str(uuid4()), principal=OWNER)
    receipt = await session.submit(request_id="first", content="start")
    assert (await receipt.wait())["status"] == "completed"
    await assert_error(core.delete_session(channel="ticker", session_id=session.session_id, principal=OWNER),
                       "session-busy", 409)
    await session.cancel()
    await core.delete_session(channel="ticker", session_id=session.session_id, principal=OWNER)
    await core.close()


@run_async
async def test_old_delete_authorization_cannot_delete_recreated_session(tmp_path):
    first_delete_waiting, release_first_delete = asyncio.Event(), asyncio.Event()
    delete_checks = 0

    async def authorize(access):
        nonlocal delete_checks
        if access["action"] == "delete":
            delete_checks += 1
            if delete_checks == 1:
                first_delete_waiting.set()
                await release_first_delete.wait()
        return True

    core = await open_server(tmp_path, authorize=authorize)
    old = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER,
                                    metadata={"generation": "A"})
    try:
        stale_delete = asyncio.create_task(core.delete_session(channel="chat", session_id=old.session_id, principal=OWNER))
        await asyncio.wait_for(first_delete_waiting.wait(), 2)
        await core.delete_session(channel="chat", session_id=old.session_id, principal=OWNER)
        fresh = await core.create_session(channel="chat", session_id=old.session_id, principal=OWNER,
                                          metadata={"generation": "B"})
        release_first_delete.set()
        with pytest.raises(ServiceError) as stale:
            await stale_delete
        assert stale.value.code == "session-closed"
        assert (await fresh.view())["metadata"] == {"generation": "B"}
        assert await fresh.find_input("anything") is None
    finally:
        release_first_delete.set()
        await core.close()


@run_async
async def test_submit_authorization_waiting_across_delete_cannot_write_recreated_session(tmp_path):
    execute_waiting, release_execute = asyncio.Event(), asyncio.Event()

    async def authorize(access):
        if access["action"] == "execute":
            execute_waiting.set()
            await release_execute.wait()
        return True

    core = await open_server(tmp_path, authorize=authorize)
    old = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER,
                                    metadata={"generation": "A"})
    try:
        branch_id = (await old.view())["branch"]["branchId"]
        submitting = asyncio.create_task(old.submit(branch_id=branch_id, request_id="late", content="old auth"))
        await asyncio.wait_for(execute_waiting.wait(), 2)
        await core.delete_session(channel="chat", session_id=old.session_id, principal=OWNER)
        fresh = await core.create_session(channel="chat", session_id=old.session_id, principal=OWNER,
                                          metadata={"generation": "B"})
        release_execute.set()
        with pytest.raises(ServiceError):
            await submitting
        assert await fresh.find_input("late") is None
        assert (await fresh.view())["metadata"] == {"generation": "B"}
    finally:
        release_execute.set()
        await core.close()


@run_async
async def test_cleanup_failure_keeps_deleted_session_invisible_after_reopen(tmp_path):
    core = await open_server(tmp_path)
    session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
    with patch("solaris_agent.core._server.shutil.rmtree", side_effect=OSError("blocked cleanup")):
        await assert_error(core.delete_session(channel="chat", session_id=session.session_id, principal=OWNER),
                           "storage-failed", 503)
    assert await core.list_sessions(channel="chat", principal=OWNER) == {"items": []}
    await assert_error(core.open_session(channel="chat", session_id=session.session_id, principal=OWNER),
                       "session-not-found", 404)
    await core.close()

    reopened = await open_server(tmp_path)
    try:
        await reopened.recover()
        assert await reopened.list_sessions(channel="chat", principal=OWNER) == {"items": []}
        await assert_error(reopened.open_session(channel="chat", session_id=session.session_id, principal=OWNER),
                           "session-not-found", 404)
    finally:
        await reopened.close()


@run_async
async def test_recover_snapshot_racing_delete_skips_removed_directory(tmp_path):
    core = await open_server(tmp_path)
    session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
    removed_folder = session._stored.folder
    scan_started, scan_release = threading.Event(), threading.Event()
    original_ids = core._ids

    def gated_ids(channel=None):
        result = original_ids(channel)
        scan_started.set()
        scan_release.wait(timeout=5)
        return result

    try:
        with patch.object(core, "_ids", side_effect=gated_ids):
            recovery = asyncio.create_task(core.recover())
            assert await asyncio.to_thread(scan_started.wait, 2)
            deletion = asyncio.create_task(
                core.delete_session(channel="chat", session_id=session.session_id, principal=OWNER))
            await asyncio.sleep(0)
            assert not deletion.done()
            scan_release.set()
            await recovery
            try:
                await deletion
            except ServiceError as error:
                assert error.code == "session-busy"
                await core.delete_session(channel="chat", session_id=session.session_id, principal=OWNER)
        assert await core.list_sessions(channel="chat", principal=OWNER) == {"items": []}
        assert not removed_folder.exists()
    finally:
        scan_release.set()
        await core.close()
    reopened = await open_server(tmp_path)
    try:
        await reopened.recover()
        assert not removed_folder.exists()
        assert await reopened.list_sessions(channel="chat", principal=OWNER) == {"items": []}
    finally:
        await reopened.close()


@run_async
async def test_recover_snapshot_does_not_resume_same_id_replacement_after_close(tmp_path):
    channel = define_generation_channel(
        name="generate", version="1",
        generate={"model": ROLE["model"], "instructions": "Generate", "sampling": {"maxOutputTokens": 128}},
        parse_input=lambda value: value,
        render_input=lambda value: value["prompt"],
        read_output=lambda text, _value: text,
    )
    owner_a = {**OWNER, "id": "A"}
    owner_b = {**OWNER, "id": "B"}
    authorization_waiting, release_authorization = asyncio.Event(), asyncio.Event()
    armed = False
    observe_recreated_execute = False
    recreated_execute_checks = []

    async def authorize(access):
        if armed and access["action"] == "execute" and access["owner"]["id"] == "A":
            authorization_waiting.set()
            await release_authorization.wait()
        if (observe_recreated_execute and access["action"] == "execute"
                and access["owner"]["id"] == "B"):
            recreated_execute_checks.append(access)
        return True

    class GatedProtocol:
        def __init__(self):
            self.calls = 0
            self.first_started, self.second_started = asyncio.Event(), asyncio.Event()
            self.release_first = asyncio.Event()

        async def stream(self, _request):
            self.calls += 1
            if self.calls == 1:
                self.first_started.set()
                await self.release_first.wait()
            else:
                self.second_started.set()
            yield {"type": "result", "text": "explicitly resumed", "stop": "stop"}

    protocol = GatedProtocol()
    core = await open_server(tmp_path, channels=[channel], protocol=protocol, authorize=authorize)
    # UUID order makes A the first object recover() resumes.
    sid_a, sid_b = "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002"
    old_b = fresh_b = None
    recovery = None
    try:
        await core.create_session(channel="generate", session_id=sid_a, principal=owner_a)
        old_b = await core.create_session(channel="generate", session_id=sid_b, principal=owner_b)
        armed = True
        recovery = asyncio.create_task(core.recover())
        await asyncio.wait_for(authorization_waiting.wait(), 2)

        await core.delete_session(channel="generate", session_id=sid_b, principal=owner_b)
        fresh_b = await core.create_session(channel="generate", session_id=sid_b, principal=owner_b)
        await fresh_b.submit(request_id="fresh-work", content={"prompt": "new B work"})
        await asyncio.wait_for(protocol.first_started.wait(), 2)
        await fresh_b.close()
        observe_recreated_execute = True
        journal_path = fresh_b._stored.journal.path
        frozen_journal = journal_path.read_bytes()

        release_authorization.set()
        await asyncio.wait_for(recovery, 2)
        assert recreated_execute_checks == []
        observe_recreated_execute = False
        assert protocol.calls == 1
        assert journal_path.read_bytes() == frozen_journal
        assert fresh_b._stored.input("fresh-work").get("terminal") is None
        assert old_b._stored is not fresh_b._stored

        await fresh_b.resume()
        await asyncio.wait_for(protocol.second_started.wait(), 2)
        result = await asyncio.wait_for(fresh_b.submission("fresh-work").wait(), 2)
        assert result == {"status": "completed", "output": "explicitly resumed"}
        assert protocol.calls == 2
    finally:
        release_authorization.set()
        protocol.release_first.set()
        if recovery and not recovery.done():
            await asyncio.gather(recovery, return_exceptions=True)
        await core.close()


@run_async
async def test_server_close_waits_for_cold_recover_scan_io_without_registering_after_close(tmp_path):
    from solaris_agent.core import _server as core_module

    original_journal = core_module.Journal
    entered_load, release_load = threading.Event(), threading.Event()

    def held_journal(*args, **kwargs):
        entered_load.set()
        if not release_load.wait(timeout=5):
            raise AssertionError("cold load gate was not released")
        return original_journal(*args, **kwargs)

    writer = await open_server(tmp_path)
    session = await writer.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
    session_id = session.session_id
    await writer.close()

    cold = await open_server(tmp_path)
    recovery = close_task = None
    try:
        with patch.object(core_module, "Journal", side_effect=held_journal):
            recovery = asyncio.create_task(cold.recover())
            assert await asyncio.to_thread(entered_load.wait, 2)
            close_task = asyncio.create_task(cold.close())
            await asyncio.sleep(0)
            assert not close_task.done()
            release_load.set()
            with pytest.raises(ServiceError, match="server-closed"):
                await recovery
            await close_task
        assert ("chat", session_id) not in cold._sessions
    finally:
        release_load.set()
        if recovery and not recovery.done():
            await asyncio.gather(recovery, return_exceptions=True)
        if close_task and not close_task.done():
            await close_task


@run_async
async def test_server_close_releases_structural_gate_before_waiting_for_jobs(tmp_path):
    core = await open_server(tmp_path)
    session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
    job_cancelled, release_job = asyncio.Event(), asyncio.Event()

    async def held_job():
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            job_cancelled.set()
            await release_job.wait()

    session._stored.job = asyncio.create_task(held_job())
    closing = asyncio.create_task(core.close())
    try:
        await asyncio.wait_for(job_cancelled.wait(), 2)
        await asyncio.wait_for(
            assert_error(core.open_session(channel="chat", session_id=session.session_id, principal=OWNER),
                         "server-closed", 503), 0.2)
        await assert_error(open_server(tmp_path), "volume-already-open", 409)
        assert not closing.done()
    finally:
        release_job.set()
        await closing


@run_async
async def test_server_close_waits_for_deletion_io_before_releasing_volume(tmp_path):
    entered_cleanup = threading.Event()
    release_cleanup = threading.Event()
    original_remove = __import__("solaris_agent.core._server", fromlist=["_remove_session_directory"])._remove_session_directory

    def blocked_remove(path):
        entered_cleanup.set()
        release_cleanup.wait(timeout=5)
        original_remove(path)

    core = await open_server(tmp_path)
    session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
    deletion = None
    closing = None
    try:
        with patch("solaris_agent.core._server._remove_session_directory", side_effect=blocked_remove):
            deletion = asyncio.create_task(core.delete_session(channel="chat", session_id=session.session_id, principal=OWNER))
            assert await asyncio.to_thread(entered_cleanup.wait, 2)
            closing = asyncio.create_task(core.close())
            await asyncio.sleep(0)
            assert not closing.done()
            await assert_error(open_server(tmp_path), "volume-already-open", 409)
            release_cleanup.set()
            await deletion
            await closing
    finally:
        release_cleanup.set()
        if deletion and not deletion.done():
            await asyncio.gather(deletion, return_exceptions=True)
        if closing and not closing.done():
            await asyncio.gather(closing, return_exceptions=True)
        await core.close()


@run_async
async def test_close_winning_while_delete_waits_for_storage_prevents_late_delete_task(tmp_path):
    delete_authorized = asyncio.Event()

    async def authorize(access):
        if access["action"] == "delete":
            delete_authorized.set()
        return True

    core = await open_server(tmp_path, authorize=authorize)
    session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
    lock = session._stored.storage
    await lock.acquire()
    deletion = closing = None
    try:
        deletion = asyncio.create_task(core.delete_session(channel="chat", session_id=session.session_id,
                                                           principal=OWNER))
        await asyncio.wait_for(delete_authorized.wait(), 2)
        for _ in range(20):
            if getattr(lock, "_waiters", None):
                break
            await asyncio.sleep(0)
        assert getattr(lock, "_waiters", None)
        closing = asyncio.create_task(core.close())
        await asyncio.sleep(0)
        lock.release()
        with pytest.raises(ServiceError) as closed:
            await deletion
        assert closed.value.code == "server-closed"
        await closing
    finally:
        if lock.locked():
            lock.release()
        if deletion and not deletion.done():
            await asyncio.gather(deletion, return_exceptions=True)
        if closing and not closing.done():
            await asyncio.gather(closing, return_exceptions=True)
        await core.close()

    reopened = await open_server(tmp_path)
    try:
        surviving = await reopened.open_session(channel="chat", session_id=session.session_id, principal=OWNER)
        assert surviving.session_id == session.session_id
    finally:
        await reopened.close()
