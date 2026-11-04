"""Hold actual file operations to exercise storage ownership, not timing guesses."""
import asyncio
import hashlib
import json
import threading
from pathlib import Path
from uuid import uuid4

import pytest

from solaris_agent import create_agent_server, define_generation_channel, define_interactive_channel, define_tool
from solaris_agent.errors import ServiceError
from solaris_agent.core.storage.journal import Journal


OWNER = {"namespace": "async-storage", "id": "owner", "scope": "test"}
ROLE = {"model": "model/text", "instructions": "Answer",
        "sampling": {"maxOutputTokens": 64}}
PROVIDER = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}]}


class HeldModel:
    def __init__(self):
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.calls = 0

    async def stream(self, _request):
        self.calls += 1
        self.entered.set()
        await self.release.wait()
        yield {"type": "result", "text": "saved result", "stop": "stop"}


async def server(path, *, chat=False, authorize=lambda _: True, parse_input=None):
    model = HeldModel()
    channel = (define_interactive_channel(name="text", version="1", conversation=ROLE)
               if chat else define_generation_channel(name="text", version="1", generate=ROLE,
                                                      parse_input=parse_input,
                                                      read_output=lambda text, _: text))
    core = await create_agent_server(data_dir=path, channels=[channel], providers=[PROVIDER],
                                     implementation_hashes={channel.name: "a" * 64 for channel in [channel]}, authorize=authorize,
                                     resolve_credential=lambda *_: "key", protocol=model)
    return core, model


async def create(core, sid=None):
    return await asyncio.wait_for(core.create_session(channel="text", session_id=sid or str(uuid4()), principal=OWNER), 3)


class HeldFile:
    def __init__(self, handle, *, failure=None):
        self.handle = handle
        self.entered = threading.Event()
        self.release = threading.Event()
        self.thread = None
        self.failure = failure
        self.first = True

    def write(self, data):
        self.thread = threading.get_ident()
        if self.first:
            self.first = False
            self.entered.set()
            if not self.release.wait(5):
                raise OSError("test gate was not released")
            if self.failure in ("partial", "unknown"):
                self.handle.write(data[:11] if self.failure == "partial" else data)
                raise OSError("interrupted append")
        return self.handle.write(data[:7] if self.failure == "short" else data)

    def close(self):
        self.handle.close()


async def entered(gate):
    assert await asyncio.wait_for(asyncio.to_thread(gate.entered.wait, 2), 3)


def test_slow_append_keeps_other_session_and_loop_running_without_early_publication(tmp_path):
    async def scenario():
        core, _ = await server(tmp_path)
        a, b = await create(core), await create(core)
        stored = a._stored
        before = stored.journal.seq
        held = HeldFile(stored.journal._handle)
        stored.journal._handle = held
        notifications = []
        stored.watchers.add(lambda *_: notifications.append(stored.journal.seq))
        submit = asyncio.create_task(a.submit(branch_id=a._stored.records.get("current", {}).get("branchId"), request_id="first", content="original"))
        try:
            await entered(held)
            assert held.thread != threading.get_ident()
            assert stored.journal.seq == before
            assert stored.input("first") is None
            assert notifications == []
            assert (await asyncio.wait_for(a.view(), 1))["commitSeq"] == before
            assert (await asyncio.wait_for(b.submit(branch_id=b._stored.records.get("current", {}).get("branchId"), request_id="other", content="other session"), 1)).created
            assert not submit.done()
            held.release.set()
            receipt = await asyncio.wait_for(submit, 3)
            assert receipt.input["commitSeq"] == before + 1
            assert notifications[0] == before + 1
        finally:
            held.release.set()
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("followup", ["duplicate", "conflict", "cancelled-waiter"])
def test_same_session_waiter_rechecks_after_inflight_admission(tmp_path, followup):
    async def scenario():
        parsed = []
        def parse(value):
            parsed.append(value)
            if value is None:
                raise ValueError("duplicate body must never be parsed")
            return value
        core, _ = await server(tmp_path, parse_input=parse)
        session = await create(core)
        held = HeldFile(session._stored.journal._handle)
        session._stored.journal._handle = held
        first = asyncio.create_task(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="original", content="original"))
        try:
            await entered(held)
            second = asyncio.create_task(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="original" if followup == "duplicate" else "other", content=None if followup == "duplicate" else "other"))
            await asyncio.sleep(0)
            assert not second.done()
            if followup == "cancelled-waiter":
                second.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await second
            held.release.set()
            assert (await first).created
            if followup == "duplicate":
                result = await second
                assert not result.created
                assert session._stored.input("original")["content"] == "original"
                assert parsed == ["original"]
            elif followup == "conflict":
                with pytest.raises(ServiceError, match="input-limit"):
                    await second
            assert len(session._stored.inputs()) == 1
        finally:
            held.release.set()
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("failure", [None, "short", "partial", "unknown"])
def test_repeated_cancel_then_abort_and_close_join_owned_append(tmp_path, failure):
    async def scenario():
        core, model = await server(tmp_path)
        session = await create(core)
        stored = session._stored
        before = stored.journal.seq
        held = HeldFile(stored.journal._handle, failure=failure)
        stored.journal._handle = held
        submission = asyncio.create_task(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="original", content="original"))
        await entered(held)
        submission.cancel()
        await asyncio.sleep(0)
        submission.cancel()
        abort = asyncio.create_task(session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), ))
        await asyncio.sleep(0)
        closing = asyncio.create_task(core.close())
        await asyncio.sleep(0)
        assert not closing.done()
        assert not submission.done()
        assert stored.journal.seq == before
        held.release.set()
        results = await asyncio.wait_for(asyncio.gather(submission, abort, closing, return_exceptions=True), 3)
        assert isinstance(results[0], ServiceError if failure in ("partial", "unknown") else asyncio.CancelledError)
        assert isinstance(results[1], ServiceError)
        assert results[2] is None
        assert model.calls == 0
        assert not stored.pending_io and not stored.storage.locked()
        assert stored.journal.seq == before + (failure in (None, "short"))
        reopened, resumed = await server(tmp_path)
        try:
            handle = await reopened.open_session(channel="text", session_id=session.session_id, principal=OWNER)
            saved = await handle.find_input("original")
            assert (saved is not None) == (failure != "partial")
            assert resumed.calls == 0
            assert stored.journal.faulted == (failure in ("partial", "unknown"))
        finally:
            await reopened.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("operation", ["load", "repair", "directory", "artifact-read", "artifact-write"])
def test_held_file_operations_leave_event_loop_available_and_close_joins_writes(tmp_path, monkeypatch, operation):
    async def scenario():
        core, _ = await server(tmp_path)
        session = await create(core)
        sid = session.session_id
        stored = session._stored
        if operation in ("load", "repair"):
            await core.close()
            core, _ = await server(tmp_path)
            if operation == "repair":
                session = await core.open_session(channel="text", session_id=sid, principal=OWNER)
                stored = session._stored
        started, release = threading.Event(), threading.Event()
        def held(fn):
            def run(*args, **kwargs):
                started.set()
                if not release.wait(5):
                    raise OSError("test gate was not released")
                return fn(*args, **kwargs)
            return run
        if operation == "load":
            monkeypatch.setattr(Path, "read_bytes", held(Path.read_bytes))
            operation_task = asyncio.create_task(core.open_session(channel="text", session_id=sid, principal=OWNER))
        elif operation == "repair":
            monkeypatch.setattr(stored.journal, "_open_writer", held(stored.journal._open_writer))
            operation_task = asyncio.create_task(session.resume())
        elif operation == "directory":
            monkeypatch.setattr(core, "_ids", held(core._ids))
            operation_task = asyncio.create_task(core.list_sessions(channel="text", principal=OWNER))
        else:
            data = b'{"retained":"evidence"}'
            ref = str(uuid4())
            if operation == "artifact-read":
                stored.write_artifact(ref, data)
                artifact = dict(ref=ref, bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
                monkeypatch.setattr(stored, "read_artifact", held(stored.read_artifact))
                operation_task = asyncio.create_task(stored.io(asyncio.to_thread(stored.read_artifact, artifact)))
            else:
                monkeypatch.setattr(stored, "write_artifact", held(stored.write_artifact))
                operation_task = asyncio.create_task(stored.io(asyncio.to_thread(stored.write_artifact, ref, data)))
        try:
            assert await asyncio.wait_for(asyncio.to_thread(started.wait, 2), 3)
            await asyncio.wait_for(asyncio.sleep(0), 1)
            assert not operation_task.done()
            closing = asyncio.create_task(core.close())
            await asyncio.sleep(0)
            if operation != "directory":
                assert not closing.done()
            release.set()
            results = await asyncio.wait_for(asyncio.gather(operation_task, closing, return_exceptions=True), 3)
            assert results[1] is None
            if operation == "repair":
                assert not stored.ready and stored.journal._closed
            if operation == "artifact-write":
                assert (stored.folder / "artifacts" / (ref + ".json")).read_bytes() == data
        finally:
            release.set()
            await core.close()
    asyncio.run(scenario())


def test_cancelled_directory_prepare_cannot_leak_volume_and_concurrent_factory_has_one_owner(tmp_path, monkeypatch):
    async def scenario():
        import solaris_agent.core as runtime
        started, release, finished = threading.Event(), threading.Event(), threading.Event()
        original = runtime._prepare_directory
        def prepare(path):
            started.set()
            if not release.wait(5):
                raise OSError("test gate was not released")
            try:
                return original(path)
            finally:
                finished.set()
        monkeypatch.setattr(runtime, "_prepare_directory", prepare)
        pending = asyncio.create_task(server(tmp_path))
        assert await asyncio.to_thread(started.wait, 2)
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        assert tmp_path.resolve() not in runtime._volumes
        release.set()
        assert await asyncio.to_thread(finished.wait, 2)
        results = await asyncio.gather(server(tmp_path), server(tmp_path), return_exceptions=True)
        owners = [result[0] for result in results if isinstance(result, tuple)]
        assert len(owners) == 1
        assert len([result for result in results if isinstance(result, ServiceError) and result.code == "volume-already-open"]) == 1
        await owners[0].close()
        assert tmp_path.resolve() not in runtime._volumes
    asyncio.run(scenario())


@pytest.mark.parametrize("mutation", ["block", "stop", "success"])
def test_old_mutation_waiting_for_storage_cannot_override_local_close(tmp_path, mutation):
    async def scenario():
        core, model = await server(tmp_path)
        session = await create(core)
        receipt = await session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="active", content="original")
        await asyncio.wait_for(model.entered.wait(), 3)
        stored = session._stored
        before, epoch = stored.journal.seq, stored.epoch
        await stored.storage.acquire()
        if mutation == "block":
            task = asyncio.create_task(stored.block("authorization-unavailable", epoch))
        elif mutation == "stop":
            task = asyncio.create_task(stored.save_stop("active", "failed", "authorization-revoked", epoch))
        else:
            task = asyncio.create_task(stored.active_commit(epoch, "active", lambda: [
                {"id": "input:active", "value": {**stored.input("active"), "terminal": {"status": "completed", "output": "late"}, "terminalAt": 1}}]))
        await asyncio.sleep(0)
        closing = asyncio.create_task(session.close())
        await asyncio.sleep(0)
        assert stored.blocked == "session-closed"
        stored.storage.release()
        await asyncio.wait_for(asyncio.gather(task, closing), 3)
        assert stored.blocked == "session-closed" and not stored.ready
        assert stored.journal.seq == before
        assert not stored.input(receipt.request_id).get("stop")
        assert not stored.input(receipt.request_id).get("terminal")
        await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("first", ["result", "terminal"])
def test_abort_and_result_adoption_follow_actual_commit_ownership(tmp_path, first):
    async def scenario():
        core, model = await server(tmp_path)
        session = await create(core)
        receipt = await session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="active", content="original")
        await asyncio.wait_for(model.entered.wait(), 3)
        stored = session._stored
        held = HeldFile(stored.journal._handle)
        class Writer:
            def write(self, data):
                if first == "terminal" and b'"terminal":{"status":"completed"' not in bytes(data):
                    return held.handle.write(data)
                return held.write(data)
            def close(self):
                held.close()
        stored.journal._handle = Writer()
        model.release.set()
        try:
            await entered(held)
            abort = asyncio.create_task(session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), ))
            await asyncio.sleep(0)
            assert not abort.done()
            held.release.set()
            result = await asyncio.wait_for(abort, 3)
            expected = "completed" if first == "terminal" else "cancelled"
            assert result["status"] == expected
            saved = await session.find_input("active")
            assert saved["status"] == expected
            assert model.calls == 1
            assert (await receipt.wait())["status"] == expected
        finally:
            held.release.set()
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("cancel", [False, True])
def test_large_artifact_write_does_not_adopt_late_evidence_and_keeps_tool_pairing(tmp_path, monkeypatch, cancel):
    async def scenario():
        execute_count = 0
        async def execute(_arguments, _context):
            nonlocal execute_count
            execute_count += 1
            return {"data": {"body": "retained evidence " * 2000}}
        tool = define_tool(name="lookup", description="Fetch evidence", parameters={"type": "object"},
                           replay="safe", execute=execute)
        class Model:
            async def stream(self, request):
                if not any(message["role"] == "tool" for message in request["payload"]["messages"]):
                    yield {"type": "result", "text": "", "stop": "tool_calls",
                           "toolCalls": [{"id": "provider-call", "name": "lookup", "arguments": "{}"}]}
                else:
                    yield {"type": "result", "text": "done", "stop": "stop"}
        channel = define_interactive_channel(name="text", version="1", tools=["lookup"],
                                             conversation={**ROLE, "tools": ["lookup"]})
        core = await create_agent_server(data_dir=tmp_path, channels=[channel], registered_tools=[tool], providers=[PROVIDER],
                                         implementation_hashes={channel.name: "a" * 64 for channel in [channel]}, authorize=lambda _: True,
                                         resolve_credential=lambda *_: "key", protocol=Model())
        session, other = await create(core), await create(core)
        stored = session._stored
        entered_file, release_file = threading.Event(), threading.Event()
        write = stored.write_artifact
        write_count = 0
        def held_write(ref, data):
            nonlocal write_count
            write_count += 1
            if write_count == 2:  # The first artifact is the canonical tool-call response.
                entered_file.set()
                if not release_file.wait(5):
                    raise OSError("test gate was not released")
            write(ref, data)
        monkeypatch.setattr(stored, "write_artifact", held_write)
        receipt = await session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="active", content="retrieve")
        try:
            assert await asyncio.wait_for(asyncio.to_thread(entered_file.wait, 2), 3)
            calls = [value for key, value in stored.records.items() if key.startswith("call:")]
            assert len(calls) == 1 and not calls[0].get("evidence")
            assert (await asyncio.wait_for(other.submit(branch_id=other._stored.records.get("current", {}).get("branchId"), request_id="other", content="progress"), 1)).created
            if cancel:
                assert (await asyncio.wait_for(session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), ), 1))["status"] == "cancelled"
                closing = asyncio.create_task(core.close())
                await asyncio.sleep(0)
                assert not closing.done()
                release_file.set()
                await asyncio.wait_for(closing, 3)
            else:
                release_file.set()
                assert await asyncio.wait_for(receipt.wait(), 3) == {"status": "completed", "output": "done"}
            call = next(value for key, value in stored.records.items() if key.startswith("call:"))
            if cancel:
                assert call["outcome"] == "cancelled" and "evidence" not in call
            else:
                artifact = call["evidence"]["artifact"]
                data = (stored.folder / "artifacts" / (artifact["ref"] + ".json")).read_bytes()
                assert hashlib.sha256(data).hexdigest() == artifact["sha256"]
                assert call["outcome"] == "completed"
            conversation = stored.records["conversation:main"]
            messages = [value for key, value in stored.records.items() if key.startswith("message:" + conversation["id"] + ":")]
            assert len([message for message in messages if message.get("callId") == "provider-call"]) == 1
            assert execute_count >= 1
            assert not stored.pending_io
        finally:
            release_file.set()
            await core.close()
    asyncio.run(scenario())


def test_explicit_cancel_is_idempotent_and_available_after_local_close(tmp_path):
    async def scenario():
        core, model = await server(tmp_path)
        session = await create(core)
        await session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="active", content="original")
        await asyncio.wait_for(model.entered.wait(), 3)
        await session.close()
        results = await asyncio.gather(session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), ), session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), ))
        assert all(result["status"] == "cancelled" for result in results)
        assert (await session.find_input("active"))["error"]["code"] == "cancelled"
        await core.close()
    asyncio.run(scenario())


def test_close_during_final_loop_resume_append_cannot_restore_execution(tmp_path):
    async def scenario():
        from solaris_agent import define_loop_channel
        channel = define_loop_channel(name="ticker", version="1", interval_ms=60000, configurations={},
                                      initial=lambda value: value, advance=lambda *_: None,
                                      read_output=lambda text, _: text)
        core = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[],
                                         implementation_hashes={channel.name: "a" * 64 for channel in [channel]}, authorize=lambda _: True,
                                         resolve_credential=lambda *_: "key", protocol=HeldModel())
        session = await core.create_session(channel="ticker", session_id=str(uuid4()), principal=OWNER)
        await session.close()
        stored = session._stored
        before = stored.journal.seq
        held = HeldFile(stored.journal._handle)
        stored.journal._handle = held
        resuming = asyncio.create_task(session.resume())
        try:
            await entered(held)
            closing = asyncio.create_task(session.close())
            await asyncio.sleep(0)
            assert not stored.ready and stored.blocked == "session-closed"
            assert not closing.done()
            held.release.set()
            await asyncio.wait_for(asyncio.gather(resuming, closing), 3)
            assert not stored.ready and stored.blocked == "session-closed"
            assert stored.job is None and stored.timer is None
            assert stored.journal.seq == before + 1
        finally:
            held.release.set()
            await core.close()
    asyncio.run(scenario())
