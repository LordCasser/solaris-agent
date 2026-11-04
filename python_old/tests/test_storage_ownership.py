import asyncio
import json
from pathlib import Path
import selectors
import subprocess
import sys

import pytest

from solaris_agent import ServiceError, create_agent_server, define_generation_channel
from solaris_agent.core.storage.journal import Journal


WORKER = r'''
import asyncio
import json
from pathlib import Path
import sys

from solaris_agent import ServiceError, create_agent_server, define_generation_channel

OWNER = {"namespace": "volume-owner", "id": "owner", "scope": "test"}
PROVIDER = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 4096, "maxOutputTokens": 256}]}
ROLE = {"model": "model/text", "instructions": "test", "sampling": {"maxOutputTokens": 64}}

async def run():
    directory, mode, sid = sys.argv[1:]
    channel = define_generation_channel(name="text", version="1", generate=ROLE,
                                        read_output=lambda text, _input: text)
    try:
        core = await create_agent_server(data_dir=directory, channels=[channel], providers=[PROVIDER],
                                         implementation_hashes={channel.name: "a" * 64 for channel in [channel]}, authorize=lambda _: True,
                                         resolve_credential=lambda *_: "key")
    except ServiceError as error:
        print(json.dumps({"error": error.code, "status": error.status, "details": error.details}), flush=True)
        return
    try:
        if mode == "owner":
            await core.create_session(channel="text", session_id=sid, principal=OWNER)
            with (Path(directory) / "text" / "sessions" / sid / "main.jsonl").open("ab", buffering=0) as handle:
                handle.write(b"partial-tail")
        elif mode == "recover":
            await core.recover()
        print(json.dumps({"ready": True}), flush=True)
        await asyncio.to_thread(sys.stdin.readline)
    finally:
        await core.close()

asyncio.run(run())
'''


def start(directory, mode, sid):
    return subprocess.Popen([sys.executable, "-c", WORKER, str(directory), mode, sid],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            text=True, bufsize=1)


def first_line(process):
    selector = selectors.DefaultSelector()
    selector.register(process.stdout, selectors.EVENT_READ)
    try:
        if not selector.select(10):
            process.kill()
            process.wait(timeout=2)
            raise AssertionError(process.stderr.read())
        line = process.stdout.readline()
        if not line:
            raise AssertionError(process.stderr.read())
        return line
    finally:
        selector.close()


def release(process):
    if process.poll() is None:
        process.stdin.write("close\n")
        process.stdin.flush()
    process.wait(timeout=10)
    process.stdin.close()
    process.stdout.close()
    process.stderr.close()


def files(directory):
    return {path.relative_to(directory).as_posix(): path.read_bytes()
            for path in Path(directory).rglob("*") if path.is_file()}


def test_volume_lock_is_process_exclusive_alias_safe_and_released_on_close_or_kill(tmp_path):
    volume = tmp_path / "volume"
    alias = tmp_path / "alias"
    try:
        alias.symlink_to(volume, target_is_directory=True)
    except OSError:
        alias = volume
    sid = "00000000-0000-4000-8000-000000000001"

    owner = start(volume, "owner", sid)
    assert json.loads(first_line(owner)) == {"ready": True}
    snapshot = files(volume)
    conflict = subprocess.run([sys.executable, "-c", WORKER, str(alias), "probe", sid],
                              input="", capture_output=True, text=True, timeout=10, check=True)
    assert json.loads(conflict.stdout) == {
        "error": "volume-already-open", "status": 409, "details": {"constraint": "storage-owner"}}
    assert files(volume) == snapshot

    other = start(tmp_path / "other", "probe", sid)
    assert json.loads(first_line(other)) == {"ready": True}
    release(other)

    release(owner)
    assert (volume / ".solaris-agent.lock").is_file()
    recovered = start(volume, "recover", sid)
    assert json.loads(first_line(recovered)) == {"ready": True}
    repaired_file = volume / "text" / "sessions" / sid / "main.jsonl"
    assert repaired_file.read_bytes().endswith(b"\n")
    release(recovered)

    crashed = start(volume, "owner", "00000000-0000-4000-8000-000000000002")
    assert json.loads(first_line(crashed)) == {"ready": True}
    crashed.kill()
    crashed.wait(timeout=10)
    crashed.stdout.close()
    crashed.stderr.close()
    crashed.stdin.close()
    assert (volume / ".solaris-agent.lock").is_file()

    after_crash = start(volume, "recover", sid)
    assert json.loads(first_line(after_crash)) == {"ready": True}
    assert (volume / "text" / "sessions" / "00000000-0000-4000-8000-000000000002" / "main.jsonl").read_bytes().endswith(b"\n")
    release(after_crash)


def test_startup_and_cleanup_failures_still_release_volume_lock(tmp_path, monkeypatch):
    async def scenario():
        import solaris_agent.core as runtime

        def fail_protocol():
            raise RuntimeError("injected protocol construction failure")

        monkeypatch.setattr(runtime, "ChatCompletions", fail_protocol)
        with pytest.raises(RuntimeError, match="injected protocol"):
            await create_agent_server(data_dir=tmp_path, channels=[], providers=[],
                                      implementation_hashes={channel.name: "a" * 64 for channel in []}, authorize=lambda _: True,
                                      resolve_credential=lambda *_: "key")
        assert tmp_path.resolve() not in runtime._volumes

        monkeypatch.undo()
        role = {"model": "model/text", "instructions": "test", "sampling": {"maxOutputTokens": 64}}
        provider = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
                    "auth": {"scheme": "bearer", "credentialRef": "key"},
                    "models": [{"id": "text", "contextTokens": 4096, "maxOutputTokens": 256}]}
        channel = define_generation_channel(name="text", version="1", generate=role,
                                            read_output=lambda text, _input: text)
        core = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[provider],
                                         implementation_hashes={channel.name: "a" * 64 for channel in [channel]}, authorize=lambda _: True,
                                         resolve_credential=lambda *_: "key")
        session = await core.create_session(channel="text", session_id="00000000-0000-4000-8000-000000000003",
                                            principal={"namespace": "volume-owner", "id": "owner", "scope": "test"})
        stored = session._stored
        close_journal = Journal.close

        def fail_journal_close(_journal):
            raise ServiceError("storage-failed", 503)

        monkeypatch.setattr(Journal, "close", fail_journal_close)
        with pytest.raises(ServiceError, match="storage-failed"):
            await core.close()
        assert tmp_path.resolve() not in runtime._volumes

        monkeypatch.setattr(Journal, "close", close_journal)
        close_journal(stored.journal)
        reopened = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[provider],
                                             implementation_hashes={channel.name: "a" * 64 for channel in [channel]}, authorize=lambda _: True,
                                             resolve_credential=lambda *_: "key")
        await reopened.close()

    asyncio.run(scenario())
