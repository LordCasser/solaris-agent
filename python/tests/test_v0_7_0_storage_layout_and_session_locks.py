"""v0.7.0 acceptance & adversarial tests: declarative storage layout, neutral .lock, and session-scoped locks."""

import asyncio
import base64
import json
import os
from pathlib import Path
import signal
import struct
import subprocess
import sys
import threading
from unittest import mock
import zlib

import pytest

import solaris_agent
from solaris_agent import (
    ServiceError,
    StorageOptions,
    create_agent_server,
    define_profile,
    define_tool,
)
from solaris_agent.storage import journal_index
from solaris_agent.storage.journal import Journal
from solaris_agent.storage.lock import VolumeLock
from .helpers import DEFAULT_PROVIDER, MockProtocol

_SRC_DIR = str(Path(__file__).resolve().parents[1] / "src")


def _make_png_bytes(width: int = 8, height: int = 8, pad_bytes: int = 10_000) -> bytes:
    """Build a valid PNG > 8 KiB so multimodal persistence stores a `.bin` artifact."""
    sig = b"\x89PNG\r\n\x1a\n"

    def _chunk(ctype: bytes, payload: bytes) -> bytes:
        crc = zlib.crc32(ctype + payload) & 0xFFFFFFFF
        return struct.pack(">I", len(payload)) + ctype + payload + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    raw_rows = b"".join(b"\x00" + (b"\x11\x22\x33" * width) for _ in range(height))
    idat = zlib.compress(raw_rows)
    text_pad = b"Comment\x00" + (b"P" * pad_bytes)
    return sig + _chunk(b"IHDR", ihdr) + _chunk(b"tEXt", text_pad) + _chunk(b"IDAT", idat) + _chunk(b"IEND", b"")


def _make_large_tool():
    return define_tool(
        name="emit_large",
        description="Emit >18 KiB tool output to guarantee externalized .json evidence artifact.",
        usage_prompt="Emit large JSON payload.",
        parameters={"type": "object", "properties": {"tag": {"type": "string"}}, "required": ["tag"]},
        execute=lambda args, _ctx: {
            "tag": str(args["tag"]),
            "payload": f"LARGE_{args['tag']}_" + ("Z" * 18_000),
        },
    )


def _vision_provider() -> dict:
    return {
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {
                "id": "fast",
                "contextTokens": 32_768,
                "maxOutputTokens": 4_096,
                "inputModalities": ["text", "image"],
            }
        ],
    }


def test_v0_7_0_default_storage_neutral_lock_per_session_dir_and_manifest_identity(tmp_path: Path):
    assert "StorageOptions" in solaris_agent.__all__
    assert StorageOptions() == StorageOptions(
        lock_scope="volume",
        lock_file=".lock",
        layout="per-session-dir",
        sessions_dir="sessions",
        journal_file="journal.jsonl",
    )

    async def run():
        data_dir = tmp_path / "vol"
        big_reply = "R" * 10_500
        png_bytes = _make_png_bytes(pad_bytes=10_000)
        png_b64 = base64.b64encode(png_bytes).decode("ascii")

        profile = define_profile(
            id="main",
            instructions="Default layout check.",
            models={"default": "prov/fast"},
            tools=["emit_large"],
        )
        proto = MockProtocol([
            {
                "text": "",
                "stop": "tools",
                "toolCalls": [{"id": "c1", "name": "emit_large", "arguments": '{"tag":"t1"}'}],
            },
            {"text": big_reply, "stop": "stop"},
        ])

        server = create_agent_server(
            data_dir=data_dir,
            profiles=[profile],
            providers=[_vision_provider()],
            registered_tools=[_make_large_tool()],
            resolve_credential=lambda _ref: "secret",
            protocol=proto,
        )
        try:
            # Neutral lock file `.lock` MUST exist; branded `.solaris-agent.lock` MUST NOT exist.
            assert (data_dir / ".lock").is_file()
            assert not (data_dir / ".solaris-agent.lock").exists()

            # Second volume-scoped server on the same dataDir (and via symlink alias) MUST fail with 409 volume-already-open.
            alias_dir = tmp_path / "alias_link"
            os.symlink(data_dir, alias_dir)
            for candidate in (data_dir, alias_dir):
                with pytest.raises(ServiceError) as exc:
                    create_agent_server(
                        data_dir=candidate,
                        profiles=[profile],
                        providers=[_vision_provider()],
                        registered_tools=[_make_large_tool()],
                        resolve_credential=lambda _ref: "secret",
                        protocol=MockProtocol([]),
                    )
                assert exc.value.code == "volume-already-open"
                assert exc.value.status == 409
                assert exc.value.details == {"constraint": "storage-owner"}

            session = await server.create_session(session_id="S_DEFAULT", profile_id="main")
            await session.submit([
                {"type": "text", "text": "produce large evidence, image, and response"},
                {"type": "image", "mediaType": "image/png", "data": png_b64},
            ])
            await session.when_idle(timeout_s=5.0)

            assert server.list_sessions() == ["S_DEFAULT"]

            session_dir = data_dir / "sessions" / "S_DEFAULT"
            assert (session_dir / "journal.jsonl").is_file()
            assert (session_dir / "artifacts").is_dir()
            # No legacy scattered flat files.
            assert not (data_dir / "sessions" / "S_DEFAULT.jsonl").exists()
            assert not (data_dir / "sessions" / "S_DEFAULT.artifacts").exists()
            assert not (data_dir / "sessions" / "S_DEFAULT.index").exists()

            # Unified artifacts directory MUST contain tool evidence (.json), large response (.json), and image (.bin).
            json_artifacts = [p for p in (session_dir / "artifacts").iterdir() if p.suffix == ".json"]
            bin_artifacts = [p for p in (session_dir / "artifacts").iterdir() if p.suffix == ".bin"]
            assert len(json_artifacts) >= 2
            assert len(bin_artifacts) == 1
            assert bin_artifacts[0].read_bytes() == png_bytes
        finally:
            await server.close()

        # Derived index published on close MUST live at `<sessionDir>/index/manifest.json` with exact sessionId (NOT 'journal').
        manifest_path = data_dir / "sessions" / "S_DEFAULT" / "index" / "manifest.json"
        assert manifest_path.is_file()
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        assert manifest["session"]["sessionId"] == "S_DEFAULT"

        # Cold reopen verifies full response body + tool artifact readability.
        server2 = create_agent_server(
            data_dir=data_dir,
            profiles=[profile],
            providers=[_vision_provider()],
            registered_tools=[_make_large_tool()],
            resolve_credential=lambda _ref: "secret",
            protocol=MockProtocol([]),
        )
        try:
            reopened = await server2.open_session("S_DEFAULT")
            msgs = reopened.messages("main")
            assert any(m["role"] == "assistant" and m["content"] == big_reply for m in msgs)
            facts = reopened.tool_facts("main")
            assert len(facts) == 1
            val = reopened.tool_value(facts[0]["callRef"])
            assert val["tag"] == "t1"
            assert len(val["payload"]) > 18_000
        finally:
            await server2.close()

    asyncio.run(run())


def test_v0_7_0_custom_sessions_dir_lock_file_journal_file_and_flat_layout(tmp_path: Path):
    async def run():
        profile = define_profile(
            id="main",
            instructions="Custom layout.",
            models={"default": "prov/fast"},
            tools=["emit_large"],
        )

        # 1) Root-level per-session-dir (sessions_dir="") + custom lock_file + custom journal_file via StorageOptions
        root_dir = tmp_path / "root_vol"
        srv_root = create_agent_server(
            data_dir=root_dir,
            storage=StorageOptions(
                lock_scope="volume",
                lock_file=".grow.lock",
                layout="per-session-dir",
                sessions_dir="",
                journal_file="events.jsonl",
            ),
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[_make_large_tool()],
            resolve_credential=lambda _ref: "secret",
            protocol=MockProtocol([
                {"text": "", "stop": "tools", "toolCalls": [{"id": "c1", "name": "emit_large", "arguments": '{"tag":"root"}'}]},
                {"text": "done-root", "stop": "stop"},
            ]),
        )
        try:
            assert (root_dir / ".grow.lock").is_file()
            assert not (root_dir / ".lock").exists()

            s1 = await srv_root.create_session(session_id="S_ROOT", profile_id="main")
            await s1.submit("go")
            await s1.when_idle(timeout_s=5.0)
            assert (root_dir / "S_ROOT" / "events.jsonl").is_file()
            assert not (root_dir / "sessions").exists()
            assert srv_root.list_sessions() == ["S_ROOT"]

            forked = await srv_root.fork_session("S_ROOT", new_session_id="S_ROOT_FORK")
            assert (root_dir / "S_ROOT_FORK" / "events.jsonl").is_file()
            assert srv_root.list_sessions() == ["S_ROOT", "S_ROOT_FORK"]
            facts = forked.tool_facts("main")
            assert forked.tool_value(facts[0]["callRef"])["tag"] == "root"
        finally:
            await srv_root.close()

        manifest = json.loads((root_dir / "S_ROOT" / "index" / "manifest.json").read_text(encoding="utf-8"))
        assert manifest["session"]["sessionId"] == "S_ROOT"

        # 2) Nested sessionsDir ("nested/runs") + camelCase dict configuration
        nested_dir = tmp_path / "nested_vol"
        srv_nested = create_agent_server(
            data_dir=nested_dir,
            storage={"sessionsDir": "nested/runs", "lockFile": "custom.lock"},
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[_make_large_tool()],
            resolve_credential=lambda _ref: "secret",
            protocol=MockProtocol([{"text": "ok", "stop": "stop"}]),
        )
        try:
            await srv_nested.create_session(session_id="S_NESTED", profile_id="main")
            assert (nested_dir / "custom.lock").is_file()
            assert (nested_dir / "nested" / "runs" / "S_NESTED" / "journal.jsonl").is_file()
            assert srv_nested.list_sessions() == ["S_NESTED"]
        finally:
            await srv_nested.close()

        # 3) Flat layout with lock_scope="session" (dot-prefixed lockFile)
        flat_dir = tmp_path / "flat_vol"
        srv_flat = create_agent_server(
            data_dir=flat_dir,
            storage={
                "lock_scope": "session",
                "layout": "flat",
                "sessions_dir": "runs",
                "lock_file": ".app.lock",
            },
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[_make_large_tool()],
            resolve_credential=lambda _ref: "secret",
            protocol=MockProtocol([
                {"text": "", "stop": "tools", "toolCalls": [{"id": "c1", "name": "emit_large", "arguments": '{"tag":"flat"}'}]},
                {"text": "F" * 10_000, "stop": "stop"},
            ]),
        )
        try:
            flat_sess = await srv_flat.create_session(session_id="S_FLAT", profile_id="main")
            await flat_sess.submit("go flat")
            await flat_sess.when_idle(timeout_s=5.0)
            assert (flat_dir / "runs" / "S_FLAT.jsonl").is_file()
            assert (flat_dir / "runs" / "S_FLAT.app.lock").is_file()
            assert (flat_dir / "runs" / "S_FLAT.artifacts").is_dir()
            assert srv_flat.list_sessions() == ["S_FLAT"]

            flat_fork = await srv_flat.fork_session("S_FLAT", new_session_id="S_FLAT_2")
            assert (flat_dir / "runs" / "S_FLAT_2.jsonl").is_file()
            assert (flat_dir / "runs" / "S_FLAT_2.app.lock").is_file()
            facts = flat_fork.tool_facts("main")
            assert flat_fork.tool_value(facts[0]["callRef"])["tag"] == "flat"
            assert any(m["content"] == "F" * 10_000 for m in flat_fork.messages("main"))

            # [P0-2]: Unrelated `<runs>/S_FLAT` directory MUST NOT be recursively deleted by flat delete_session!
            unrelated_dir = flat_dir / "runs" / "S_FLAT"
            unrelated_dir.mkdir(parents=True, exist_ok=True)
            sentinel = unrelated_dir / "keep.txt"
            sentinel.write_text("do-not-delete", encoding="utf-8")

            await srv_flat.delete_session("S_FLAT")
            assert not (flat_dir / "runs" / "S_FLAT.jsonl").exists()
            assert not (flat_dir / "runs" / "S_FLAT.app.lock").exists()
            assert not (flat_dir / "runs" / "S_FLAT.artifacts").exists()
            assert not (flat_dir / "runs" / "S_FLAT.index").exists()
            assert not any(p.name.startswith(".delete-lock-") for p in (flat_dir / "runs").iterdir())
            assert sentinel.read_text(encoding="utf-8") == "do-not-delete"
            assert srv_flat.list_sessions() == ["S_FLAT_2"]
        finally:
            await srv_flat.close()

        # 4) Flat layout with non-dot lockFile ("app.lock" -> "<sid>.app.lock")
        flat_nodot_dir = tmp_path / "flat_nodot"
        srv_nodot = create_agent_server(
            data_dir=flat_nodot_dir,
            storage=StorageOptions(lock_scope="session", layout="flat", lock_file="app.lock"),
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[_make_large_tool()],
            protocol=MockProtocol([]),
        )
        try:
            await srv_nodot.create_session(session_id="S_ND", profile_id="main")
            assert (flat_nodot_dir / "sessions" / "S_ND.app.lock").is_file()
            await srv_nodot.delete_session("S_ND")
            assert not (flat_nodot_dir / "sessions" / "S_ND.app.lock").exists()
        finally:
            await srv_nodot.close()

    asyncio.run(run())


def test_v0_7_0_invalid_storage_options_rejected_synchronously_without_touching_disk(tmp_path: Path):
    profile = define_profile(
        id="main",
        instructions="Invalid check.",
        models={"default": "prov/fast"},
    )

    invalid_cases = [
        {"lockScope": "global"},
        {"lock_scope": "cluster"},
        {"layout": "sqlite"},
        {"lockFile": ""},
        {"lockFile": "   "},
        {"lockFile": " .lock"},
        {"lockFile": ".lock "},
        {"lockFile": "foo."},
        {"lockFile": "."},
        {"lockFile": ".."},
        {"lockFile": "a" * 129},
        {"lockFile": "sub/.lock"},
        {"lockFile": "sub\\.lock"},
        {"lockFile": "bad\x00.lock"},
        {"lockFile": "bad\x07.lock"},
        {"lockFile": "bad\x7f.lock"},
        {"lockFile": "bad\x80.lock"},
        {"lockFile": "bad\x9f.lock"},
        {"lockFile": "bad<name>.lock"},
        {"lockFile": "bad:name.lock"},
        {"lockFile": 'bad"name.lock'},
        {"lockFile": "bad|name.lock"},
        {"lockFile": "bad?name.lock"},
        {"lockFile": "bad*name.lock"},
        {"lockFile": "CON"},
        {"lockFile": "con.lock"},
        {"lockFile": "CON .lock"},
        {"lockFile": "NUL"},
        {"lockFile": "PRN.lock"},
        {"lockFile": "AUX"},
        {"lockFile": "COM1"},
        {"lockFile": "lpt9.lock"},
        {"lockFile": None},
        # [P0-3] Case-insensitive reserved names & journal collision
        {"lockScope": "session", "layout": "per-session-dir", "lockFile": "artifacts"},
        {"lockScope": "session", "layout": "per-session-dir", "lockFile": "ARTIFACTS"},
        {"lockScope": "session", "layout": "per-session-dir", "lockFile": "index"},
        {"lockScope": "session", "layout": "per-session-dir", "lockFile": "Index"},
        {"lockScope": "session", "layout": "per-session-dir", "lockFile": "journal.jsonl"},
        {"lockScope": "session", "layout": "per-session-dir", "lockFile": "Journal.JSONL"},
        {"lockScope": "session", "layout": "per-session-dir", "journalFile": "events.jsonl", "lockFile": "EVENTS.jsonl"},
        # [P0-3] Flat suffix collisions (including compound suffixes like .app.jsonl!)
        {"lockScope": "session", "layout": "flat", "lockFile": ".jsonl"},
        {"lockScope": "session", "layout": "flat", "lockFile": "jsonl"},
        {"lockScope": "session", "layout": "flat", "lockFile": ".app.jsonl"},
        {"lockScope": "session", "layout": "flat", "lockFile": "app.JSONL"},
        {"lockScope": "session", "layout": "flat", "lockFile": ".artifacts"},
        {"lockScope": "session", "layout": "flat", "lockFile": "foo.ARTIFACTS"},
        {"lockScope": "session", "layout": "flat", "lockFile": ".index"},
        {"lockScope": "session", "layout": "flat", "lockFile": "foo.index"},
        # [P0-2] Volume lock collisions (case-insensitive sessionsDir first segment, and root-level session-ID prefix!)
        {"lockScope": "volume", "sessionsDir": "sessions", "lockFile": "sessions"},
        {"lockScope": "volume", "sessionsDir": "sessions", "lockFile": "SESSIONS"},
        {"lockScope": "volume", "sessionsDir": "nested/runs", "lockFile": "Nested"},
        {"lockScope": "volume", "sessionsDir": "app-journal/runs", "lockFile": "app"},
        {"lockScope": "volume", "sessionsDir": "app-wal/runs", "lockFile": "app"},
        {"lockScope": "volume", "sessionsDir": "APP-SHM/runs", "lockFile": "app"},
        {"lockScope": "volume", "layout": "flat", "sessionsDir": "", "lockFile": "main.jsonl"},
        {"lockScope": "volume", "layout": "per-session-dir", "sessionsDir": "", "lockFile": "foo.lock"},
        {"lockScope": "volume", "layout": "per-session-dir", "sessionsDir": "", "lockFile": "S1"},
        {"lockScope": "volume", "layout": "per-session-dir", "sessionsDir": "", "lockFile": ".app.JSONL"},
        {"lockScope": "volume", "layout": "per-session-dir", "sessionsDir": "", "lockFile": ".app.artifacts"},
        {"lockScope": "volume", "layout": "per-session-dir", "sessionsDir": "", "lockFile": "ARTIFACTS"},
        # sessionsDir path traversal, whitespace, Windows reserved/illegal chars
        {"sessionsDir": "/abs/path"},
        {"sessionsDir": "../escape"},
        {"sessionsDir": "a/../b"},
        {"sessionsDir": "a/./b"},
        {"sessionsDir": "a\\b"},
        {"sessionsDir": "C:drive"},
        {"sessionsDir": "a//b"},
        {"sessionsDir": "trailing/"},
        {"sessionsDir": " leading"},
        {"sessionsDir": "trailing "},
        {"sessionsDir": "dot."},
        {"sessionsDir": "a/CON/b"},
        {"sessionsDir": "a/bad?dir"},
        {"sessionsDir": "x" * 257},
        {"sessionsDir": "bad\x01dir"},
        {"sessionsDir": "bad\x85dir"},
        # journalFile validation
        {"journalFile": "no-extension"},
        {"journalFile": ".jsonl"},
        {"journalFile": ".hidden.jsonl"},
        {"journalFile": "dir/journal.jsonl"},
        {"journalFile": "CON.jsonl"},
        {"journalFile": "events.JSONL"},
        {"layout": "flat", "journalFile": "events.jsonl"},
        {"layout": "flat", "journalFile": "Journal.jsonl"},
        {"unknownField": True},
        {"lock_scope": "session", "lockScope": "session"},
        {"lock_file": ".a", "lockFile": ".a"},
        {"sessions_dir": "s", "sessionsDir": "s"},
        {"journal_file": "a.jsonl", "journalFile": "a.jsonl"},
        StorageOptions(layout="flat", journal_file="events.jsonl"),
        StorageOptions(lock_file="../bad"),
        "not-a-storage-config",
        123,
    ]

    for i, bad_storage in enumerate(invalid_cases):
        untouched_dir = tmp_path / f"never_created_{i}"
        with pytest.raises(ServiceError) as exc:
            create_agent_server(
                data_dir=untouched_dir,
                storage=bad_storage,  # type: ignore[arg-type]
                profiles=[profile],
                providers=[DEFAULT_PROVIDER],
                protocol=MockProtocol([]),
            )
        assert exc.value.code == "invalid-server-config", f"case #{i} ({bad_storage!r}) got {exc.value.code}"
        assert exc.value.status == 400, f"case #{i} ({bad_storage!r}) got status {exc.value.status}"
        assert not untouched_dir.exists(), f"case #{i} ({bad_storage!r}) must not touch disk"

    # Non-session-ID root lock files like `_vol.lock`, `.grow.lock`, and `app@host.lock` MUST be accepted when sessionsDir=""!
    for idx, lf in enumerate(("_vol.lock", "app@host.lock")):
        valid_root_dir = tmp_path / f"valid_root_{idx}"
        srv = create_agent_server(
            data_dir=valid_root_dir,
            storage={"lockScope": "volume", "sessionsDir": "", "lockFile": lf},
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([]),
        )
        assert (valid_root_dir / lf).is_file()
        asyncio.run(srv.close())

    # Empty / whitespace data_dir (str or Path) is also rejected synchronously with 400 invalid-server-config
    for bad_dir in ("", "   ", Path("   ")):
        with pytest.raises(ServiceError) as exc_dir:
            create_agent_server(
                data_dir=bad_dir,
                profiles=[profile],
                providers=[DEFAULT_PROVIDER],
                protocol=MockProtocol([]),
            )
        assert exc_dir.value.code == "invalid-server-config"
        assert exc_dir.value.status == 400


def test_v0_7_0_journal_read_only_and_explicit_identity_invariants(tmp_path: Path):
    # 1) read_only=True on non-existent parent dir MUST NOT mkdir or create files
    missing_parent = tmp_path / "never_created_parent"
    ro_empty = Journal(
        missing_parent / "journal.jsonl",
        session_id="RO_S1",
        index_dir=missing_parent / "index",
        read_only=True,
        initial_data=b"",
    )
    assert ro_empty.seq == 0
    assert ro_empty.records == {}
    assert not missing_parent.exists()
    with pytest.raises(ServiceError) as exc_app:
        ro_empty.append([{"id": "k", "value": 1}])
    assert exc_app.value.code == "session-closed"
    assert exc_app.value.status == 503
    ro_empty.close()
    assert not missing_parent.exists()

    # 2) read_only=True with torn tail MUST ignore torn tail without truncating file or touching index/
    sess_dir = tmp_path / "S_RO"
    j_path = sess_dir / "journal.jsonl"
    idx_dir = sess_dir / "index"
    art_dir = sess_dir / "artifacts"
    w = Journal(j_path, session_id="S_RO", response_artifacts_dir=art_dir, index_dir=idx_dir)
    w.append([{"id": "item", "value": {"v": 42}}])
    w.close()
    assert (idx_dir / "manifest.json").is_file()
    manifest = json.loads((idx_dir / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["session"]["sessionId"] == "S_RO"

    # Remove index and append a torn partial line
    for p in sorted(idx_dir.rglob("*"), reverse=True):
        p.unlink() if p.is_file() else p.rmdir()
    idx_dir.rmdir()
    with j_path.open("ab") as fh:
        fh.write(b'{"version":1,"seq":2,"changes":[{"id":"torn')
    torn_bytes = j_path.read_bytes()

    ro = Journal(
        j_path,
        session_id="S_RO",
        response_artifacts_dir=art_dir,
        index_dir=idx_dir,
        read_only=True,
        initial_data=torn_bytes,
    )
    assert ro.seq == 1
    assert ro.records["item"] == {"v": 42}
    with pytest.raises(ServiceError) as exc_ro_app:
        ro.append([{"id": "x", "value": 1}])
    assert exc_ro_app.value.code == "session-closed"
    ro.close()
    assert j_path.read_bytes() == torn_bytes
    assert not idx_dir.exists()

    # 3) Explicit session_id in journal_index.source_identity_of
    ident = journal_index.source_identity_of(j_path, session_id="EXPLICIT_SID")
    assert ident["sessionId"] == "EXPLICIT_SID"


def test_v0_7_0_review_hardening_rollback_single_flight_and_artifact_completeness(tmp_path: Path):
    """Verify [P0-1], [P1-1], [P1-2], [P1-3], [P1-4] adversarial invariants."""

    async def run():
        profile = define_profile(
            id="main",
            instructions="Hardening checks.",
            models={"default": "prov/fast"},
            tools=["emit_large"],
        )

        # [P1-4] create_agent_server releases volume_lock if post-lock sessions_root.mkdir() fails!
        blocked_vol = tmp_path / "blocked_vol"
        blocked_vol.mkdir()
        (blocked_vol / "sessions").write_text("regular-file-blocks-mkdir", encoding="utf-8")
        with pytest.raises(ServiceError) as exc_mk:
            create_agent_server(
                data_dir=blocked_vol,
                profiles=[profile],
                providers=[DEFAULT_PROVIDER],
                registered_tools=[_make_large_tool()],
                protocol=MockProtocol([]),
            )
        assert exc_mk.value.code == "storage-failed"
        assert exc_mk.value.status == 503
        # Remove blocking file -> volume_lock MUST NOT have leaked!
        (blocked_vol / "sessions").unlink()
        srv_ok = create_agent_server(
            data_dir=blocked_vol,
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[_make_large_tool()],
            protocol=MockProtocol([]),
        )
        await srv_ok.close()

        # [P1-3] VolumeLock(create_dir=False) on missing dir raises 404 session-not-found without resurrecting dir!
        missing_sess_dir = tmp_path / "ghost_session"
        with pytest.raises(ServiceError) as exc_ghost:
            VolumeLock(missing_sess_dir, session_id="GHOST", create_dir=False)
        assert exc_ghost.value.code == "session-not-found"
        assert exc_ghost.value.status == 404
        assert not missing_sess_dir.exists()

        # [R2] VolumeLock(create_dir=False) maps concurrent dir disappearance during open() to 404 session-not-found!
        vanish_dir = tmp_path / "vanish_session"
        vanish_dir.mkdir()
        real_path_open = Path.open

        def _vanish_on_open(self_path, *args, **kwargs):
            if self_path.parent.resolve() == vanish_dir.resolve():
                vanish_dir.rmdir()
            return real_path_open(self_path, *args, **kwargs)

        with mock.patch.object(Path, "open", _vanish_on_open):
            with pytest.raises(ServiceError) as exc_vanish:
                VolumeLock(vanish_dir, session_id="VANISH", create_dir=False)
            assert exc_vanish.value.code == "session-not-found"
            assert exc_vanish.value.status == 404
        assert not vanish_dir.exists()

        # [R2] fork_session MUST NOT falsely fail with 503 when opaque business payloads contain {"artifactRef": 64hex, "bytes": 42}!
        fake_digest = "a" * 64
        opaque_vol = tmp_path / "opaque_payload_vol"
        echo_tool = define_tool(
            name="echo_opaque",
            description="Accepts and returns opaque artifactRef-shaped business payload.",
            usage_prompt="Echo payload.",
            parameters={
                "type": "object",
                "properties": {
                    "artifactRef": {"type": "string"},
                    "bytes": {"type": "integer"},
                },
                "required": ["artifactRef", "bytes"],
            },
            execute=lambda args, _ctx: {"artifactRef": args["artifactRef"], "bytes": args["bytes"]},
        )
        opaque_prof = define_profile(
            id="opaque",
            instructions="Opaque payload check.",
            models={"default": "prov/fast"},
            tools=["echo_opaque"],
        )
        srv_op = create_agent_server(
            data_dir=opaque_vol,
            storage=StorageOptions(lock_scope="session", layout="per-session-dir"),
            profiles=[opaque_prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[echo_tool],
            protocol=MockProtocol([
                {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {
                            "id": "tc1",
                            "name": "echo_opaque",
                            "arguments": json.dumps({"artifactRef": fake_digest, "bytes": 42}),
                        },
                        {
                            "id": "tc2",
                            "name": "echo_opaque",
                            "arguments": json.dumps({"artifactRef": fake_digest, "bytes": 100_000}),
                        },
                    ],
                },
                {
                    "text": json.dumps({"artifactRef": fake_digest, "bytes": 42}),
                    "stop": "stop",
                },
            ]),
        )
        try:
            s_op = await srv_op.create_session(
                session_id="S_OPAQUE",
                profile_id="opaque",
                metadata={"artifactRef": fake_digest, "bytes": 42},
            )
            await s_op.submit(f"please echo {fake_digest}")
            await s_op.when_idle(timeout_s=5.0)
            await s_op.conversations.foreground().post_to_inbox(
                source="webhook",
                content=json.dumps({"artifactRef": fake_digest, "bytes": 42}),
                data={"artifactRef": fake_digest, "bytes": 42},
                wake="never",
            )
            forked_op = await srv_op.fork_session("S_OPAQUE", new_session_id="S_OPAQUE_FORK")
            assert forked_op.view()["sessionId"] == "S_OPAQUE_FORK"
            assert forked_op.view()["metadata"] == {"artifactRef": fake_digest, "bytes": 42}
            assert forked_op.turns("main")[-1]["output"] == json.dumps({"artifactRef": fake_digest, "bytes": 42})
            await forked_op.close()
            await s_op.close()
        finally:
            await srv_op.close()

        # [P0-1] & [P1-2]: fork_session missing required artifact fails with 503 + atomic locked rollback + zero lock leak!
        fork_vol = tmp_path / "fork_rollback_vol"
        storage = StorageOptions(lock_scope="session", layout="per-session-dir")
        srv1 = create_agent_server(
            data_dir=fork_vol,
            storage=storage,
            profiles=[profile],
            providers=[_vision_provider()],
            registered_tools=[_make_large_tool()],
            protocol=MockProtocol([
                {"text": "", "stop": "tools", "toolCalls": [{"id": "c1", "name": "emit_large", "arguments": '{"tag":"ev"}'}]},
                {"text": "short-ok", "stop": "stop"},
            ]),
        )
        try:
            s_src = await srv1.create_session(session_id="S_SRC", profile_id="main")
            await s_src.submit("make external evidence")
            await s_src.when_idle(timeout_s=5.0)
            src_art_dir = fork_vol / "sessions" / "S_SRC" / "artifacts"
            ev_files = list(src_art_dir.glob("*.json"))
            assert len(ev_files) == 1
            await s_src.close()

            # [R2] Artifact copy OSError maps cleanly to 503 storage-failed (never raw OSError) and rolls back!
            with (
                mock.patch("solaris_agent.storage.fork.os.link", side_effect=OSError("EXDEV")),
                mock.patch("solaris_agent.storage.fork.shutil.copy2", side_effect=OSError("EIO")),
            ):
                with pytest.raises(ServiceError) as exc_cp:
                    await srv1.fork_session("S_SRC", new_session_id="S_COPY_FAIL")
                assert exc_cp.value.code == "storage-failed"
                assert exc_cp.value.status == 503
            assert not (fork_vol / "sessions" / "S_COPY_FAIL").exists()

            # Corrupt/remove required evidence artifact on disk to simulate concurrent disappearance
            ev_files[0].unlink()

            with pytest.raises(ServiceError) as exc_art:
                await srv1.fork_session("S_SRC", new_session_id="S_BROKEN_FORK")
            assert exc_art.value.code == "artifact-unavailable"
            assert exc_art.value.status == 503
            # Rollback MUST have removed S_BROKEN_FORK directory and released its lock cleanly!
            assert not (fork_vol / "sessions" / "S_BROKEN_FORK").exists()
            assert not any(p.name.startswith(".delete-") for p in (fork_vol / "sessions").iterdir())

            # Dest lock MUST NOT be leaked — creating S_BROKEN_FORK fresh succeeds immediately!
            fresh = await srv1.create_session(session_id="S_BROKEN_FORK", profile_id="main")
            await fresh.close()

            # [P0-1] create_session rollback cleans up session_dir atomically while locked & releases lock!
            with mock.patch(
                "solaris_agent.server.session_lifecycle.commit_with_timeline",
                side_effect=ServiceError("storage-failed", 503),
            ):
                with pytest.raises(ServiceError) as exc_cr:
                    await srv1.create_session(session_id="S_CREATE_FAIL", profile_id="main")
                assert exc_cr.value.code == "storage-failed"
            assert not (fork_vol / "sessions" / "S_CREATE_FAIL").exists()
            assert not any(p.name.startswith(".delete-") for p in (fork_vol / "sessions").iterdir())
            s_cr_ok = await srv1.create_session(session_id="S_CREATE_FAIL", profile_id="main")
            await s_cr_ok.close()

            # [P1-3] Flat-mode concurrent deletion race after lock acquire removes orphan lock while held!
            flat_race_vol = tmp_path / "flat_race_vol"
            srv_fr = create_agent_server(
                data_dir=flat_race_vol,
                storage=StorageOptions(lock_scope="session", layout="flat"),
                profiles=[profile],
                providers=[DEFAULT_PROVIDER],
                registered_tools=[_make_large_tool()],
                protocol=MockProtocol([]),
            )
            try:
                s_fr = await srv_fr.create_session(session_id="S_RACE", profile_id="main")
                await s_fr.close()
                race_paths = srv_fr._paths_for("S_RACE")
                real_vol_lock = VolumeLock

                def _vanish_journal_on_lock(*args, **kwargs):
                    lk = real_vol_lock(*args, **kwargs)
                    race_paths.journal_path.unlink(missing_ok=True)
                    return lk

                with mock.patch("solaris_agent.server.agent_server.VolumeLock", side_effect=_vanish_journal_on_lock):
                    with pytest.raises(ServiceError) as exc_race:
                        await srv_fr.open_session("S_RACE")
                    assert exc_race.value.code == "session-not-found"
                    assert exc_race.value.status == 404
                assert not race_paths.lock_path.exists()
                assert not any(p.name.startswith(".delete-lock-") for p in (flat_race_vol / "sessions").iterdir())
            finally:
                await srv_fr.close()

            # [P1-2] Rollback when _attach_opened_session fails inside fork_session!
            s_good = await srv1.create_session(session_id="S_GOOD", profile_id="main")
            await s_good.close()
            with mock.patch.object(
                srv1,
                "_attach_opened_session",
                side_effect=ServiceError("storage-failed", 503),
            ):
                with pytest.raises(ServiceError) as exc_attach:
                    await srv1.fork_session("S_GOOD", new_session_id="S_ATTACH_FAIL")
                assert exc_attach.value.code == "storage-failed"
            assert not (fork_vol / "sessions" / "S_ATTACH_FAIL").exists()
            # Lock released cleanly -> recreate succeeds!
            s_after_fail = await srv1.create_session(session_id="S_ATTACH_FAIL", profile_id="main")
            await s_after_fail.close()

            # [P1-1] Session.close() ALWAYS releases session lock via finally even if journal.close() raises!
            s_err = await srv1.create_session(session_id="S_CLOSE_ERR", profile_id="main")
            real_j_close = s_err._journal.close

            def _boom_close():
                real_j_close()
                raise ServiceError("storage-failed", 503)

            with mock.patch.object(s_err._journal, "close", side_effect=_boom_close):
                with pytest.raises(ServiceError) as exc_jc:
                    await s_err.close()
                assert exc_jc.value.code == "storage-failed"
            # Session lock MUST have been released -> reopening S_CLOSE_ERR succeeds!
            s_reopen = await srv1.open_session("S_CLOSE_ERR")
            await s_reopen.close()

            # [P1-1] Single-flight Session.close(): concurrent callers wait for full drain before returning!
            drain_started = asyncio.Event()
            release_drain = asyncio.Event()
            drain_finished = False
            s_sf = await srv1.create_session(session_id="S_SINGLE_FLIGHT", profile_id="main")
            orig_comp_close = s_sf.compactor.close

            async def _slow_comp_close():
                nonlocal drain_finished
                drain_started.set()
                await release_drain.wait()
                await orig_comp_close()
                drain_finished = True

            s_sf.compactor.close = _slow_comp_close  # type: ignore[method-assign]
            t1 = asyncio.create_task(s_sf.close())
            await asyncio.wait_for(drain_started.wait(), timeout=2.0)

            # While s_sf is mid-close, delete_session MUST reject with 409 session-busy (no lock theft!)
            with pytest.raises(ServiceError) as exc_del_mid:
                await srv1.delete_session("S_SINGLE_FLIGHT")
            assert exc_del_mid.value.code == "session-busy"

            t2 = asyncio.create_task(s_sf.close())
            await asyncio.sleep(0.02)
            assert not t2.done(), "second concurrent Session.close() MUST await full drain"
            release_drain.set()
            await asyncio.gather(t1, t2)
            assert drain_finished is True
            assert "S_SINGLE_FLIGHT" not in srv1._session_locks
        finally:
            await srv1.close()

        # [P1-1] AgentServer.close() is single-flight and awaits in-flight delete_session before releasing volume lock!
        vol_sf = tmp_path / "server_close_sf"
        srv_sf = create_agent_server(
            data_dir=vol_sf,
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[_make_large_tool()],
            protocol=MockProtocol([]),
        )
        s_del = await srv_sf.create_session(session_id="S_INFLIGHT_DEL", profile_id="main")
        del_gate_hit = asyncio.Event()
        release_del_gate = asyncio.Event()
        orig_bg_close = s_del.background_tasks.close

        async def _slow_bg_close():
            del_gate_hit.set()
            await release_del_gate.wait()
            await orig_bg_close()

        s_del.background_tasks.close = _slow_bg_close  # type: ignore[method-assign]
        del_task = asyncio.create_task(srv_sf.delete_session("S_INFLIGHT_DEL"))
        await asyncio.wait_for(del_gate_hit.wait(), timeout=2.0)

        # Start two concurrent server.close() calls while delete_session is in-flight
        c1 = asyncio.create_task(srv_sf.close())
        c2 = asyncio.create_task(srv_sf.close())
        await asyncio.sleep(0.02)
        assert not c1.done() and not c2.done(), "server.close() MUST wait for in-flight delete_session"
        # Volume lock MUST still be held while delete_session is in-flight!
        with pytest.raises(ServiceError) as exc_vl:
            create_agent_server(
                data_dir=vol_sf,
                profiles=[profile],
                providers=[DEFAULT_PROVIDER],
                registered_tools=[_make_large_tool()],
                protocol=MockProtocol([]),
            )
        assert exc_vl.value.code == "volume-already-open"

        release_del_gate.set()
        await asyncio.gather(del_task, c1, c2)
        assert not (vol_sf / "sessions" / "S_INFLIGHT_DEL").exists()

        # Now volume lock is released -> fresh server opens cleanly!
        srv_after = create_agent_server(
            data_dir=vol_sf,
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[_make_large_tool()],
            protocol=MockProtocol([]),
        )
        assert srv_after.list_sessions() == []
        await srv_after.close()

    asyncio.run(run())


_MULTIPROC_WORKER = r'''
import asyncio
import json
import os
import sys
import threading

from solaris_agent import create_agent_server, define_profile, define_tool

DATA_DIR = os.environ["SOLARIS_TEST_DATA_DIR"]
MODE = os.environ["SOLARIS_TEST_MODE"]
STORAGE = json.loads(os.environ["SOLARIS_TEST_STORAGE"])
PROVIDER = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "k"},
    "models": [{"id": "fast", "contextTokens": 32768, "maxOutputTokens": 4096}],
}

async def main():
    loop = asyncio.get_running_loop()
    turn2_gate = asyncio.Event()

    def _watch_stdin():
        for line in sys.stdin:
            if "FINISH" in line:
                loop.call_soon_threadsafe(turn2_gate.set)
                break

    if MODE == "live":
        threading.Thread(target=_watch_stdin, daemon=True).start()

    emit_large = define_tool(
        name="emit_large",
        description="Large artifact producer.",
        usage_prompt="Emit large output.",
        parameters={"type": "object", "properties": {"tag": {"type": "string"}}, "required": ["tag"]},
        execute=lambda args, _ctx: {"tag": str(args["tag"]), "payload": "PEER_" + ("X" * 18000)},
    )

    async def _hold(_args, _ctx):
        print("TURN2_ACTIVE", flush=True)
        await turn2_gate.wait()
        return {"held": True}

    hold_tool = define_tool(
        name="hold_turn",
        description="Hold turn 2 open while peer forks P1.",
        usage_prompt="Hold turn 2.",
        parameters={"type": "object", "properties": {}},
        execute=_hold,
    )

    big_turn1_reply = "PEER_TURN1_" + ("B" * 9500)

    class WorkerProto:
        def __init__(self):
            self.step = 0

        async def stream(self, _req):
            self.step += 1
            if self.step == 1:
                yield {
                    "type": "result",
                    "text": "",
                    "blocks": [],
                    "stop": "tools",
                    "toolCalls": [{"id": "c1", "name": "emit_large", "arguments": '{"tag":"peer1"}'}],
                    "usage": {"input": 10, "output": 5},
                }
                return
            if self.step == 2:
                yield {
                    "type": "result",
                    "text": big_turn1_reply,
                    "blocks": [{"type": "text", "text": big_turn1_reply}],
                    "stop": "stop",
                    "usage": {"input": 10, "output": 5},
                }
                return
            if self.step == 3:
                yield {
                    "type": "result",
                    "text": "",
                    "blocks": [],
                    "stop": "tools",
                    "toolCalls": [{"id": "c2", "name": "hold_turn", "arguments": "{}"}],
                    "usage": {"input": 10, "output": 5},
                }
                return
            yield {
                "type": "result",
                "text": "peer-turn-2-done",
                "blocks": [{"type": "text", "text": "peer-turn-2-done"}],
                "stop": "stop",
                "usage": {"input": 10, "output": 5},
            }

    profile = define_profile(
        id="main",
        instructions="Peer worker.",
        models={"default": "prov/fast"},
        tools=["emit_large", "hold_turn"],
    )

    server = create_agent_server(
        data_dir=DATA_DIR,
        storage=STORAGE,
        profiles=[profile],
        providers=[PROVIDER],
        registered_tools=[emit_large, hold_tool],
        resolve_credential=lambda _ref: "secret",
        protocol=WorkerProto(),
    )

    if MODE == "sigkill":
        await server.create_session(session_id="S_KILL", profile_id="main")
        print("KILL_READY", flush=True)
        await asyncio.sleep(60)
    else:
        s1 = await server.create_session(session_id="S1", profile_id="main")
        await s1.submit("turn 1")
        await s1.when_idle(timeout_s=10.0)
        sp = s1.safe_points()[-1]["pointId"]
        print(f"P1:{sp}", flush=True)
        await s1.submit("turn 2")
        await s1.when_idle(timeout_s=15.0)
        await s1.close()
        await server.close()
        print("PEER_CLOSED", flush=True)

asyncio.run(main())
'''


def _read_line_with_prefix(proc: subprocess.Popen, prefix: str, timeout_s: float = 15.0) -> str:
    result: dict[str, str | None] = {"line": None, "err": None}

    def _reader():
        assert proc.stdout is not None
        for raw in proc.stdout:
            line = raw.strip()
            if line.startswith(prefix):
                result["line"] = line
                return
        stderr_out = proc.stderr.read() if proc.stderr is not None else ""
        result["err"] = f"child exited before {prefix!r}: rc={proc.poll()} stderr={stderr_out}"

    t = threading.Thread(target=_reader, daemon=True)
    t.start()
    t.join(timeout_s)
    if t.is_alive():
        raise TimeoutError(f"timed out waiting for {prefix!r} from child process")
    if result["line"] is None:
        raise AssertionError(result["err"] or f"missing {prefix!r}")
    return result["line"]


def test_v0_7_0_lock_scope_session_multiprocess_concurrency_live_fork_delete_and_sigkill(tmp_path: Path):
    data_dir = tmp_path / "shared_data"
    storage_cfg = {
        "lockScope": "session",
        "layout": "per-session-dir",
        "sessionsDir": "",
        "lockFile": ".grow.lock",
        "journalFile": "events.jsonl",
    }
    env = {
        **os.environ,
        "PYTHONPATH": _SRC_DIR + (os.pathsep + os.environ["PYTHONPATH"] if os.environ.get("PYTHONPATH") else ""),
        "SOLARIS_TEST_DATA_DIR": str(data_dir),
        "SOLARIS_TEST_STORAGE": json.dumps(storage_cfg),
    }

    child = subprocess.Popen(
        [sys.executable, "-u", "-c", _MULTIPROC_WORKER],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env={**env, "SOLARIS_TEST_MODE": "live"},
    )
    kill_child: subprocess.Popen | None = None

    async def run():
        nonlocal kill_child
        p1_line = _read_line_with_prefix(child, "P1:")
        p1_id = p1_line[len("P1:"):]
        _read_line_with_prefix(child, "TURN2_ACTIVE")

        emit_large_parent = define_tool(
            name="emit_large",
            description="Large artifact producer.",
            usage_prompt="Emit large output.",
            parameters={"type": "object", "properties": {"tag": {"type": "string"}}, "required": ["tag"]},
            execute=lambda args, _ctx: {"tag": str(args["tag"]), "payload": "PEER_" + ("X" * 18000)},
        )
        hold_tool_parent = define_tool(
            name="hold_turn",
            description="Hold turn 2 open while peer forks P1.",
            usage_prompt="Hold turn 2.",
            parameters={"type": "object", "properties": {}},
            execute=lambda _args, _ctx: {"held": True},
        )
        profile = define_profile(
            id="main",
            instructions="Peer worker.",
            models={"default": "prov/fast"},
            tools=["emit_large", "hold_turn"],
        )
        provider = {
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "fast", "contextTokens": 32768, "maxOutputTokens": 4096}],
        }

        parent_server = create_agent_server(
            data_dir=data_dir,
            storage=storage_cfg,
            profiles=[profile],
            providers=[provider],
            registered_tools=[emit_large_parent, hold_tool_parent],
            resolve_credential=lambda _ref: "secret",
            protocol=MockProtocol([
                {"text": "s2-reply", "stop": "stop"},
                {"text": "s3-forked-reply", "stop": "stop"},
            ]),
        )
        alias_dir = tmp_path / "shared_alias"
        os.symlink(data_dir, alias_dir)
        alias_server = create_agent_server(
            data_dir=alias_dir,
            storage=storage_cfg,
            profiles=[profile],
            providers=[provider],
            registered_tools=[emit_large_parent, hold_tool_parent],
            resolve_credential=lambda _ref: "secret",
            protocol=MockProtocol([]),
        )
        try:
            # 1) Parent creates & runs S2 concurrently with child holding S1 -> zero lock conflict!
            s2 = await parent_server.create_session(session_id="S2", profile_id="main")
            await s2.submit("hello s2")
            await s2.when_idle(timeout_s=5.0)
            assert s2.turns("main")[-1]["status"] == "completed"
            assert s2.turns("main")[-1]["output"] == "s2-reply"
            assert parent_server.list_sessions() == ["S1", "S2"]

            # Same-process symlink alias contention on S2 MUST return 409 session-already-open!
            with pytest.raises(ServiceError) as exc_alias_s2:
                await alias_server.open_session("S2")
            assert exc_alias_s2.value.code == "session-already-open"
            assert exc_alias_s2.value.status == 409
            assert exc_alias_s2.value.details == {"constraint": "storage-owner", "sessionId": "S2"}

            # 2) Non-existent session MUST return 404 and leave ZERO orphan dir/lock!
            for op in (
                lambda: parent_server.open_session("NO_SUCH"),
                lambda: parent_server.delete_session("NO_SUCH"),
                lambda: parent_server.fork_session("NO_SUCH", new_session_id="NO_SUCH_FORK"),
            ):
                with pytest.raises(ServiceError) as exc_nf:
                    await op()
                assert exc_nf.value.code == "session-not-found"
                assert exc_nf.value.status == 404
            assert not (data_dir / "NO_SUCH").exists()
            assert not (data_dir / "NO_SUCH_FORK").exists()

            # 3) Opening S1 while child holds S1 -> 409 session-already-open (direct & via symlink alias)!
            for srv in (parent_server, alias_server):
                with pytest.raises(ServiceError) as exc_open:
                    await srv.open_session("S1")
                assert exc_open.value.code == "session-already-open"
                assert exc_open.value.status == 409
                assert exc_open.value.details == {"constraint": "storage-owner", "sessionId": "S1"}

            # 3b) Creating duplicate S1 while child holds S1 -> 409 session-already-exists!
            with pytest.raises(ServiceError) as exc_dup:
                await parent_server.create_session(session_id="S1", profile_id="main")
            assert exc_dup.value.code == "session-already-exists"
            assert exc_dup.value.status == 409

            # 4) Deleting S1 while child holds S1 -> 409 session-already-open and S1 remains intact!
            with pytest.raises(ServiceError) as exc_del:
                await parent_server.delete_session("S1")
            assert exc_del.value.code == "session-already-open"
            assert exc_del.value.status == 409
            assert (data_dir / "S1" / "events.jsonl").is_file()

            # 5) Head fork (no point_id) of S1 while child holds S1 -> 409 session-already-open!
            with pytest.raises(ServiceError) as exc_head:
                await parent_server.fork_session("S1", new_session_id="S_HEAD_FAIL")
            assert exc_head.value.code == "session-already-open"
            assert exc_head.value.status == 409
            assert not (data_dir / "S_HEAD_FAIL").exists()

            # 6) Historical safePoint fork of S1 WHILE child is actively running Turn 2 -> MUST SUCCEED lock-free!
            s1_size_before = (data_dir / "S1" / "events.jsonl").stat().st_size
            s3 = await parent_server.fork_session(
                "S1",
                point_id=p1_id,
                new_session_id="S3",
                metadata={"forkedLive": True},
            )
            assert s3.view()["sessionId"] == "S3"
            assert s3.view()["metadata"] == {"forkedLive": True}
            s3_facts = s3.tool_facts("main")
            assert len(s3_facts) == 1
            assert s3.tool_value(s3_facts[0]["callRef"])["tag"] == "peer1"
            assert any(
                m["role"] == "assistant" and m["content"] == "PEER_TURN1_" + ("B" * 9500)
                for m in s3.messages("main")
            )
            # S1 file MUST NOT have been truncated or mutated by S3's read-only fork.
            assert (data_dir / "S1" / "events.jsonl").stat().st_size >= s1_size_before
            # S3 owns its own session lock (refuses alias_server open_session) and advances independently!
            with pytest.raises(ServiceError) as exc_s3_lock:
                await alias_server.open_session("S3")
            assert exc_s3_lock.value.code == "session-already-open"
            assert exc_s3_lock.value.status == 409
            await s3.submit("branch work")
            await s3.when_idle(timeout_s=5.0)
            assert s3.turns("main")[-1]["status"] == "completed"
            assert s3.turns("main")[-1]["output"] == "s3-forked-reply"

            # 7) Let child finish turn 2 & close cleanly; parent immediately takes over S1 and observes turn 2 output!
            assert child.stdin is not None
            child.stdin.write("FINISH\n")
            child.stdin.flush()
            child.stdin.close()
            _read_line_with_prefix(child, "PEER_CLOSED")
            assert child.wait(timeout=10.0) == 0

            s1_taken = await parent_server.open_session("S1")
            s1_turns = s1_taken.turns("main")
            assert len(s1_turns) == 2
            assert s1_turns[1]["status"] == "completed"
            assert s1_turns[1]["output"] == "peer-turn-2-done"

            # 8) Read-only fork_session(point_id) ignores an uncommitted torn tail WITHOUT truncating source file!
            await s1_taken.close()
            s1_path = data_dir / "S1" / "events.jsonl"
            with s1_path.open("ab") as fh:
                fh.write(b'{"version":1,"seq":999,"changes":[{"id":"partial')
            torn_size = s1_path.stat().st_size
            s4 = await parent_server.fork_session("S1", point_id=p1_id, new_session_id="S4_TORN_SAFE")
            assert s4.view()["sessionId"] == "S4_TORN_SAFE"
            assert s1_path.stat().st_size == torn_size, "read-only point_id fork MUST NOT truncate source torn tail"

            # 9) Atomic delete_session of an open quiescent session + immediate same-ID recreate!
            await parent_server.delete_session("S2")
            assert not (data_dir / "S2").exists()
            assert not any(p.name.startswith(".delete-") for p in data_dir.iterdir())
            assert "S2" not in parent_server.list_sessions()
            s2_recreated = await parent_server.create_session(session_id="S2", profile_id="main")
            assert s2_recreated.view()["sessionId"] == "S2"

            # 10) SIGKILL child holding session lock S_KILL -> OS reclaims lock -> parent immediately opens S_KILL!
            kill_child = subprocess.Popen(
                [sys.executable, "-u", "-c", _MULTIPROC_WORKER],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env={**env, "SOLARIS_TEST_MODE": "sigkill"},
            )
            _read_line_with_prefix(kill_child, "KILL_READY")
            # Contended while kill_child is alive
            with pytest.raises(ServiceError) as exc_kill_busy:
                await parent_server.open_session("S_KILL")
            assert exc_kill_busy.value.code == "session-already-open"
            assert exc_kill_busy.value.status == 409

            os.kill(kill_child.pid, signal.SIGKILL)
            rc = kill_child.wait(timeout=10.0)
            assert rc == -signal.SIGKILL

            reclaimed = await parent_server.open_session("S_KILL")
            assert reclaimed.view()["sessionId"] == "S_KILL"
        finally:
            await alias_server.close()
            await parent_server.close()

    try:
        asyncio.run(run())
    finally:
        for proc in (child, kill_child):
            if proc is not None and proc.poll() is None:
                try:
                    os.kill(proc.pid, signal.SIGKILL)
                except OSError:
                    pass
                proc.wait(timeout=5.0)


def test_v0_7_0_independent_review_p0_p1_p2_regressions(tmp_path: Path):
    """Targeted regressions for independent architecture review findings P0-1, P0-2, P1-1, P1-2, P1-3, P2-1, P2-2."""
    import fcntl
    import re
    from solaris_agent.server import agent_server as srv_mod
    from solaris_agent.storage import layout as layout_mod, lock as lock_mod

    profile = define_profile(
        id="main",
        instructions="Review regressions.",
        models={"default": "prov/fast"},
    )

    # ------------------------------------------------------------------
    # [P0-1] POSIX flock stale-inode split-brain prevention
    # ------------------------------------------------------------------
    # 1a) Directory renamed away between open() and flock() with create_dir=False -> 404 session-not-found (no resurrect!)
    stale_del_dir = tmp_path / "stale_del"
    stale_del_dir.mkdir()
    real_acquire = lock_mod._acquire
    renamed_away = tmp_path / "stale_del_moved"

    def _rename_away_on_acquire(handle):
        if stale_del_dir.exists():
            os.rename(stale_del_dir, renamed_away)
        return real_acquire(handle)

    with mock.patch.object(lock_mod, "_acquire", side_effect=_rename_away_on_acquire):
        with pytest.raises(ServiceError) as exc_stale_del:
            VolumeLock(stale_del_dir, session_id="S_STALE_DEL", create_dir=False)
        assert exc_stale_del.value.code == "session-not-found"
        assert exc_stale_del.value.status == 404
    assert not stale_del_dir.exists()

    # 1b) Directory renamed & recreated with a live active flock on the NEW inode between open() and flock()
    #     -> VolumeLock MUST reject stale inode, retry, observe active lock, raise 409 session-already-open,
    #     and NEVER delete the live owner's lock file!
    stale_rec_dir = tmp_path / "stale_rec"
    stale_rec_dir.mkdir()
    old_moved = tmp_path / "stale_rec_old"
    live_holder_fd = None
    swapped = False

    def _swap_and_lock_new_inode(handle):
        nonlocal live_holder_fd, swapped
        if not swapped:
            swapped = True
            os.rename(stale_rec_dir, old_moved)
            stale_rec_dir.mkdir()
            new_lock_file = stale_rec_dir / ".lock"
            live_holder_fd = new_lock_file.open("a+b", buffering=0)
            fcntl.flock(live_holder_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return real_acquire(handle)

    try:
        with mock.patch.object(lock_mod, "_acquire", side_effect=_swap_and_lock_new_inode):
            with pytest.raises(ServiceError) as exc_stale_rec:
                VolumeLock(stale_rec_dir, session_id="S_STALE_REC", create_dir=False)
            assert exc_stale_rec.value.code == "session-already-open"
            assert exc_stale_rec.value.status == 409
            assert exc_stale_rec.value.details == {"constraint": "storage-owner", "sessionId": "S_STALE_REC"}
        assert (stale_rec_dir / ".lock").is_file(), "live owner's lock file MUST NOT be deleted"
    finally:
        if live_holder_fd is not None:
            live_holder_fd.close()

    # 1c) Repeated inode mismatch exceeding _MAX_INODE_RETRIES -> 503 storage-failed with zero leaked _OWNERS!
    churn_dir = tmp_path / "stale_churn"
    churn_dir.mkdir()
    churn_count = 0

    def _always_replace_lock(handle):
        nonlocal churn_count
        churn_count += 1
        lp = churn_dir / ".lock"
        if lp.exists():
            os.rename(lp, churn_dir / f".moved-{churn_count}")
        return real_acquire(handle)

    with mock.patch.object(lock_mod, "_acquire", side_effect=_always_replace_lock):
        with pytest.raises(ServiceError) as exc_churn:
            VolumeLock(churn_dir, session_id="S_CHURN", create_dir=True)
        assert exc_churn.value.code == "storage-failed"
        assert exc_churn.value.status == 503
    assert churn_count == lock_mod._MAX_INODE_RETRIES
    # _OWNERS MUST NOT have leaked — acquiring normally now succeeds!
    clean_lk = VolumeLock(churn_dir, session_id="S_CHURN", create_dir=True)
    clean_lk.close()

    # 1d) POSIX _release_and_remove_lock NEVER unlinks lock_path after unlock if os.rename fails!
    posix_lk_dir = tmp_path / "posix_no_unlink"
    posix_lk_dir.mkdir()
    lk_keep = VolumeLock(posix_lk_dir, lock_file=".keep.lock", session_id="S_KEEP")
    lock_file_path = lk_keep.path
    with mock.patch.object(srv_mod.os, "rename", side_effect=OSError("EPERM")):
        with pytest.raises(ServiceError) as exc_ren:
            srv_mod._release_and_remove_lock(lk_keep, lock_file_path, ignore_errors=False)
        assert exc_ren.value.code == "storage-failed"
    assert lock_file_path.is_file(), "POSIX MUST NOT unlink lock_path after unlocking when rename fails"
    # Lock itself MUST have been closed cleanly -> re-acquiring succeeds!
    lk_re = VolumeLock(posix_lk_dir, lock_file=".keep.lock", session_id="S_KEEP")
    lk_re.close()

    # ------------------------------------------------------------------
    # [P1-2] Journal.__init__ mkdir OSError -> 503 storage-failed
    # ------------------------------------------------------------------
    file_blocker = tmp_path / "not_a_dir"
    file_blocker.write_text("blocker", encoding="utf-8")
    with pytest.raises(ServiceError) as exc_jmk:
        Journal(file_blocker / "journal.jsonl")
    assert exc_jmk.value.code == "storage-failed"
    assert exc_jmk.value.status == 503

    # ------------------------------------------------------------------
    # [P2-1] list_stored_session_ids tolerates per-entry OSError
    # ------------------------------------------------------------------
    list_dir = tmp_path / "list_resilience"
    storage_opts = StorageOptions(layout="per-session-dir", sessions_dir="sessions")
    (list_dir / "sessions" / "S_GOOD").mkdir(parents=True)
    (list_dir / "sessions" / "S_GOOD" / "journal.jsonl").write_text("", encoding="utf-8")

    class _FlakyEntry:
        name = "S_FLAKY"
        path = str(list_dir / "sessions" / "S_FLAKY")

        def is_dir(self, follow_symlinks=False):
            raise OSError("ENOENT")

    real_scandir = layout_mod.os.scandir

    class _MixedScandir:
        def __init__(self, target):
            self._inner = real_scandir(target)

        def __enter__(self):
            entries = list(self._inner.__enter__())
            return [_FlakyEntry(), *entries]

        def __exit__(self, *args):
            return self._inner.__exit__(*args)

    with mock.patch.object(layout_mod.os, "scandir", side_effect=lambda p: _MixedScandir(p)):
        listed = layout_mod.list_stored_session_ids(
            list_dir,
            storage_opts,
            re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$"),
        )
    assert listed == ["S_GOOD"]

    # ------------------------------------------------------------------
    # Async regressions: [P0-2], [P1-1], [P1-2], [P2-2]
    # ------------------------------------------------------------------
    async def run():
        # [P0-2a] fork_session paused in run_with_commit_lock while concurrent server.close() runs -> 503 server-closed!
        vol_p02a = tmp_path / "p02_close"
        srv_a = create_agent_server(
            data_dir=vol_p02a,
            storage=StorageOptions(lock_scope="session"),
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([]),
        )
        s_src = await srv_a.create_session(session_id="S_SRC", profile_id="main")
        entered_lock = asyncio.Event()
        release_lock = asyncio.Event()
        orig_rwcl = s_src.run_with_commit_lock

        async def _gated_rwcl(fn):
            res = await orig_rwcl(fn)
            entered_lock.set()
            await release_lock.wait()
            return res

        s_src.run_with_commit_lock = _gated_rwcl  # type: ignore[method-assign]
        fork_task = asyncio.create_task(srv_a.fork_session("S_SRC", new_session_id="S_DEST_CLOSED"))
        await asyncio.wait_for(entered_lock.wait(), timeout=2.0)
        close_task = asyncio.create_task(srv_a.close())
        release_lock.set()
        with pytest.raises(ServiceError) as exc_fc:
            await fork_task
        assert exc_fc.value.code == "server-closed"
        assert exc_fc.value.status == 503
        await close_task
        assert not (vol_p02a / "sessions" / "S_DEST_CLOSED").exists()

        # [P0-2b] fork_session paused in run_with_commit_lock while concurrent create_session(dest) wins -> 409 session-already-exists!
        vol_p02b = tmp_path / "p02_dup"
        srv_b = create_agent_server(
            data_dir=vol_p02b,
            storage=StorageOptions(lock_scope="session"),
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([]),
        )
        try:
            s_src2 = await srv_b.create_session(session_id="S_SRC2", profile_id="main")
            entered2 = asyncio.Event()
            release2 = asyncio.Event()
            orig_rwcl2 = s_src2.run_with_commit_lock

            async def _gated_rwcl2(fn):
                res = await orig_rwcl2(fn)
                entered2.set()
                await release2.wait()
                return res

            s_src2.run_with_commit_lock = _gated_rwcl2  # type: ignore[method-assign]
            fork_task2 = asyncio.create_task(srv_b.fork_session("S_SRC2", new_session_id="S_RACE_DEST"))
            await asyncio.wait_for(entered2.wait(), timeout=2.0)
            winner = await srv_b.create_session(
                session_id="S_RACE_DEST",
                profile_id="main",
                metadata={"winner": True},
            )
            release2.set()
            with pytest.raises(ServiceError) as exc_dup_dest:
                await fork_task2
            assert exc_dup_dest.value.code == "session-already-exists"
            assert exc_dup_dest.value.status == 409
            assert winner.view()["metadata"] == {"winner": True}
        finally:
            await srv_b.close()

        # [P1-1a] asyncio.gather(server.close(), server.create_session(...)) -> sync _closed rejects create_session with 503!
        vol_p11a = tmp_path / "p11_server_gather"
        srv_c = create_agent_server(
            data_dir=vol_p11a,
            storage=StorageOptions(lock_scope="session"),
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([]),
        )
        r_close, r_create = await asyncio.gather(
            srv_c.close(),
            srv_c.create_session(session_id="S_NEVER", profile_id="main"),
            return_exceptions=True,
        )
        assert r_close is None
        assert isinstance(r_create, ServiceError)
        assert r_create.code == "server-closed" and r_create.status == 503
        assert not (vol_p11a / "sessions" / "S_NEVER").exists()

        # [P1-1b] asyncio.gather(session.close(), server.open_session(sid)) -> open_session awaits full close & returns fresh open handle!
        vol_p11b = tmp_path / "p11_session_gather"
        srv_d = create_agent_server(
            data_dir=vol_p11b,
            storage=StorageOptions(lock_scope="session"),
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([]),
        )
        try:
            s_orig = await srv_d.create_session(session_id="S_GATHER", profile_id="main")
            r_sc, s_fresh = await asyncio.gather(
                s_orig.close(),
                srv_d.open_session("S_GATHER"),
            )
            assert r_sc is None
            assert s_fresh is not s_orig
            assert s_fresh.view()["sessionId"] == "S_GATHER"
            await s_fresh.close()
        finally:
            await srv_d.close()

        # [P1-2] fork_session rollback swallows tmp_path.unlink OSError, still releases dest_lock & preserves original error!
        vol_p12 = tmp_path / "p12_rollback"
        srv_e = create_agent_server(
            data_dir=vol_p12,
            storage=StorageOptions(lock_scope="session"),
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([]),
        )
        try:
            s_base = await srv_e.create_session(session_id="S_BASE", profile_id="main")
            await s_base.close()
            real_unlink = Path.unlink

            def _fail_tmp_unlink(self_p, *args, **kwargs):
                if ".fork-" in self_p.name:
                    raise OSError("EACCES on tmp unlink")
                return real_unlink(self_p, *args, **kwargs)

            with (
                mock.patch.object(srv_e, "_attach_opened_session", side_effect=ServiceError("corrupt-session", 503)),
                mock.patch.object(Path, "unlink", _fail_tmp_unlink),
            ):
                with pytest.raises(ServiceError) as exc_orig:
                    await srv_e.fork_session("S_BASE", new_session_id="S_RB_OK")
                assert exc_orig.value.code == "corrupt-session"
            # dest_lock MUST have been released cleanly and session dir cleaned up!
            assert not (vol_p12 / "sessions" / "S_RB_OK").exists()
            s_after_rb = await srv_e.create_session(session_id="S_RB_OK", profile_id="main")
            await s_after_rb.close()

            # [P2-2] fork_session writes LF-only UTF-8 bytes and calls _fsync_directory on parent dir!
            from solaris_agent.storage import fork as fork_mod

            synced_dirs: list[str] = []
            real_fsync_dir = fork_mod._fsync_directory

            def _spy_fsync(d: str) -> None:
                synced_dirs.append(d)
                real_fsync_dir(d)

            with mock.patch.object(fork_mod, "_fsync_directory", side_effect=_spy_fsync):
                s_lf = await srv_e.fork_session("S_BASE", new_session_id="S_LF_CHECK")
                await s_lf.close()
            raw_fork_bytes = (vol_p12 / "sessions" / "S_LF_CHECK" / "journal.jsonl").read_bytes()
            assert b"\r\n" not in raw_fork_bytes
            assert raw_fork_bytes.endswith(b"\n")
            assert str(vol_p12 / "sessions" / "S_LF_CHECK") in synced_dirs

            # [P0-1] POSIX per-session-dir delete_session fallback isolates lock before unlock & removes session_dir!
            s_fb = await srv_e.create_session(session_id="S_FALLBACK_DEL", profile_id="main")
            await s_fb.close()
            real_os_rename = os.rename

            def _fail_dir_rename_only(src, dst):
                if Path(src) == vol_p12 / "sessions" / "S_FALLBACK_DEL":
                    raise OSError("EXDEV")
                return real_os_rename(src, dst)

            with mock.patch.object(srv_mod.os, "rename", side_effect=_fail_dir_rename_only):
                await srv_e.delete_session("S_FALLBACK_DEL")
            assert not (vol_p12 / "sessions" / "S_FALLBACK_DEL").exists()
            assert not any(p.name.startswith(".delete-lock-") for p in (vol_p12 / "sessions").iterdir())
        finally:
            await srv_e.close()

    asyncio.run(run())


_CRASH_ACTIVE_WORKER = r'''
import asyncio
import os

from solaris_agent import create_agent_server, define_profile, define_tool

DATA_DIR = os.environ["SOLARIS_CRASH_DATA_DIR"]
PROVIDER = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "k"},
    "models": [{"id": "fast", "contextTokens": 32768, "maxOutputTokens": 4096}],
}

async def main():
    async def _hold(_args, _ctx):
        print("CRASH_ACTIVE", flush=True)
        await asyncio.sleep(60)
        return {"ok": True}

    hold_tool = define_tool(
        name="hold_turn",
        description="Hold active turn open for SIGKILL.",
        usage_prompt="Hold turn.",
        parameters={"type": "object", "properties": {}},
        execute=_hold,
    )

    class Proto:
        async def stream(self, _req):
            yield {
                "type": "result",
                "text": "",
                "blocks": [],
                "stop": "tools",
                "toolCalls": [{"id": "c1", "name": "hold_turn", "arguments": "{}"}],
                "usage": {"input": 10, "output": 5},
            }

    profile = define_profile(
        id="main",
        instructions="Crash worker.",
        models={"default": "prov/fast"},
        tools=["hold_turn"],
    )
    server = create_agent_server(
        data_dir=DATA_DIR,
        profiles=[profile],
        providers=[PROVIDER],
        registered_tools=[hold_tool],
        resolve_credential=lambda _ref: "secret",
        protocol=Proto(),
    )
    sess = await server.create_session(session_id="S_CRASH", profile_id="main")
    await sess.submit("trigger active turn")
    await asyncio.sleep(60)

asyncio.run(main())
'''


def test_v0_7_0_cross_language_audit_p1_2_p1_3_p1_4_p2_3(tmp_path: Path):
    """Cross-language audit regressions: P1-2 (unopened crash delete), P1-3 (case-insensitive FS alias), P1-4 (layout mismatch), P2-3 (UTF-8 byte length)."""
    profile = define_profile(
        id="main",
        instructions="Audit checks.",
        models={"default": "prov/fast"},
    )

    # ------------------------------------------------------------------
    # [P2-3] UTF-8 byte length validation (50 CJK chars = 150 bytes > 128)
    # ------------------------------------------------------------------
    utf8_invalid_cases = [
        {"lockFile": "锁" * 50},            # 150 UTF-8 bytes > 128
        {"sessionsDir": "目" * 90},         # 270 UTF-8 bytes > 256
        {"journalFile": ("志" * 45) + ".jsonl"},  # 141 UTF-8 bytes > 128
    ]
    for idx, bad_cfg in enumerate(utf8_invalid_cases):
        untouched = tmp_path / f"utf8_bad_{idx}"
        with pytest.raises(ServiceError) as exc_u8:
            create_agent_server(
                data_dir=untouched,
                storage=bad_cfg,
                profiles=[profile],
                providers=[DEFAULT_PROVIDER],
                protocol=MockProtocol([]),
            )
        assert exc_u8.value.code == "invalid-server-config"
        assert exc_u8.value.status == 400
        assert not untouched.exists()

    # 42 CJK chars = 126 UTF-8 bytes <= 128 -> valid lockFile!
    utf8_ok_dir = tmp_path / "utf8_ok"
    srv_u8 = create_agent_server(
        data_dir=utf8_ok_dir,
        storage={"lockFile": "锁" * 42},
        profiles=[profile],
        providers=[DEFAULT_PROVIDER],
        protocol=MockProtocol([]),
    )
    assert (utf8_ok_dir / ("锁" * 42)).is_file()
    asyncio.run(srv_u8.close())

    # ------------------------------------------------------------------
    # [P1-2] Real SIGKILL mid-turn -> unopened delete_session -> 409 session-busy -> open/recover/close -> delete succeeds
    # ------------------------------------------------------------------
    crash_dir = tmp_path / "crash_unopened_del"
    env = {
        **os.environ,
        "PYTHONPATH": _SRC_DIR + (os.pathsep + os.environ["PYTHONPATH"] if os.environ.get("PYTHONPATH") else ""),
        "SOLARIS_CRASH_DATA_DIR": str(crash_dir),
    }
    crash_child = subprocess.Popen(
        [sys.executable, "-u", "-c", _CRASH_ACTIVE_WORKER],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    try:
        _read_line_with_prefix(crash_child, "CRASH_ACTIVE")
        os.kill(crash_child.pid, signal.SIGKILL)
        assert crash_child.wait(timeout=10.0) == -signal.SIGKILL
    finally:
        if crash_child.poll() is None:
            os.kill(crash_child.pid, signal.SIGKILL)
            crash_child.wait(timeout=5.0)

    async def run():
        hold_tool = define_tool(
            name="hold_turn",
            description="Hold active turn open for SIGKILL.",
            usage_prompt="Hold turn.",
            parameters={"type": "object", "properties": {}},
            execute=lambda _a, _c: {"ok": True},
        )
        crash_prof = define_profile(
            id="main",
            instructions="Crash worker.",
            models={"default": "prov/fast"},
            tools=["hold_turn"],
        )
        crash_provider = {
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "fast", "contextTokens": 32768, "maxOutputTokens": 4096}],
        }
        srv_crash = create_agent_server(
            data_dir=crash_dir,
            profiles=[crash_prof],
            providers=[crash_provider],
            registered_tools=[hold_tool],
            resolve_credential=lambda _ref: "secret",
            protocol=MockProtocol([{"text": "recovered-after-crash", "stop": "stop"}]),
        )
        try:
            # Unopened crashed active session MUST be rejected with 409 session-busy and remain intact!
            with pytest.raises(ServiceError) as exc_busy_del:
                await srv_crash.delete_session("S_CRASH")
            assert exc_busy_del.value.code == "session-busy"
            assert exc_busy_del.value.status == 409
            assert (crash_dir / "sessions" / "S_CRASH" / "journal.jsonl").is_file()

            # Explicit open -> recover -> settle -> close -> delete_session succeeds!
            s_rec = await srv_crash.open_session("S_CRASH")
            await s_rec.recover()
            await s_rec.when_idle(timeout_s=5.0)
            await s_rec.close()
            await srv_crash.delete_session("S_CRASH")
            assert not (crash_dir / "sessions" / "S_CRASH").exists()
        finally:
            await srv_crash.close()

        # ------------------------------------------------------------------
        # [P1-4] Startup layout mismatch detection (409 storage-layout-mismatch + lock released)
        # ------------------------------------------------------------------
        # 4a) flat -> per-session-dir
        mm_flat_dir = tmp_path / "mismatch_flat_to_psd"
        srv_f1 = create_agent_server(
            data_dir=mm_flat_dir,
            storage=StorageOptions(layout="flat"),
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([]),
        )
        s_old = await srv_f1.create_session(session_id="S_OLD", profile_id="main")
        await s_old.close()
        await srv_f1.close()

        with pytest.raises(ServiceError) as exc_mm1:
            create_agent_server(
                data_dir=mm_flat_dir,
                profiles=[profile],
                providers=[DEFAULT_PROVIDER],
                protocol=MockProtocol([]),
            )
        assert exc_mm1.value.code == "storage-layout-mismatch"
        assert exc_mm1.value.status == 409
        assert exc_mm1.value.details == {
            "constraint": "storage-layout",
            "expectedLayout": "per-session-dir",
            "detectedLayout": "flat",
        }
        # Volume lock MUST have been cleanly released -> reopening with flat succeeds immediately!
        srv_f2 = create_agent_server(
            data_dir=mm_flat_dir,
            storage=StorageOptions(layout="flat"),
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([]),
        )
        assert srv_f2.list_sessions() == ["S_OLD"]
        await srv_f2.close()

        # 4b) per-session-dir -> flat (volume & session lock scopes)
        mm_psd_dir = tmp_path / "mismatch_psd_to_flat"
        srv_p1 = create_agent_server(
            data_dir=mm_psd_dir,
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([]),
        )
        s_new = await srv_p1.create_session(session_id="S_NEW", profile_id="main")
        await s_new.close()
        await srv_p1.close()

        for scope in ("volume", "session"):
            with pytest.raises(ServiceError) as exc_mm2:
                create_agent_server(
                    data_dir=mm_psd_dir,
                    storage=StorageOptions(lock_scope=scope, layout="flat"),
                    profiles=[profile],
                    providers=[DEFAULT_PROVIDER],
                    protocol=MockProtocol([]),
                )
            assert exc_mm2.value.code == "storage-layout-mismatch"
            assert exc_mm2.value.status == 409
            assert exc_mm2.value.details == {
                "constraint": "storage-layout",
                "expectedLayout": "flat",
                "detectedLayout": "per-session-dir",
            }
        # Volume lock MUST have been cleanly released -> reopening with default per-session-dir succeeds!
        srv_p2 = create_agent_server(
            data_dir=mm_psd_dir,
            profiles=[profile],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([]),
        )
        assert srv_p2.list_sessions() == ["S_NEW"]
        await srv_p2.close()

        # ------------------------------------------------------------------
        # [P1-3] Case-insensitive filesystem aliasing defense (active 409 + closed 404)
        # ------------------------------------------------------------------
        probe_lo = tmp_path / "_ci_probe_file"
        probe_lo.write_text("probe", encoding="utf-8")
        is_case_insensitive_fs = (tmp_path / "_CI_PROBE_FILE").exists()
        if is_case_insensitive_fs:
            ci_dir = tmp_path / "case_insensitive_vol"
            srv_ci = create_agent_server(
                data_dir=ci_dir,
                storage=StorageOptions(lock_scope="volume"),
                profiles=[profile],
                providers=[DEFAULT_PROVIDER],
                protocol=MockProtocol([]),
            )
            try:
                sess_abc = await srv_ci.create_session(session_id="abc", profile_id="main")
                abc_journal = ci_dir / "sessions" / "abc" / "journal.jsonl"
                assert abc_journal.is_file()

                # While "abc" is open, case-alias "ABC" open/delete MUST fail with 409 and leave "abc" intact!
                with pytest.raises(ServiceError) as exc_ci_open:
                    await srv_ci.open_session("ABC")
                assert exc_ci_open.value.code == "session-already-open"
                assert exc_ci_open.value.status == 409
                assert exc_ci_open.value.details == {"constraint": "storage-owner", "sessionId": "ABC"}

                with pytest.raises(ServiceError) as exc_ci_del:
                    await srv_ci.delete_session("ABC")
                assert exc_ci_del.value.code == "session-already-open"
                assert exc_ci_del.value.status == 409
                assert exc_ci_del.value.details == {"constraint": "storage-owner", "sessionId": "ABC"}

                assert sess_abc.view()["sessionId"] == "abc"
                assert abc_journal.is_file()

                # After closing "abc", case-alias "ABC" open/delete/fork MUST return 404 session-not-found!
                await sess_abc.close()
                for op in (
                    lambda: srv_ci.open_session("ABC"),
                    lambda: srv_ci.delete_session("ABC"),
                    lambda: srv_ci.fork_session("ABC", new_session_id="FORK_ALIAS_FAIL"),
                ):
                    with pytest.raises(ServiceError) as exc_ci_nf:
                        await op()
                    assert exc_ci_nf.value.code == "session-not-found"
                    assert exc_ci_nf.value.status == 404

                # Canonical "abc" remains completely intact and reopens cleanly!
                reopened_abc = await srv_ci.open_session("abc")
                assert reopened_abc.view()["sessionId"] == "abc"
                await reopened_abc.close()
            finally:
                await srv_ci.close()

    asyncio.run(run())


def test_volume_lock_close_explicitly_unlocks_under_duplicated_fd(tmp_path: Path) -> None:
    """Explicit flock(LOCK_UN) before close() prevents 409 when a concurrent fork..execve holds f_count=2."""
    if os.name == "nt":
        pytest.skip("POSIX flock open-file-description duplication test")
    from solaris_agent.storage.lock import VolumeLock

    lk = VolumeLock(tmp_path)
    assert lk._handle is not None
    dup_fd = os.dup(lk._handle.fileno())
    try:
        lk.close()
        # Even while dup_fd still holds the old open file description (f_count == 1),
        # explicit LOCK_UN must have released the kernel flock immediately.
        lk2 = VolumeLock(tmp_path)
        lk2.close()
    finally:
        os.close(dup_fd)
