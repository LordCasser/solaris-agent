"""Adversarial verification suite for Solaris Agent v0.11.0 (Python):
- Unified in-memory SkillLoader, multi-root merge, lenient/strict semantics, coalescing single-flight reload,
  lock-free on_reload, debounced lstat watcher (incl. bundled resources), 1-to-1 binding, 409 skill-loader-managed,
  zero .skill-blobs/ and zero skills.json, declarative Profile.knowledge selectors, 4-way explicit validation,
  Turn-Start snapshot pinning, and 15th WatchStream event `skills_changed`.
- Session.update_metadata (top-level merge-patch preserving nested null, 16 KiB limit, zero-write no-op,
  touch_updated_at, active-turn & drifted-session support, strict isolation from Conversation.metadata),
  Session.view() metadata + updatedAt, standardized rewind() forkNode preserving live session globals,
  and fork_session() metadata isolation.
- Complete read-only trajectory reads across Session & SessionInspector: branches(), turns(cid, branch_id=...),
  tool_facts(branch_id=...), read_artifact(ref, branch_id=..., offset=..., limit=...) with strict precedence,
  non-node accounting RequestMeta timeline-interval branch isolation, inline image anti-pollution,
  symlink/tamper pre-slice SHA-256 verification, and INDEX_VERSION = 7 auto-rebuild.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
from pathlib import Path
import threading
import time
from typing import Any

import pytest

from solaris_agent import (
    SESSION_SCHEMA_VERSION,
    ServiceError,
    SessionInspector,
    SkillDefinition,
    SkillLoader,
    SpawnResolution,
    StorageOptions,
    __version__,
    create_agent_server,
    create_skill_loader,
    define_profile,
    define_tool,
)
from solaris_agent.storage.journal_index import INDEX_VERSION
from solaris_agent.storage.layout import session_paths_of


DEFAULT_PROVIDER: dict[str, Any] = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://api.example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "k"},
    "models": [
        {"id": "fast", "contextTokens": 64_000, "maxOutputTokens": 8_000, "inputModalities": ["text", "image"]},
    ],
}


class ScriptProtocol:
    """Deterministic offline protocol supporting callable or list script."""

    def __init__(self, script: Any) -> None:
        self._script = script
        self._idx = 0
        self.requests: list[dict[str, Any]] = []

    async def stream(self, req: dict[str, Any]):
        self.requests.append(req)
        if callable(self._script):
            item = self._script(req)
            if asyncio.iscoroutine(item):
                item = await item
        else:
            item = self._script[self._idx] if self._idx < len(self._script) else {"text": "ok", "stop": "stop"}
            self._idx += 1
        text = item.get("text", "")
        blocks = item.get("blocks")
        if blocks is None:
            blocks = [{"type": "text", "text": text}] if text else []
        yield {
            "type": "result",
            "text": text,
            "blocks": blocks,
            "stop": item.get("stop", "stop"),
            **({"toolCalls": item["toolCalls"]} if item.get("toolCalls") else {}),
            "usage": item.get("usage", {"input": 10, "output": 5}),
        }


def _write_skill(
    root: Path,
    skill_id: str,
    markdown: str,
    *,
    resources: dict[str, str] | None = None,
) -> Path:
    sdir = root.joinpath(*skill_id.split("/"))
    sdir.mkdir(parents=True, exist_ok=True)
    md = sdir / "SKILL.md"
    md.write_text(markdown, encoding="utf-8")
    if resources:
        for rel, content in resources.items():
            rp = sdir.joinpath(*rel.split("/"))
            rp.parent.mkdir(parents=True, exist_ok=True)
            rp.write_text(content, encoding="utf-8")
    return md


async def _wait_for(predicate, *, timeout: float = 4.0, interval: float = 0.02) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(interval)
    assert predicate(), "timed out waiting for condition"


# ---------------------------------------------------------------------------
# 1. SkillLoader standalone: merge order, on_duplicate, lenient/strict,
#    reads, coalescing single-flight reload, lock-free on_reload, close()
# ---------------------------------------------------------------------------


def test_v0_11_0_skill_loader_standalone_merge_errors_reads_and_coalescing(tmp_path: Path):
    async def run():
        assert __version__ == "2.0.1"
        assert SESSION_SCHEMA_VERSION == 8
        assert INDEX_VERSION == 10

        # Invalid watch bounds -> 400 invalid-server-config
        for bad_watch in (
            "yes",
            {"enabled": "true"},
            {"pollIntervalMs": 49},
            {"pollIntervalMs": 0},
            {"pollIntervalMs": True},
            {"debounceMs": -1},
            {"debounceMs": False},
            {"unknownFlag": True},
        ):
            with pytest.raises(ServiceError) as ei:
                create_skill_loader(roots=[], watch=bad_watch)  # type: ignore[arg-type]
            assert ei.value.code == "invalid-server-config" and ei.value.status == 400

        r1 = tmp_path / "r1"
        r2 = tmp_path / "r2"
        missing_root = tmp_path / "does_not_exist"
        _write_skill(r1, "domain/a", "---\nname: a\ndescription: R1 A\n---\nBody R1 A\n")
        _write_skill(r2, "domain/a", "---\nname: a\ndescription: R2 A\n---\nBody R2 A\n")
        _write_skill(r2, "domain/b", "---\nname: b\ndescription: R2 B\n---\nBody R2 B\n")
        _write_skill(r2, "ops/bad", "---\nname: bad\n---\nMissing description!\n")

        static_dup = {"id": "domain/b", "description": "Static B", "body": "Body Static B", "filePath": "/secret/path"}
        static_only = {"id": "static/s1", "description": "Static S1", "body": "Body S1", "rootDir": "/secret/root"}

        # Default lenient + first-wins + transform + static_skills merge order
        loader = create_skill_loader(
            roots=[r1, r2, missing_root],
            static_skills=[static_dup, static_only],
            transform=lambda discovered, _diags: [
                s for s in discovered if s.id != "never/matched"
            ],
        )
        assert isinstance(loader, SkillLoader)
        try:
            # Deterministic ASCII sorted IDs, first-wins kept R1 A and R2 B, skipped corrupt ops/bad
            summaries = loader.skills()
            assert [s["id"] for s in summaries] == ["domain/a", "domain/b", "static/s1"]
            assert summaries[0]["description"] == "R1 A"
            assert summaries[1]["description"] == "R2 B"
            for s in summaries:
                assert "body" not in s and "filePath" not in s and "rootDir" not in s and "skillDir" not in s

            # prefix filtering + 400 invalid-skill-id on bad prefixes
            assert [s["id"] for s in loader.skills(prefix="domain/")] == ["domain/a", "domain/b"]
            assert [s["id"] for s in loader.skills(prefix="static/")] == ["static/s1"]
            for bad_prefix in ("../x", "/abs", "a//b", "a*", "domain\\a", "非ASCII/", "a/b/c/d/e/f/g/h/i", "a" * 129):
                with pytest.raises(ServiceError) as ei_p:
                    loader.skills(prefix=bad_prefix)
                assert ei_p.value.code == "invalid-skill-id" and ei_p.value.status == 400

            # get() returns independent frozen SkillDefinition with zero host paths, and None on invalid/missing
            got_a = loader.get("domain/a")
            assert got_a is not None and got_a.body.strip() == "Body R1 A"
            assert not hasattr(got_a, "file_path") and not hasattr(got_a, "root_dir") and not hasattr(got_a, "skill_dir")
            assert loader.get("../escape") is None
            assert loader.get("missing/id") is None

            # diagnostics contains root-not-found, duplicate-skill-id, and invalid corrupt file
            diag_codes = {d.code for d in loader.diagnostics()}
            assert "root-not-found" in diag_codes
            assert "duplicate-skill-id" in diag_codes
            assert any(d.severity == "error" for d in loader.diagnostics())

            # on_duplicate='last-wins' keeps R2 A and Static B
            loader_lw = create_skill_loader(
                roots=[r1, r2],
                static_skills=[static_dup],
                discover_options={"onDuplicate": "last-wins"},
            )
            assert loader_lw.get("domain/a").body.strip() == "Body R2 A"
            assert loader_lw.get("domain/b").body.strip() == "Body Static B"
            await loader_lw.close()

            # on_duplicate='error' fails on init when duplicates exist
            with pytest.raises(ServiceError) as ei_dup:
                create_skill_loader(roots=[r1, r2], discover_options={"onDuplicate": "error"})
            assert ei_dup.value.status == 400

            # strict mode fails on corrupt file, while missing_root alone is non-fatal warning even in strict!
            with pytest.raises(ServiceError) as ei_strict:
                create_skill_loader(roots=[r2], discover_options={"validation": "strict"})
            assert ei_strict.value.status == 400

            loader_strict = create_skill_loader(
                roots=[r1, missing_root],
                discover_options={"validation": "strict"},
            )
            assert [s["id"] for s in loader_strict.skills()] == ["domain/a"]
            # Corrupting a file in r1 during strict reload() raises AND preserves previous snapshot!
            _write_skill(r1, "domain/broken", "---\nname: broken\n---\nNo description\n")
            with pytest.raises(ServiceError):
                await loader_strict.reload()
            assert [s["id"] for s in loader_strict.skills()] == ["domain/a"]
            assert any(d.severity == "error" for d in loader_strict.diagnostics())
            # Clean up broken file -> reload recovers
            (r1 / "domain" / "broken" / "SKILL.md").unlink()
            (r1 / "domain" / "broken").rmdir()
            rec_res = await loader_strict.reload()
            assert rec_res["changed"] is False
            assert "generation" not in rec_res
            await loader_strict.close()

            # Fatal transform error on init fails; fatal transform error on reload preserves snapshot
            should_fail = [False]

            def flaky_transform(discovered, _diags):
                if should_fail[0]:
                    raise RuntimeError("boom-transform")
                return discovered

            loader_tr = create_skill_loader(roots=[r1], transform=flaky_transform)
            assert [s["id"] for s in loader_tr.skills()] == ["domain/a"]
            should_fail[0] = True
            with pytest.raises(ServiceError) as ei_tr:
                await loader_tr.reload()
            assert ei_tr.value.code == "invalid-skill" and ei_tr.value.status == 400
            assert [s["id"] for s in loader_tr.skills()] == ["domain/a"]
            await loader_tr.close()

            # Coalescing single-flight reload() + lock-free on_reload reentrancy
            scan_count = 0
            reload_events: list[dict[str, Any]] = []
            reentrant_ok = [False]

            def slow_transform(discovered, _diags):
                nonlocal scan_count
                scan_count += 1
                if scan_count > 1:
                    time.sleep(0.08)
                return discovered

            async def on_reload_cb(ev: dict[str, Any]) -> None:
                reload_events.append(ev)
                assert "generation" not in ev  # standalone loader -> never has generation
                # Lock-free: calling read methods and triggering reload inside on_reload MUST NOT deadlock!
                assert len(loader_coal.skills()) >= 1
                reentrant_ok[0] = True

            loader_coal = create_skill_loader(
                roots=[r1],
                transform=slow_transform,
                on_reload=on_reload_cb,
            )
            assert scan_count == 1
            _write_skill(r1, "domain/a", "---\nname: a\ndescription: R1 A\n---\nBody R1 A v2\n")
            results = await asyncio.gather(*[loader_coal.reload() for _ in range(5)])
            # 1 initial scan + at most 2 coalesced scans (active + 1 trailing)
            assert scan_count <= 3
            assert any(r["changed"] is True for r in results)
            assert reentrant_ok[0] is True
            assert loader_coal.get("domain/a").body.strip() == "Body R1 A v2"

            # Close is idempotent; reload after close -> 503 loader-closed; reads still return frozen snapshot!
            await loader_coal.close()
            await loader_coal.close()
            with pytest.raises(ServiceError) as ei_cl:
                await loader_coal.reload()
            assert ei_cl.value.code == "loader-closed" and ei_cl.value.status == 503
            assert loader_coal.get("domain/a").body.strip() == "Body R1 A v2"
            assert [s["id"] for s in loader_coal.skills()] == ["domain/a"]
        finally:
            await loader.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 2. SkillLoader debounced watcher, 1-to-1 binding, 409 skill-loader-managed,
#    skills_changed WatchStream event, and clean server.close() unbinding
# ---------------------------------------------------------------------------


def test_v0_11_0_skill_loader_watch_binding_and_skills_changed(tmp_path: Path):
    async def run():
        skills_root = tmp_path / "watched_skills"
        skills_root.mkdir()
        _write_skill(
            skills_root,
            "domain/alpha",
            "---\nname: alpha\ndescription: Alpha v1\n---\nAlpha body v1\n",
            resources={"references/guide.md": "Guide v1"},
        )
        _write_skill(
            skills_root,
            "ops/beta",
            "---\nname: beta\ndescription: Beta v1\n---\nBeta body v1\n",
        )

        # Standalone watcher detects edits even without AgentServer
        standalone_events: list[dict[str, Any]] = []
        standalone_loader = create_skill_loader(
            roots=[skills_root],
            watch={"enabled": True, "pollIntervalMs": 50, "debounceMs": 50},
            on_reload=lambda ev: standalone_events.append(ev),
        )
        try:
            await asyncio.sleep(0.08)
            _write_skill(
                skills_root,
                "domain/alpha",
                "---\nname: alpha\ndescription: Alpha v1\n---\nAlpha body v1\n",
                resources={"references/guide.md": "Guide v2 UPDATED"},
            )
            await _wait_for(lambda: any(e.get("changed") is True for e in standalone_events), timeout=4.0)
            assert all("generation" not in e for e in standalone_events)
        finally:
            await standalone_loader.close()

        # Server binding validation:
        # 1) both skills and skill_loader -> 400 invalid-server-config
        p_domain = define_profile(
            id="dom",
            instructions="Domain",
            models={"default": "prov/fast"},
            knowledge={"defaultSkills": ["domain/alpha"], "allowedSkills": ["domain/*"]},
            delegation={"allowedProfiles": ["dom", "ops"], "maxDepth": 2, "maxOpenChildren": 4},
        )
        p_ops = define_profile(
            id="ops",
            instructions="Ops",
            models={"default": "prov/fast"},
            knowledge={"allowedSkills": ["ops/*"]},
        )

        # Already-closed loader -> 400 invalid-server-config
        with pytest.raises(ServiceError) as ei_closed:
            create_agent_server(
                data_dir=tmp_path / "closed_bind",
                profiles=[p_domain, p_ops],
                providers=[DEFAULT_PROVIDER],
                skill_loader=standalone_loader,
            )
        assert ei_closed.value.code == "invalid-server-config" and ei_closed.value.status == 400

        reload_events: list[dict[str, Any]] = []
        srv_box: list[Any] = []

        async def on_bound_reload(ev: dict[str, Any]) -> None:
            reload_events.append(ev)
            # Lock-free: calling server.update_surface(workspace_instructions=...) inside on_reload MUST NOT deadlock!
            if srv_box and ev.get("changed") and "generation" in ev:
                await srv_box[0].update_surface(workspace_instructions=f"gen-{ev['generation']}")

        loader = create_skill_loader(
            roots=[skills_root],
            watch={"enabled": True, "pollIntervalMs": 50, "debounceMs": 50},
            on_reload=on_bound_reload,
        )

        # Passing both skills and skill_loader -> 400 invalid-server-config (and loader stays unbound!)
        with pytest.raises(ServiceError) as ei_both:
            create_agent_server(
                data_dir=tmp_path / "both_err",
                profiles=[p_domain, p_ops],
                providers=[DEFAULT_PROVIDER],
                skills=[{"id": "x/y", "description": "d", "body": "b"}],
                skill_loader=loader,
            )
        assert ei_both.value.code == "invalid-server-config" and ei_both.value.status == 400

        # Failed startup (storage layout mismatch) MUST NOT bind loader!
        mismatch_dir = tmp_path / "mismatch"
        (mismatch_dir / "sessions").mkdir(parents=True)
        (mismatch_dir / "sessions" / "legacy.jsonl").write_text("{}\n", encoding="utf-8")
        with pytest.raises(ServiceError) as ei_mm:
            create_agent_server(
                data_dir=mismatch_dir,
                profiles=[p_domain, p_ops],
                providers=[DEFAULT_PROVIDER],
                skill_loader=loader,
            )
        assert ei_mm.value.code == "storage-layout-mismatch" and ei_mm.value.status == 409

        # Now bind loader cleanly to a real AgentServer
        data_dir = tmp_path / "srv_data"
        proto = ScriptProtocol(lambda _r: {"text": "ok", "stop": "stop"})
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[p_domain, p_ops],
            providers=[DEFAULT_PROVIDER],
            skill_loader=loader,
            protocol=proto,
        )
        srv_box.append(srv)

        # Second AgentServer trying to bind same loader -> 400 invalid-server-config
        with pytest.raises(ServiceError) as ei_dup_bind:
            create_agent_server(
                data_dir=tmp_path / "srv_data_2",
                profiles=[p_domain, p_ops],
                providers=[DEFAULT_PROVIDER],
                skill_loader=loader,
            )
        assert ei_dup_bind.value.code == "invalid-server-config" and ei_dup_bind.value.status == 400

        try:
            # Single-writer ownership: direct update_surface(skills=...) -> 409 skill-loader-managed
            with pytest.raises(ServiceError) as ei_managed:
                await srv.update_surface(skills=[])
            assert ei_managed.value.code == "skill-loader-managed" and ei_managed.value.status == 409

            sess = await srv.create_session(session_id="s-watch", profile_id="dom")
            assert not (data_dir / ".skill-blobs").exists()
            assert not (data_dir / "sessions" / "s-watch" / "skills.json").exists()

            c_eph = await sess.conversations.create(
                profile_id="dom",
                parent_id="main",
                conversation_id="c_eph",
                retention="ephemeral",
            )
            c_ops = await sess.conversations.create(
                profile_id="ops",
                parent_id="main",
                conversation_id="c_ops",
            )
            c_closed = await sess.conversations.create(
                profile_id="dom",
                parent_id="main",
                conversation_id="c_closed",
            )
            await c_closed.terminate()

            # Subscribe WatchStream for the whole session
            stream = sess.watch()
            collected: list[dict[str, Any]] = []
            observed_on_skills_changed: list[tuple[list[str], str | None, bool]] = []

            async def _drain() -> None:
                try:
                    async for ev in stream:
                        if ev.get("type") == "skills_changed" and "domain/new" in ev.get("addedSkills", ()):
                            # [P1-R2-1] Sample BOTH server & loader synchronously upon WatchStream receipt!
                            srv_ids = [s["id"] for s in srv.list_skills()]
                            ldr_alpha = loader.get("domain/alpha")
                            ldr_new = loader.get("domain/new")
                            observed_on_skills_changed.append(
                                (
                                    srv_ids,
                                    ldr_alpha.body if ldr_alpha is not None else None,
                                    ldr_new is not None,
                                )
                            )
                        collected.append(ev)
                except Exception:
                    pass

            drain_task = asyncio.create_task(_drain())
            await _wait_for(lambda: any(e["type"] == "snapshot" for e in collected))

            # 1) Add domain/new + update domain/alpha via disk watcher
            _write_skill(skills_root, "domain/new", "---\nname: new\ndescription: New skill\n---\nNew body\n")
            _write_skill(
                skills_root,
                "domain/alpha",
                "---\nname: alpha\ndescription: Alpha v2 DESC\n---\nAlpha body v2\n",
                resources={"references/guide.md": "Guide v2 UPDATED"},
            )
            await _wait_for(
                lambda: any(
                    e["type"] == "skills_changed"
                    and e["conversationId"] == "main"
                    and "domain/new" in e["addedSkills"]
                    for e in collected
                ),
                timeout=5.0,
            )
            # [P1-R2-1] Zero torn-read window: at exact WatchStream(skills_changed) receipt,
            # BOTH srv.list_skills() AND loader.get(...) already return V2 atomically!
            assert observed_on_skills_changed
            for srv_ids, ldr_alpha_body, ldr_has_new in observed_on_skills_changed:
                assert "domain/new" in srv_ids
                assert ldr_has_new is True
                assert ldr_alpha_body == "Alpha body v2"
            # Both main and c_eph received skills_changed; c_ops and c_closed received ZERO!
            sc_events = [e for e in collected if e["type"] == "skills_changed"]
            cids_notified = {e["conversationId"] for e in sc_events}
            assert "main" in cids_notified and "c_eph" in cids_notified
            assert "c_ops" not in cids_notified and "c_closed" not in cids_notified
            for e in sc_events:
                assert e["addedSkills"] == sorted(e["addedSkills"])
                assert e["removedSkills"] == sorted(e["removedSkills"])
                assert e["updatedSkills"] == sorted(e["updatedSkills"])
                assert "body" not in e and "filePath" not in e
            # [P2-R2-1] on_reload dispatches lock-free after sink.apply_skills() & _active_pass release
            await _wait_for(lambda: any("generation" in e for e in reload_events), timeout=3.0)

            # 2) Write a half-edited corrupt file -> watcher stays alive, records diagnostic, keeps valid skills!
            _write_skill(skills_root, "domain/broken", "---\nname: broken\n---\nNo desc\n")
            await _wait_for(lambda: any(d.severity == "error" for d in loader.diagnostics()), timeout=4.0)
            assert loader.get("domain/alpha") is not None

            # 3) Delete domain/new from disk -> smooth removal event, NO 400/409!
            (skills_root / "domain" / "new" / "SKILL.md").unlink()
            (skills_root / "domain" / "new").rmdir()
            await _wait_for(
                lambda: any(
                    e["type"] == "skills_changed"
                    and e["conversationId"] == "main"
                    and "domain/new" in e["removedSkills"]
                    for e in collected
                ),
                timeout=5.0,
            )

            # 4) Profile permission update via update_surface(profiles=...) ALSO emits skills_changed to c_ops!
            p_ops_expanded = define_profile(
                id="ops",
                instructions="Ops",
                models={"default": "prov/fast"},
                knowledge={"allowedSkills": ["ops/*", "domain/*"]},
            )
            upd = await srv.update_surface(profiles=[p_domain, p_ops_expanded])
            assert upd["changed"] is True
            await _wait_for(
                lambda: any(
                    e["type"] == "skills_changed"
                    and e["conversationId"] == "c_ops"
                    and "domain/alpha" in e["addedSkills"]
                    for e in collected
                ),
                timeout=3.0,
            )

            stream.close()
            await drain_task
            await sess.close()
        finally:
            await srv.close()

        # After server.close(), loader is unbound and watcher is stopped; standalone reload() still works
        # without pushing to the closed server (and omits generation)!
        res_after = await loader.reload()
        assert "generation" not in res_after
        await loader.close()

        # Strict watcher error resilience: catches fatal error, keeps previous snapshot, calls on_reload({error})
        strict_root = tmp_path / "strict_watch"
        strict_root.mkdir()
        _write_skill(strict_root, "s/ok", "---\nname: ok\ndescription: OK\n---\nOK body\n")
        strict_events: list[dict[str, Any]] = []
        strict_loader = create_skill_loader(
            roots=[strict_root],
            discover_options={"validation": "strict"},
            watch={"enabled": True, "pollIntervalMs": 50, "debounceMs": 50},
            on_reload=lambda ev: strict_events.append(ev),
        )
        try:
            await asyncio.sleep(0.08)
            _write_skill(strict_root, "s/bad", "---\nname: bad\n---\nMissing desc\n")
            await _wait_for(lambda: any("error" in e for e in strict_events), timeout=4.0)
            err_ev = next(e for e in strict_events if "error" in e)
            assert err_ev["changed"] is False and "generation" not in err_ev
            assert strict_loader.get("s/ok") is not None
            # Fix corrupt file -> watcher still alive and recovers!
            _write_skill(strict_root, "s/bad", "---\nname: bad\ndescription: Fixed\n---\nFixed body\n")
            await _wait_for(lambda: strict_loader.get("s/bad") is not None, timeout=4.0)
        finally:
            await strict_loader.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 3. Declarative selectors, 4-way validation across 5 entry points,
#    queued directive drain after deletion, Turn-Start pinning, legacy cleanup
# ---------------------------------------------------------------------------


def test_v0_11_0_live_skills_4way_validation_turn_pinning_and_legacy_cleanup(tmp_path: Path):
    async def run():
        skills_dir = tmp_path / "sk"
        _write_skill(skills_dir, "domain/a", "---\nname: a\ndescription: A\n---\nBODY_A_V1\n")
        _write_skill(skills_dir, "domain/b", "---\nname: b\ndescription: B\n---\nBODY_B_V1\n")
        _write_skill(skills_dir, "ops/secret", "---\nname: secret\ndescription: Secret\n---\nBODY_SECRET\n")

        loader = create_skill_loader(roots=[skills_dir])
        gate_entered = asyncio.Event()
        gate_release = asyncio.Event()

        async def slow_tool(_args, _ctx):
            gate_entered.set()
            await gate_release.wait()
            return {"ok": True}

        t_wait = define_tool(name="wait_gate", description="Wait", parameters={"type": "object"}, execute=slow_tool)

        # Profile references a NOT-YET-CREATED defaultSkill `domain/future` -> allowed at startup!
        p_main = define_profile(
            id="main",
            instructions="Main",
            models={"default": "prov/fast"},
            tools=["wait_gate"],
            knowledge={"defaultSkills": ["domain/a", "domain/future"], "allowedSkills": ["domain/*"]},
            delegation={"allowedProfiles": ["child"], "maxDepth": 2, "maxOpenChildren": 4, "inheritSkills": "intersect"},
        )
        p_child = define_profile(
            id="child",
            instructions="Child",
            models={"default": "prov/fast"},
            knowledge={"defaultSkills": [], "allowedSkills": ["domain/*"]},
        )

        hook_override_skills: list[Any] = [None]

        def resolve_spawn_fn(_ctx):
            if hook_override_skills[0] is not None:
                return SpawnResolution(skills=hook_override_skills[0])
            return None

        seen_systems: list[str] = []

        def proto_script(req):
            msgs = req["payload"]["messages"]
            seen_systems.append(msgs[0]["content"])
            u_idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
            user_txt = msgs[u_idx]["content"]
            has_tool = any(m["role"] == "tool" for m in msgs[u_idx + 1 :])
            if has_tool:
                return {"text": "done-after-tool", "stop": "stop"}
            if user_txt == "MID_TURN":
                return {"stop": "tools", "toolCalls": [{"id": "w1", "name": "wait_gate", "arguments": "{}"}]}
            if user_txt == "SPAWN_BAD_UNREG":
                return {"stop": "tools", "toolCalls": [{"id": "s1", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "child", "skills": ["domain/missing"]})}]}
            if user_txt == "SPAWN_BAD_DISALLOW":
                return {"stop": "tools", "toolCalls": [{"id": "s2", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "child", "skills": ["ops/secret"]})}]}
            if user_txt == "SPAWN_BAD_ID":
                return {"stop": "tools", "toolCalls": [{"id": "s3", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "child", "skills": ["../bad"]})}]}
            if user_txt == "SPAWN_HOOK":
                return {"stop": "tools", "toolCalls": [{"id": "s4", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "child"})}]}
            if user_txt == "SPAWN_INTERSECT":
                return {"stop": "tools", "toolCalls": [{"id": "s5", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "child", "conversationId": "c_int"})}]}
            if user_txt == "LOAD_SECRET":
                return {"stop": "tools", "toolCalls": [{"id": "ls1", "name": "load_skill", "arguments": json.dumps({"id": "ops/secret"})}]}
            return {"text": "ok", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path / "data",
            profiles=[p_main, p_child],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_wait],
            skill_loader=loader,
            resolve_spawn=resolve_spawn_fn,
            protocol=ScriptProtocol(proto_script),
        )
        try:
            # 1) 4-way validation on create_session
            for bad_val, expected_code in (
                ("domain/a", "invalid-input"),
                (["../escape"], "invalid-skill-id"),
                (["domain/nonexistent"], "skill-not-registered"),
                (["ops/secret"], "skill-not-allowed"),
            ):
                with pytest.raises(ServiceError) as ei:
                    await srv.create_session(profile_id="main", skills=bad_val)  # type: ignore[arg-type]
                assert ei.value.code == expected_code and ei.value.status == 400

            # Omitted skills resolves defaultSkills ∩ live_surface = ["domain/a"] (gracefully skips domain/future!)
            sess = await srv.create_session(session_id="s-val", profile_id="main")
            assert sess.conversations.foreground().record()["activeBinding"]["loadedSkills"] == ["domain/a"]

            # 2) 4-way validation on conversations.create
            for bad_val, expected_code in (
                (123, "invalid-input"),
                (["bad//id"], "invalid-skill-id"),
                (["domain/nonexistent"], "skill-not-registered"),
                (["ops/secret"], "skill-not-allowed"),
            ):
                with pytest.raises(ServiceError) as ei:
                    await sess.conversations.create(profile_id="child", parent_id="main", skills=bad_val)  # type: ignore[arg-type]
                assert ei.value.code == expected_code and ei.value.status == 400

            # 3) 4-way validation on Directive({type: "skills"})
            for bad_val, expected_code in (
                ("domain/a", "invalid-input"),
                (["../bad"], "invalid-skill-id"),
                (["domain/nonexistent"], "skill-not-registered"),
                (["ops/secret"], "skill-not-allowed"),
            ):
                with pytest.raises(ServiceError) as ei:
                    await sess.directive("followUp", [{"type": "skills", "skills": bad_val}])
                assert ei.value.code == expected_code and ei.value.status == 400

            # 4) 4-way validation on conversation_spawn & resolve_spawn().skills + load_skill permission guard
            await sess.submit("SPAWN_BAD_UNREG")
            await sess.when_idle()
            assert sess.tool_facts("main")[-1]["error"]["code"] == "skill-not-registered"

            await sess.submit("SPAWN_BAD_DISALLOW")
            await sess.when_idle()
            assert sess.tool_facts("main")[-1]["error"]["code"] == "skill-not-allowed"

            await sess.submit("SPAWN_BAD_ID")
            await sess.when_idle()
            assert sess.tool_facts("main")[-1]["error"]["code"] == "invalid-arguments"

            hook_override_skills[0] = ["domain/missing"]
            await sess.submit("SPAWN_HOOK")
            await sess.when_idle()
            assert sess.tool_facts("main")[-1]["error"]["code"] == "skill-not-registered"

            hook_override_skills[0] = ["ops/secret"]
            await sess.submit("SPAWN_HOOK")
            await sess.when_idle()
            assert sess.tool_facts("main")[-1]["error"]["code"] == "skill-not-allowed"
            hook_override_skills[0] = None

            await sess.submit("LOAD_SECRET")
            await sess.when_idle()
            assert sess.tool_facts("main")[-1]["error"]["code"] == "skill-not-found"

            # 5) Turn-Start pinning + queued PendingDirective({type: "skills"}) drained AFTER skill deletion!
            await sess.submit("MID_TURN")
            await asyncio.wait_for(gate_entered.wait(), timeout=3.0)

            # Queue a followUp pinning domain/b BEFORE deleting domain/b from disk!
            await sess.directive(
                "followUp",
                [{"type": "skills", "skills": ["domain/b"]}, {"type": "message", "content": "AFTER_DEL"}],
            )
            # Now edit domain/a AND delete domain/b from disk, reload loader mid-turn!
            _write_skill(skills_dir, "domain/a", "---\nname: a\ndescription: A\n---\nBODY_A_V2\n")
            (skills_dir / "domain" / "b" / "SKILL.md").unlink()
            (skills_dir / "domain" / "b").rmdir()
            await loader.reload()

            sys_before_release = len(seen_systems)
            gate_release.set()
            await sess.when_idle(timeout_s=5.0)
            # Step 2 of MID_TURN still saw Turn-Start pinned BODY_A_V1 (KV Cache safe!)
            assert "BODY_A_V1" in seen_systems[sys_before_release]
            assert "BODY_A_V2" not in seen_systems[sys_before_release]
            # Queued followUp drained cleanly: activeBinding has ["domain/b"], Layer 3 smoothly skipped deleted domain/b!
            assert sess.conversations.foreground().record()["activeBinding"]["loadedSkills"] == ["domain/b"]
            assert "BODY_B_V1" not in seen_systems[-1]

            # Restore domain/b on disk -> next turn automatically renders BODY_B_RESTORED without journal rewrite!
            _write_skill(skills_dir, "domain/b", "---\nname: b\ndescription: B\n---\nBODY_B_RESTORED\n")
            await loader.reload()
            await sess.submit("AFTER_RESTORE")
            await sess.when_idle()
            assert "BODY_B_RESTORED" in seen_systems[-1]

            # inheritSkills: "intersect" filters by live_catalog ∩ child_allowed_skills
            await sess.submit("SPAWN_INTERSECT")
            await sess.when_idle()
            assert sess.conversations.get("c_int").record()["activeBinding"]["loadedSkills"] == ["domain/b"]
            await sess.close()
        finally:
            await srv.close()
            await loader.close()

        # 6) Flat layout legacy <sid>.skills.json ignored on open and cleaned up best-effort on delete_session
        flat_storage = StorageOptions(layout="flat")
        srv_flat = create_agent_server(
            data_dir=tmp_path / "flat_vol",
            storage=flat_storage,
            profiles=[define_profile(id="p", instructions="P", models={"default": "prov/fast"})],
            providers=[DEFAULT_PROVIDER],
        )
        try:
            sf = await srv_flat.create_session(session_id="s-flat", profile_id="p")
            await sf.close()
            fpaths = session_paths_of(tmp_path / "flat_vol", flat_storage, "s-flat")
            legacy_skills = fpaths.journal_path.with_name("s-flat.skills.json")
            legacy_skills.write_text('{"version": 2, "corrupt": true', encoding="utf-8")
            sf_reopen = await srv_flat.open_session("s-flat")
            assert sf_reopen.view()["sessionId"] == "s-flat"
            await sf_reopen.close()
            await srv_flat.delete_session("s-flat")
            assert not legacy_skills.exists()
        finally:
            await srv_flat.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 4. Session.update_metadata, Session.view(), standardized rewind() forkNode,
#    and fork_session() metadata isolation
# ---------------------------------------------------------------------------


def test_v0_11_0_update_metadata_view_rewind_fork_and_summaries(tmp_path: Path):
    async def run():
        gate_entered = asyncio.Event()
        gate_release = asyncio.Event()

        async def hold_tool(_a, _c):
            gate_entered.set()
            await gate_release.wait()
            return {"held": True}

        t_hold = define_tool(name="hold", description="Hold", parameters={"type": "object"}, execute=hold_tool)
        p_main = define_profile(
            id="main",
            instructions="Main",
            models={"default": "prov/fast"},
            tools=["hold"],
            delegation={"allowedProfiles": ["child"], "maxDepth": 2, "maxOpenChildren": 4},
        )
        p_child = define_profile(id="child", instructions="Child", models={"default": "prov/fast"})

        def proto_script(req):
            msgs = req["payload"]["messages"]
            u_idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
            has_tool = any(m["role"] == "tool" for m in msgs[u_idx + 1 :])
            if not has_tool and msgs[u_idx]["content"] == "HOLD_TURN":
                return {"stop": "tools", "toolCalls": [{"id": "h1", "name": "hold", "arguments": "{}"}]}
            return {"text": f"reply:{msgs[u_idx]['content']}", "stop": "stop"}

        data_dir = tmp_path / "meta_vol"
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[p_main, p_child],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_hold],
            protocol=ScriptProtocol(proto_script),
        )
        try:
            sess = await srv.create_session(
                session_id="s-meta",
                profile_id="main",
                metadata={"tenantId": "t-1", "title": "Old"},
            )
            # Session.view() returns metadata + derived updatedAt
            v0 = sess.view()
            assert v0["metadata"] == {"tenantId": "t-1", "title": "Old"}
            assert isinstance(v0["updatedAt"], str) and v0["updatedAt"]

            # Input validation -> 400 invalid-input
            for bad_patch in ([], "str", 42, None, {"x": float("nan")}, {"x": float("inf")}, {"s": "\ud800"}, {1: "a"}):
                with pytest.raises(ServiceError) as ei:
                    await sess.update_metadata(bad_patch)  # type: ignore[arg-type]
                assert ei.value.code == "invalid-input" and ei.value.status == 400

            with pytest.raises(ServiceError) as ei_big:
                await sess.update_metadata({"big": "x" * 16_400})
            assert ei_big.value.code == "invalid-input" and ei_big.value.status == 400
            assert (ei_big.value.details or {}).get("maxBytes") == 16_384

            # Turn 1 -> safe point P1
            await sess.submit("T1")
            await sess.when_idle()
            sp1 = sess.safe_points()[-1]["pointId"]

            # WatchStream must receive ZERO events from update_metadata!
            stream = sess.watch()
            watch_events: list[dict[str, Any]] = []

            async def _collect():
                try:
                    async for ev in stream:
                        watch_events.append(ev)
                except Exception:
                    pass

            wtask = asyncio.create_task(_collect())
            await _wait_for(lambda: any(e["type"] == "snapshot" for e in watch_events))
            watch_events.clear()

            # Top-level merge-patch preserving nested None; updatedAt untouched when touch_updated_at=False
            sp_count_before = len(sess.safe_points())
            upd_at_before = sess.view()["updatedAt"]
            seq_before = sess._journal.seq
            res1 = await sess.update_metadata({"title": "New", "nested": {"keepNull": None}})
            assert res1 == {"tenantId": "t-1", "title": "New", "nested": {"keepNull": None}}
            assert sess._journal.seq == seq_before + 1
            assert len(sess.safe_points()) == sp_count_before  # no new safe point!
            assert sess.view()["metadata"] == res1
            assert sess.view()["updatedAt"] == upd_at_before
            # Conversation.metadata MUST remain strictly untouched!
            assert sess.conversations.foreground().record()["metadata"] == {"tenantId": "t-1", "title": "Old"}

            # Canonical zero-write no-op when unchanged and touch_updated_at=False
            seq_noop = sess._journal.seq
            res_noop = await sess.update_metadata({"title": "New", "nested": {"keepNull": None}})
            assert res_noop == res1
            assert sess._journal.seq == seq_noop

            # touch_updated_at=True commits even on empty patch / deleting missing key and advances updatedAt!
            await asyncio.sleep(0.015)
            res_touch = await sess.update_metadata({"missingKey": None}, touch_updated_at=True)
            assert res_touch == res1
            assert sess._journal.seq == seq_noop + 1
            assert sess.view()["updatedAt"] >= upd_at_before

            # Allowed DURING an active running turn!
            await sess.submit("HOLD_TURN")
            await asyncio.wait_for(gate_entered.wait(), timeout=3.0)
            res_mid = await sess.update_metadata({"nested": None, "midTurn": True})
            assert res_mid == {"tenantId": "t-1", "title": "New", "midTurn": True}
            gate_release.set()
            await sess.when_idle(timeout_s=5.0)
            assert sess.view()["metadata"] == {"tenantId": "t-1", "title": "New", "midTurn": True}

            # Verify ZERO watch events emitted specifically for metadata updates (only normal turn/tool events)
            assert not any(e["type"] == "metadata_changed" for e in watch_events)
            stream.close()
            await wtask

            # Create child conversation & set foreground to child + set limitOverrides, then REWIND to sp1!
            await sess.conversations.create(profile_id="child", parent_id="main", conversation_id="c1")
            await sess.conversations.set_foreground("c1")
            assert sess.view()["foregroundConversationId"] == "c1"
            await sess.update_limits({"maxSessionTokens": 777_777})

            rw = await sess.rewind(point_id=sp1)
            branches = sess.branches()
            assert len(branches) == 2
            b_new = next(b for b in branches if b["branchId"] == rw["branchId"])
            # Standardized forkNode invariants: head != baseHead, headSeq == createdSeq > baseSeq!
            assert b_new["head"] != b_new["baseHead"]
            assert b_new["headSeq"] == b_new["createdSeq"] > b_new["baseSeq"]
            assert b_new["isCurrent"] is True and b_new["frozen"] is False
            # Preserved live session:meta.{metadata, updatedAt, limitOverrides} + restored foregroundConversationId="main"!
            v_after_rw = sess.view()
            assert v_after_rw["foregroundConversationId"] == "main"
            assert v_after_rw["metadata"] == {"tenantId": "t-1", "title": "New", "midTurn": True}
            assert v_after_rw["maxSessionTokens"] == 777_777

            # Head fork_session after rewind preserves post-rewind metadata & updatedAt!
            f_head = await srv.fork_session("s-meta", new_session_id="s-fork-head")
            assert f_head.view()["metadata"] == {"tenantId": "t-1", "title": "New", "midTurn": True}
            assert f_head.view()["updatedAt"] == v_after_rw["updatedAt"]
            assert f_head.conversations.foreground().record()["metadata"] == {"tenantId": "t-1", "title": "Old"}
            await f_head.close()

            # Historical fork_session(point_id=sp1) truncates BEFORE later update_metadata!
            f_hist = await srv.fork_session("s-meta", point_id=sp1, new_session_id="s-fork-hist")
            assert f_hist.view()["metadata"] == {"tenantId": "t-1", "title": "Old"}
            await f_hist.close()

            # fork_session(metadata=...) overrides ONLY session:meta.metadata, NEVER conversation:main.metadata!
            f_ovr = await srv.fork_session("s-meta", new_session_id="s-fork-ovr", metadata={"forked": True})
            assert f_ovr.view()["metadata"] == {"forked": True}
            assert f_ovr.conversations.foreground().record()["metadata"] == {"tenantId": "t-1", "title": "Old"}
            await f_ovr.close()

            # Clearing all top-level keys omits session:meta.metadata and returns None
            cleared = await sess.update_metadata({"tenantId": None, "title": None, "midTurn": None})
            assert cleared is None
            assert "metadata" not in sess.view()
            insp = await srv.inspect_session("s-meta")
            assert insp.view()["metadata"] is None
            insp.close()

            await sess.close()
            # Closed session -> 503 session-closed
            with pytest.raises(ServiceError) as ei_cl:
                await sess.update_metadata({"a": 1})
            assert ei_cl.value.code == "session-closed" and ei_cl.value.status == 503

            # list_session_summaries reflects cleared metadata cleanly
            sums = await srv.list_session_summaries()
            s_meta_sum = next(s for s in sums if s["sessionId"] == "s-meta")
            assert "metadata" not in s_meta_sum
        finally:
            await srv.close()

        # Allowed on a cold-reopened implementationIncompatible drifted session!
        p_drifted = define_profile(
            id="main",
            instructions="Main",
            models={"default": "prov/fast"},
            tools=[],  # removed core tool -> structural drift!
        )
        srv_drift = create_agent_server(
            data_dir=data_dir,
            profiles=[p_drifted, p_child],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol(lambda _r: {"text": "ok", "stop": "stop"}),
        )
        try:
            s_dr = await srv_drift.open_session("s-meta")
            assert s_dr.implementation_info()["compatible"] is False
            dr_meta = await s_dr.update_metadata({"driftedEdit": "allowed"})
            assert dr_meta == {"driftedEdit": "allowed"}
            assert s_dr.view()["metadata"] == {"driftedEdit": "allowed"}
            await s_dr.close()
        finally:
            await srv_drift.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 5. Complete read-only trajectory reads: branches(), turns(branch_id=...),
#    tool_facts(branch_id=...), read_artifact(...) with strict precedence,
#    non-node accounting RequestMeta timeline-interval isolation, inline image
#    anti-pollution, tamper/symlink pre-slice SHA-256 check, and INDEX_VERSION=7
# ---------------------------------------------------------------------------


def test_v0_11_0_branches_turns_tool_facts_read_artifact_and_index_v7(tmp_path: Path):
    async def run():
        big_evidence_payload = {"kind": "big-ev", "data": "E" * 20_000}
        big_display_text = "DISPLAY_LINE_" + ("D" * 30_000)
        big_args_str = "A" * 70_000  # > 64 KiB -> offloads BOTH rawArguments & prepared!
        big_resp_a1 = "RESP_A1_" + ("R" * 10_000)
        big_resp_sb_pre = "SB_PRE_" + ("P" * 10_000)
        big_resp_sb_post = "SB_POST_" + ("Q" * 10_000)
        big_resp_sb_b = "SB_B_" + ("B" * 10_000)

        png_hdr = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x02\x00\x00\x00"
        ext_img_bytes = png_hdr + (b"\x42" * 10_000)  # > 8 KiB -> .bin externalized
        ext_img_b64 = base64.b64encode(ext_img_bytes).decode("ascii")
        ext_img_sha = hashlib.sha256(ext_img_bytes).hexdigest()

        inline_img_bytes = png_hdr + (b"\x24" * 64)  # <= 8 KiB -> inline ONLY, NO .bin!
        inline_img_b64 = base64.b64encode(inline_img_bytes).decode("ascii")
        inline_img_sha = hashlib.sha256(inline_img_bytes).hexdigest()

        orphan_hex = hashlib.sha256(b'{"orphan":true}').hexdigest()
        queued_img_bytes = png_hdr + (b"\x99" * 10_000)
        queued_img_b64 = base64.b64encode(queued_img_bytes).decode("ascii")
        queued_img_sha = hashlib.sha256(queued_img_bytes).hexdigest()

        hold_entered = asyncio.Event()
        hold_release = asyncio.Event()

        def exec_big_tool(args, _ctx):
            return big_evidence_payload

        def exec_child_tool(_args, _ctx):
            return {"childEv": "C" * 20_000}

        def exec_branch_b_tool(_args, _ctx):
            return {"branchBEv": "Z" * 20_000}

        def exec_inline_ref_tool(args, _ctx):
            # Tool whose inline prepared args happen to look like {"artifactRef": orphan_hex} (NO "bytes"!)
            return {"echoRef": args.get("artifactRef")}

        async def exec_hold(_args, _ctx):
            hold_entered.set()
            await hold_release.wait()
            return {"done": True}

        t_big = define_tool(
            name="big_tool",
            description="Big evidence + display + large args",
            parameters={"type": "object", "properties": {"blob": {"type": "string"}}},
            execute=exec_big_tool,
            to_model=lambda _v: big_display_text,
        )
        t_child = define_tool(
            name="child_tool",
            description="Child evidence",
            parameters={"type": "object"},
            execute=exec_child_tool,
        )
        t_b = define_tool(
            name="branch_b_tool",
            description="Branch B evidence",
            parameters={"type": "object"},
            execute=exec_branch_b_tool,
        )
        t_inline_ref = define_tool(
            name="inline_ref_tool",
            description="Takes artifactRef string inline",
            parameters={"type": "object", "properties": {"artifactRef": {"type": "string"}}},
            execute=exec_inline_ref_tool,
        )
        t_hold = define_tool(
            name="hold_tool",
            description="Hold turn",
            parameters={"type": "object"},
            execute=exec_hold,
        )

        p_main = define_profile(
            id="main",
            instructions="Main",
            models={"default": "prov/fast"},
            tools=["big_tool", "branch_b_tool", "inline_ref_tool", "hold_tool"],
            delegation={"allowedProfiles": ["child"], "maxDepth": 2, "maxOpenChildren": 4},
        )
        p_child = define_profile(
            id="child",
            instructions="Child",
            models={"default": "prov/fast"},
            tools=["child_tool"],
        )

        def proto_script(req):
            msgs = req["payload"]["messages"]
            u_idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
            raw_content = msgs[u_idx]["content"]
            if isinstance(raw_content, list):
                user_txt = " ".join(p.get("text", "") for p in raw_content if isinstance(p, dict) and p.get("type") == "text")
            else:
                user_txt = str(raw_content)
            has_tool = any(m["role"] == "tool" for m in msgs[u_idx + 1 :])

            if "SIDEBAND_PRE" in user_txt:
                return {"text": big_resp_sb_pre, "stop": "stop"}
            if "SIDEBAND_POST" in user_txt:
                return {"text": big_resp_sb_post, "stop": "stop"}
            if "SIDEBAND_B" in user_txt:
                return {"text": big_resp_sb_b, "stop": "stop"}

            if not has_tool and "TURN_A1" in user_txt:
                return {
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "tc_big", "name": "big_tool", "arguments": json.dumps({"blob": big_args_str})},
                        {"id": "tc_inl", "name": "inline_ref_tool", "arguments": json.dumps({"artifactRef": orphan_hex})},
                    ],
                }
            if has_tool and "TURN_A1" in user_txt:
                return {"text": big_resp_a1, "stop": "stop"}

            if not has_tool and "TURN_CHILD" in user_txt:
                return {"stop": "tools", "toolCalls": [{"id": "tc_ch", "name": "child_tool", "arguments": "{}"}]}
            if has_tool and "TURN_CHILD" in user_txt:
                return {"text": "child-done", "stop": "stop"}

            if not has_tool and "TURN_B1" in user_txt:
                return {"stop": "tools", "toolCalls": [{"id": "tc_b", "name": "branch_b_tool", "arguments": "{}"}]}
            if has_tool and "TURN_B1" in user_txt:
                return {"text": "branch-b-done", "stop": "stop"}

            if not has_tool and "HOLD_FOR_QUEUED_IMG" in user_txt:
                return {"stop": "tools", "toolCalls": [{"id": "tc_h", "name": "hold_tool", "arguments": "{}"}]}
            return {"text": "ok", "stop": "stop"}

        data_dir = tmp_path / "traj_vol"
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[p_main, p_child],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_big, t_child, t_b, t_inline_ref, t_hold],
            protocol=ScriptProtocol(proto_script),
        )
        try:
            sess = await srv.create_session(session_id="s-traj", profile_id="main")
            branch_a_id = sess.branches()[0]["branchId"]

            # Turn A1 on main with BOTH externalized (>8KiB) image AND inline (<=8KiB) image
            await sess.submit([
                {"type": "text", "text": "TURN_A1"},
                {"type": "image", "mediaType": "image/png", "data": ext_img_b64},
                {"type": "image", "mediaType": "image/png", "data": inline_img_b64},
            ])
            await sess.when_idle(timeout_s=5.0)
            sp1 = sess.safe_points()[-1]["pointId"]

            # Non-node accounting sideband S_pre AFTER sp1, BEFORE sp2
            await sess.conversations.foreground().probe(prompt="SIDEBAND_PRE")

            # Create child conversation, make it foreground, run TURN_CHILD -> sp2
            c_child = await sess.conversations.create(profile_id="child", parent_id="main", conversation_id="c_child")
            await sess.conversations.set_foreground("c_child")
            await c_child.submit("TURN_CHILD")
            await sess.when_idle(timeout_s=5.0)
            sp2 = sess.safe_points()[-1]["pointId"]

            # Non-node accounting sideband S_post AFTER sp2 (still on Branch A!)
            await sess.conversations.get("main").probe(prompt="SIDEBAND_POST")

            # Capture Branch A artifact refs directly from facts & secondary index
            facts_a = sess.tool_facts()
            big_fact = next(f for f in facts_a if f["name"] == "big_tool")
            ev_ref_a = big_fact["artifactRef"]
            p1_ref_a = big_fact["continuation"]["p1"]
            cont_digest_a = big_fact["continuation"]["digest"]
            big_call_meta = sess._journal.secondary_meta.active_calls[big_fact["callRef"]][1]
            args_ref_a = big_call_meta["argsArtifactRef"]
            prep_ref_a = big_call_meta["preparedArtifactRef"]
            assert args_ref_a and prep_ref_a

            # Verify inline_ref_tool did NOT pollute preparedArtifactRef with orphan_hex!
            inl_fact = next(f for f in facts_a if f["name"] == "inline_ref_tool")
            inl_call_meta = sess._journal.secondary_meta.active_calls[inl_fact["callRef"]][1]
            assert "preparedArtifactRef" not in inl_call_meta

            # Identify the 4 resultBodyArtifactRef hashes for TURN_A1, S_pre, S_post
            def _rb_ref_for(marker: str) -> str:
                for rb_ref in sess._journal.secondary_meta.request_refs_by_result_body:
                    p = sess.artifacts_dir / f"{rb_ref}.json"
                    if p.is_file() and marker in p.read_text(encoding="utf-8"):
                        return rb_ref
                raise AssertionError(f"missing resultBody artifact for {marker}")

            rb_a1 = _rb_ref_for("RESP_A1_")
            rb_sb_pre = _rb_ref_for("SB_PRE_")
            rb_sb_post = _rb_ref_for("SB_POST_")

            # Drop an orphan artifact file in artifacts/
            (sess.artifacts_dir / f"{orphan_hex}.json").write_bytes(b'{"orphan":true}')

            # Rewind to sp1 -> Branch B (freezes A; foreground restored to main!)
            rw_b = await sess.rewind(point_id=sp1)
            branch_b_id = rw_b["branchId"]
            await sess.submit("TURN_B1")
            await sess.when_idle(timeout_s=5.0)
            await sess.conversations.foreground().probe(prompt="SIDEBAND_B")
            rb_sb_b = _rb_ref_for("SB_B_")
            b_fact = next(f for f in sess.tool_facts() if f["name"] == "branch_b_tool")
            ev_ref_b = b_fact["artifactRef"]

            # Rewind to frozen Branch A's sp2 -> Branch C (freezes B; foreground restored to c_child!)
            rw_c = await sess.rewind(point_id=sp2)
            branch_c_id = rw_c["branchId"]

            # Queue a pending-directive with externalized image while holding a turn -> MUST return 404 until drained!
            await sess.conversations.get("main").submit("HOLD_FOR_QUEUED_IMG")
            await asyncio.wait_for(hold_entered.wait(), timeout=3.0)
            await sess.directive(
                "followUp",
                [{
                    "type": "message",
                    "content": [
                        {"type": "text", "text": "queued-img"},
                        {"type": "image", "mediaType": "image/png", "data": queued_img_b64},
                    ],
                }],
                conversation_id="main",
            )
            with pytest.raises(ServiceError) as ei_q:
                sess.read_artifact(queued_img_sha)
            assert ei_q.value.code == "artifact-not-found" and ei_q.value.status == 404
            hold_release.set()
            await sess.when_idle(timeout_s=5.0)
            # After drain into committed message, queued_img_sha IS readable as binary!
            q_slice = sess.read_artifact(queued_img_sha)
            assert q_slice["kind"] == "binary" and q_slice["bytes"] == queued_img_bytes

            # Inline <= 8 KiB image sha256 MUST be rejected on read_artifact AND post_event!
            with pytest.raises(ServiceError) as ei_inl:
                sess.read_artifact(inline_img_sha, branch_id=branch_a_id)
            assert ei_inl.value.code == "artifact-not-found" and ei_inl.value.status == 404
            with pytest.raises(ServiceError) as ei_pe:
                await sess.post_to_inbox(source="test", content="bad", artifact_refs=[inline_img_sha])
            assert ei_pe.value.code == "artifact-not-found" and ei_pe.value.status == 404

            # Force close + inspect warm vs cold equivalence!
            await sess.close()
            paths = session_paths_of(data_dir, StorageOptions(), "s-traj")
            manifest = json.loads((paths.index_dir / "manifest.json").read_text(encoding="utf-8"))
            assert manifest["indexVersion"] == 10

            def _assert_all_reads(handle: Any, *, check_zero_pread: bool = False) -> None:
                # 1) branches() sorted (createdSeq ASC, branchId ASC), exact 8 fields, 0 pread on warm inspector!
                if check_zero_pread:
                    pre = handle._journal._prefix_pread_count
                brs = handle.branches()
                if check_zero_pread:
                    assert handle._journal._prefix_pread_count == pre, "branches() MUST do 0 journal body preads!"
                assert [b["branchId"] for b in brs] == [branch_a_id, branch_b_id, branch_c_id]
                assert set(brs[0]) == {"branchId", "head", "baseHead", "headSeq", "baseSeq", "createdSeq", "frozen", "isCurrent"}
                assert brs[0]["frozen"] is True and brs[0]["isCurrent"] is False
                assert brs[1]["frozen"] is True and brs[1]["isCurrent"] is False
                assert brs[2]["frozen"] is False and brs[2]["isCurrent"] is True
                for b in (brs[1], brs[2]):
                    assert b["head"] != b["baseHead"]
                    assert b["headSeq"] >= b["createdSeq"] > b["baseSeq"]

                # 2) turns(cid, branch_id=...)
                # Omitted cid resolves target branch's foregroundConversationId: B->main, C->c_child!
                turns_b_fg = handle.turns(branch_id=branch_b_id)
                assert [t["output"] for t in turns_b_fg] == [big_resp_a1, "branch-b-done"]
                turns_c_fg = handle.turns(branch_id=branch_c_id)
                assert [t["output"] for t in turns_c_fg] == ["child-done"]
                # Explicit c_child on Branch B -> 404 conversation-not-found
                with pytest.raises(ServiceError) as ei_nf:
                    handle.turns("c_child", branch_id=branch_b_id)
                assert ei_nf.value.code == "conversation-not-found" and ei_nf.value.status == 404
                # Unknown branch_id -> 404 branch-not-found
                with pytest.raises(ServiceError) as ei_bnf:
                    handle.turns(branch_id="no-such-branch")
                assert ei_bnf.value.code == "branch-not-found" and ei_bnf.value.status == 404

                # 3) tool_facts(branch_id=...) omitted cid returns all conversations on target branch
                tf_c_all = handle.tool_facts(branch_id=branch_c_id)
                tf_c_names = {f["name"] for f in tf_c_all}
                assert {"big_tool", "inline_ref_tool", "child_tool"} <= tf_c_names
                assert "branch_b_tool" not in tf_c_names
                tf_b_all = handle.tool_facts(branch_id=branch_b_id)
                assert {f["name"] for f in tf_b_all} == {"big_tool", "inline_ref_tool", "branch_b_tool"}
                with pytest.raises(ServiceError) as ei_tf_bnf:
                    handle.tool_facts(branch_id="no-such-branch")
                assert ei_tf_bnf.value.code == "branch-not-found" and ei_tf_bnf.value.status == 404

                # 4) read_artifact across all artifact kinds + strict precedence + paging
                s_ev = handle.read_artifact(ev_ref_a, branch_id=branch_a_id, offset=0, limit=100)
                assert s_ev["kind"] == "json" and s_ev["sha256"] == ev_ref_a and len(s_ev["bytes"]) == 100 and s_ev["done"] is False
                s_ev_rest = handle.read_artifact(ev_ref_a, branch_id=branch_a_id, offset=100)
                assert s_ev_rest["done"] is True
                assert json.loads((s_ev["bytes"] + s_ev_rest["bytes"]).decode("utf-8")) == big_evidence_payload

                # offset >= totalBytes returns empty bytes + done=True
                s_eof = handle.read_artifact(ev_ref_a, branch_id=branch_a_id, offset=s_ev["totalBytes"] + 50)
                assert s_eof["bytes"] == b"" and s_eof["done"] is True

                assert handle.read_artifact(args_ref_a, branch_id=branch_a_id)["kind"] == "json"
                assert handle.read_artifact(prep_ref_a, branch_id=branch_a_id)["kind"] == "json"
                assert handle.read_artifact(rb_a1, branch_id=branch_a_id)["kind"] == "json"

                s_p1 = handle.read_artifact(p1_ref_a, branch_id=branch_a_id)
                assert s_p1["kind"] == "text" and s_p1["sha256"] == cont_digest_a
                assert s_p1["bytes"].decode("utf-8") == big_display_text
                s_cd = handle.read_artifact(cont_digest_a, branch_id=branch_a_id)
                assert s_cd["kind"] == "text" and s_cd["bytes"] == s_p1["bytes"]

                s_img = handle.read_artifact(ext_img_sha, branch_id=branch_a_id)
                assert s_img["kind"] == "binary" and s_img["bytes"] == ext_img_bytes

                # 5) Exact timeline-interval visibility for non-node accounting sideband requests!
                # Branch A: S_pre visible, S_post visible, S_B NOT visible
                assert handle.read_artifact(rb_sb_pre, branch_id=branch_a_id)["kind"] == "json"
                assert handle.read_artifact(rb_sb_post, branch_id=branch_a_id)["kind"] == "json"
                with pytest.raises(ServiceError) as e_a_sbb:
                    handle.read_artifact(rb_sb_b, branch_id=branch_a_id)
                assert e_a_sbb.value.code == "artifact-not-found" and e_a_sbb.value.status == 404

                # Branch B (forked at sp1, BEFORE S_pre): S_B visible, S_pre & S_post NOT visible!
                assert handle.read_artifact(rb_sb_b, branch_id=branch_b_id)["kind"] == "json"
                for hidden_ref in (rb_sb_pre, rb_sb_post):
                    with pytest.raises(ServiceError) as e_b_hid:
                        handle.read_artifact(hidden_ref, branch_id=branch_b_id)
                    assert e_b_hid.value.code == "artifact-not-found" and e_b_hid.value.status == 404

                # Branch C (forked at sp2, AFTER S_pre, BEFORE S_post): S_pre visible, S_post & S_B NOT visible!
                assert handle.read_artifact(rb_sb_pre, branch_id=branch_c_id)["kind"] == "json"
                for hidden_ref in (rb_sb_post, rb_sb_b, ev_ref_b):
                    with pytest.raises(ServiceError) as e_c_hid:
                        handle.read_artifact(hidden_ref, branch_id=branch_c_id)
                    assert e_c_hid.value.code == "artifact-not-found" and e_c_hid.value.status == 404

                # Cross-branch isolation + orphan + inline image -> 404 artifact-not-found
                for missing_ref in (ev_ref_b, orphan_hex, inline_img_sha):
                    with pytest.raises(ServiceError) as e_m:
                        handle.read_artifact(missing_ref, branch_id=branch_a_id)
                    assert e_m.value.code == "artifact-not-found" and e_m.value.status == 404

                # Input validation -> 400 invalid-arguments
                for bad_ref in ("../secret", "not-a-hex", "p1.short", ""):
                    with pytest.raises(ServiceError) as e_br:
                        handle.read_artifact(bad_ref)
                    assert e_br.value.code == "invalid-arguments" and e_br.value.status == 400
                with pytest.raises(ServiceError) as e_off:
                    handle.read_artifact(ev_ref_a, offset=-1)
                assert e_off.value.code == "invalid-arguments" and e_off.value.status == 400
                for bad_lim in (0, -5, 20_971_521):
                    with pytest.raises(ServiceError) as e_lim:
                        handle.read_artifact(ev_ref_a, limit=bad_lim)
                    assert e_lim.value.code == "invalid-arguments" and e_lim.value.status == 400

            # Path 1: Warm SessionInspector (with v7 index/)
            insp_warm = await srv.inspect_session("s-traj")
            try:
                _assert_all_reads(insp_warm, check_zero_pread=True)
            finally:
                insp_warm.close()

            # Path 2: Warm Session (with v7 index/)
            sess_warm = await srv.open_session("s-traj")
            try:
                _assert_all_reads(sess_warm)
            finally:
                await sess_warm.close()

            # Path 3: Legacy INDEX_VERSION = 6 manifest auto-invalidated & rebuilt to INDEX_VERSION = 7!
            m_path = paths.index_dir / "manifest.json"
            m_v6 = json.loads(m_path.read_text(encoding="utf-8"))
            m_v6["indexVersion"] = 6
            m_path.write_text(json.dumps(m_v6), encoding="utf-8")

            # Cold inspector reads cleanly ignoring v6 manifest (zero writes)
            insp_cold = await srv.inspect_session("s-traj")
            try:
                assert insp_cold._journal.fast is None
                _assert_all_reads(insp_cold)
            finally:
                insp_cold.close()
            assert json.loads(m_path.read_text(encoding="utf-8"))["indexVersion"] == 6

            # Opening writable session rebuilds manifest to INDEX_VERSION = 7!
            sess_rebuilt = await srv.open_session("s-traj")
            try:
                _assert_all_reads(sess_rebuilt)
                # Also verify post_event rejects inline image sha256 on cold path!
                with pytest.raises(ServiceError) as ei_pe_cold:
                    await sess_rebuilt.post_to_inbox(source="test", content="bad", artifact_refs=[inline_img_sha])
                assert ei_pe_cold.value.code == "artifact-not-found" and ei_pe_cold.value.status == 404
            finally:
                await sess_rebuilt.close()
            assert json.loads(m_path.read_text(encoding="utf-8"))["indexVersion"] == 10

            # Path 4: Tampered bytes, symlink, and missing file -> 503 artifact-unavailable EVEN when offset >= totalBytes!
            ev_path = paths.artifacts_dir / f"{ev_ref_a}.json"
            orig_ev_bytes = ev_path.read_bytes()
            insp_tamper = await srv.inspect_session("s-traj")
            try:
                # 4a) Tampered content
                ev_path.write_bytes(b"TAMPERED" + orig_ev_bytes[8:])
                for test_offset in (0, len(orig_ev_bytes) + 100):
                    with pytest.raises(ServiceError) as e_t:
                        insp_tamper.read_artifact(ev_ref_a, branch_id=branch_a_id, offset=test_offset)
                    assert e_t.value.code == "artifact-unavailable" and e_t.value.status == 503

                # 4b) Symlink pointing to valid content -> still 503 artifact-unavailable!
                decoy = tmp_path / "decoy.json"
                decoy.write_bytes(orig_ev_bytes)
                ev_path.unlink()
                os.symlink(decoy, ev_path)
                with pytest.raises(ServiceError) as e_sym:
                    insp_tamper.read_artifact(ev_ref_a, branch_id=branch_a_id, offset=999_999)
                assert e_sym.value.code == "artifact-unavailable" and e_sym.value.status == 503

                # 4c) Missing file -> 503 artifact-unavailable
                ev_path.unlink()
                with pytest.raises(ServiceError) as e_miss:
                    insp_tamper.read_artifact(ev_ref_a, branch_id=branch_a_id, offset=999_999)
                assert e_miss.value.code == "artifact-unavailable" and e_miss.value.status == 503
            finally:
                insp_tamper.close()
        finally:
            await srv.close()

    asyncio.run(run())


# =====================================================================
# Round 1 Architect Review & Cross-Language Hardening Regressions
# =====================================================================


def test_v0_11_0_r1_p0_sink_failure_preserves_snapshot_retries_and_never_hangs(tmp_path: Path) -> None:
    """[P0-1] Sink error preserves loader snapshot & allows retry; unexpected error settles future; close race consistent."""
    skills_dir = tmp_path / "skills"
    _write_skill(skills_dir, "alpha", "---\nname: alpha\ndescription: Alpha v1\n---\nBODY_V1\n")

    class FlakySink:
        def __init__(self) -> None:
            self.calls = 0
            self.received_bodies: list[str] = []
            self.mode = "reentrant"
            self.entered = asyncio.Event()
            self.release = asyncio.Event()

        async def apply_skills(self, skills: list[SkillDefinition]) -> dict[str, Any]:
            self.calls += 1
            if self.mode == "reentrant":
                raise ServiceError("reentrant-surface-update", 409)
            if self.mode == "runtime_error":
                raise RuntimeError("sink-unexpected-boom")
            if self.mode == "block_then_succeed":
                self.entered.set()
                await self.release.wait()
            self.received_bodies.append(skills[0].body)
            return {"generation": self.calls + 1}

    async def run() -> None:
        loader = create_skill_loader(roots=[skills_dir])
        sink = FlakySink()
        bound_snap = loader.bind(sink)
        assert [s.body for s in bound_snap] == ["BODY_V1"]

        # 1) Sink raises 409 reentrant-surface-update -> loader MUST preserve V1 (zero desync!)
        _write_skill(skills_dir, "alpha", "---\nname: alpha\ndescription: Alpha v2\n---\nBODY_V2\n")
        with pytest.raises(ServiceError) as ei_re:
            await loader.reload()
        assert ei_re.value.code == "reentrant-surface-update" and ei_re.value.status == 409
        assert loader.get("alpha").body == "BODY_V1"
        assert loader.snapshot()[0].body == "BODY_V1"

        # Next reload retries pushing V2 to sink and succeeds!
        sink.mode = "ok"
        res_ok = await loader.reload()
        assert res_ok["changed"] is True
        assert res_ok["updated"] == ["alpha"]
        assert res_ok["generation"] == 3
        assert sink.received_bodies == ["BODY_V2"]
        assert loader.get("alpha").body == "BODY_V2"

        # 2) Unexpected non-ServiceError in sink settles reload() promptly (never hangs) & preserves V2!
        _write_skill(skills_dir, "alpha", "---\nname: alpha\ndescription: Alpha v3\n---\nBODY_V3\n")
        sink.mode = "runtime_error"
        with pytest.raises(RuntimeError, match="sink-unexpected-boom"):
            await asyncio.wait_for(loader.reload(), timeout=2.0)
        assert loader.get("alpha").body == "BODY_V2"

        # Unexpected non-ServiceError in _load_batch also settles reload() promptly!
        orig_load_batch = loader._load_batch
        loader._load_batch = lambda: (_ for _ in ()).throw(RuntimeError("load-batch-boom"))  # type: ignore[method-assign]
        try:
            with pytest.raises(RuntimeError, match="load-batch-boom"):
                await asyncio.wait_for(loader.reload(), timeout=2.0)
        finally:
            loader._load_batch = orig_load_batch  # type: ignore[method-assign]
        assert loader.get("alpha").body == "BODY_V2"

        # 3a) close() racing BEFORE sink.apply_skills() runs -> aborts 503 loader-closed with zero post-close mutation!
        loader_pre = create_skill_loader(roots=[skills_dir])
        sink_pre = FlakySink()
        sink_pre.mode = "ok"
        loader_pre.bind(sink_pre)
        assert loader_pre.get("alpha").body == "BODY_V3"

        _write_skill(skills_dir, "alpha", "---\nname: alpha\ndescription: Alpha v4\n---\nBODY_V4\n")
        gate_in_batch = threading.Event()
        release_batch = threading.Event()
        orig_pre_batch = loader_pre._load_batch

        def blocking_batch():
            gate_in_batch.set()
            release_batch.wait(timeout=3.0)
            return orig_pre_batch()

        loader_pre._load_batch = blocking_batch  # type: ignore[method-assign]
        reload_pre_task = asyncio.create_task(loader_pre.reload())
        await asyncio.to_thread(gate_in_batch.wait, 2.0)
        close_pre_task = asyncio.create_task(loader_pre.close())
        await asyncio.sleep(0.02)
        release_batch.set()
        with pytest.raises(ServiceError) as ei_pre:
            await asyncio.wait_for(reload_pre_task, timeout=2.0)
        assert ei_pre.value.code == "loader-closed" and ei_pre.value.status == 503
        await asyncio.wait_for(close_pre_task, timeout=2.0)
        assert sink_pre.calls == 0
        assert loader_pre.get("alpha").body == "BODY_V3"

        # 3b) close() racing WHILE sink.apply_skills() succeeds -> commits published V4 into frozen post-close snapshot!
        sink.mode = "block_then_succeed"
        reload_race_task = asyncio.create_task(loader.reload())
        await asyncio.wait_for(sink.entered.wait(), timeout=2.0)
        close_race_task = asyncio.create_task(loader.close())
        await asyncio.sleep(0.02)
        sink.release.set()
        race_res = await asyncio.wait_for(reload_race_task, timeout=2.0)
        await asyncio.wait_for(close_race_task, timeout=2.0)
        assert race_res["changed"] is True
        assert sink.received_bodies[-1] == "BODY_V4"
        assert loader.get("alpha").body == "BODY_V4"
        assert loader.snapshot()[0].body == "BODY_V4"

    asyncio.run(run())


def test_v0_11_0_r1_p1_1_sync_construction_outside_event_loop_and_stray_root_skill(tmp_path: Path) -> None:
    """[P1-1 + Rust cross-checks] Sync construction outside asyncio.run() starts live watcher cleanly; stray root/SKILL.md and nested references/SKILL.md handled."""
    skills_dir = tmp_path / "skills"
    # Stray SKILL.md directly at depth == 0 MUST NOT shadow child skills!
    (skills_dir / "SKILL.md").parent.mkdir(parents=True, exist_ok=True)
    (skills_dir / "SKILL.md").write_text("---\nname: stray\ndescription: Stray\n---\nIGNORED\n", encoding="utf-8")
    _write_skill(skills_dir, "team/alpha", "---\nname: alpha\ndescription: Alpha v1\n---\nBODY_V1\n")
    ref_skill = skills_dir / "team" / "alpha" / "references" / "SKILL.md"
    ref_skill.parent.mkdir(parents=True, exist_ok=True)
    ref_skill.write_text("REF_V1\n", encoding="utf-8")

    reload_events: list[dict[str, Any]] = []

    # Constructed SYNCHRONOUSLY OUTSIDE asyncio.run()!
    loader = create_skill_loader(
        roots=[skills_dir],
        watch={"enabled": True, "pollIntervalMs": 50, "debounceMs": 50},
        on_reload=lambda ev: reload_events.append(ev),
    )
    srv = create_agent_server(
        data_dir=tmp_path / "data",
        providers=[DEFAULT_PROVIDER],
        profiles=[
            define_profile(
                id="p1",
                models={"default": "prov/fast"},
                instructions="sys",
                knowledge={"allowedSkills": ["team/*"]},
            )
        ],
        skill_loader=loader,
        protocol=ScriptProtocol([{"text": "ok"}]),
    )

    async def run() -> None:
        try:
            sess = await srv.create_session()
            try:
                assert srv.skills["team/alpha"].body == "BODY_V1"
                assert any(r.path == "references/SKILL.md" for r in srv.skills["team/alpha"].resources)

                # Edit child skill on disk with ZERO manual loader.reload()!
                _write_skill(skills_dir, "team/alpha", "---\nname: alpha\ndescription: Alpha v2\n---\nBODY_V2\n")
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline and srv.skills["team/alpha"].body != "BODY_V2":
                    await asyncio.sleep(0.04)
                assert srv.skills["team/alpha"].body == "BODY_V2"
                assert loader.get("team/alpha").body == "BODY_V2"

                # Edit nested <skill>/references/SKILL.md -> watcher fingerprint MUST change & trigger reload!
                before_events = len(reload_events)
                ref_skill.write_text("REF_V2_LONGER_CONTENT_FOR_SIZE_CHANGE\n", encoding="utf-8")
                deadline2 = time.monotonic() + 3.0
                while time.monotonic() < deadline2 and len(reload_events) <= before_events:
                    await asyncio.sleep(0.04)
                assert len(reload_events) > before_events
                assert any(
                    r.path == "references/SKILL.md" and r.bytes == len("REF_V2_LONGER_CONTENT_FOR_SIZE_CHANGE\n")
                    for r in srv.skills["team/alpha"].resources
                )
            finally:
                await sess.close()
        finally:
            await srv.close()
            await loader.close()

    asyncio.run(run())


def test_v0_11_0_r1_p1_2_p1_4_bounded_bfs_strict_discover_options_and_static_clone(tmp_path: Path) -> None:
    """[P1-2 + P1-4 + static_skills deep clone] Bounded resource BFS, strict discover_options validation, and static_skills immutability."""
    skills_dir = tmp_path / "skills"
    _write_skill(skills_dir, "deep", "---\nname: deep\ndescription: Deep resources\n---\nBODY\n")
    cur = skills_dir / "deep"
    for i in range(25):
        cur = cur / f"lvl{i}"
        cur.mkdir(parents=True, exist_ok=True)
    (cur / "leaf.txt").write_text("deep-leaf", encoding="utf-8")

    # P1-2: Bounded BFS with small max_depth / max_directories succeeds deterministically without RecursionError
    loader_bounded = create_skill_loader(
        roots=[skills_dir],
        discover_options={"maxDepth": 3, "maxDirectories": 8},
    )
    fp1 = loader_bounded._scan_fingerprint()
    fp2 = loader_bounded._scan_fingerprint()
    assert len(fp1) == 64 and fp1 == fp2

    # P1-4: Strict discover_options validation rejects booleans, floats, strings, out-of-range ints, bad enums with structured 400 ServiceError
    bad_discover_cases = [
        {"maxDepth": True},
        {"maxDepth": 0},
        {"maxDepth": -1},
        {"maxDepth": 1.5},
        {"maxDepth": "3"},
        {"maxDirectories": False},
        {"maxDirectories": 0},
        {"maxDirectories": "10"},
        {"maxResourcesPerSkill": -1},
        {"maxResourcesPerSkill": True},
        {"maxResourcesPerSkill": 2.5},
        {"validation": "bogus"},
        {"validation": 123},
        {"onDuplicate": "overwrite"},
        {"idStrategy": "flat"},
        {"idPrefix": 123},
        {"idPrefix": "../escape"},
        {"ignoreDirs": "node_modules"},
        {"ignoreDirs": [123]},
    ]
    for bad_opts in bad_discover_cases:
        with pytest.raises(ServiceError) as ei:
            create_skill_loader(roots=[skills_dir], discover_options=bad_opts)
        assert ei.value.status == 400, f"Expected 400 for {bad_opts}, got {ei.value}"

    # Cross-pollination #2: Defensive deep-clone of static_skills prevents post-construction caller mutation
    raw_static: dict[str, Any] = {
        "id": "static/one",
        "name": "one",
        "description": "Static One",
        "body": "ORIG_STATIC_BODY",
        "metadata": {"owner": "team-a"},
        "allowedTools": ["read"],
    }
    loader_static = create_skill_loader(static_skills=[raw_static])
    raw_static["body"] = "MUTATED_BY_CALLER"
    raw_static["metadata"]["owner"] = "evil"
    raw_static["allowedTools"].append("rm")

    async def verify_static() -> None:
        sk0 = loader_static.get("static/one")
        assert sk0 is not None
        assert sk0.body == "ORIG_STATIC_BODY"
        assert sk0.metadata == {"owner": "team-a"}
        assert sk0.allowed_tools == ("read",)
        res = await loader_static.reload()
        assert res["changed"] is False
        sk1 = loader_static.get("static/one")
        assert sk1 is not None and sk1.body == "ORIG_STATIC_BODY" and sk1.metadata == {"owner": "team-a"}
        await loader_static.close()

    asyncio.run(verify_static())


def test_v0_11_0_r1_p1_5_bind_rollback_on_post_bind_startup_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[P1-5] Failure after loader.bind() in create_agent_server rolls back binding so loader remains reusable."""
    import solaris_agent.server.agent_server as agent_server_mod

    skills_dir = tmp_path / "skills"
    _write_skill(skills_dir, "alpha", "---\nname: alpha\ndescription: Alpha\n---\nBODY\n")
    loader = create_skill_loader(roots=[skills_dir])

    orig_build = agent_server_mod.build_surface_snapshot
    call_count = 0

    def fail_on_second_build(*args: Any, **kwargs: Any) -> Any:
        nonlocal call_count
        call_count += 1
        if call_count == 2:
            raise RuntimeError("boom-post-bind")
        return orig_build(*args, **kwargs)

    monkeypatch.setattr(agent_server_mod, "build_surface_snapshot", fail_on_second_build)
    with pytest.raises(RuntimeError, match="boom-post-bind"):
        create_agent_server(
            data_dir=tmp_path / "data-fail",
            providers=[DEFAULT_PROVIDER],
            profiles=[define_profile(id="p1", models={"default": "prov/fast"}, instructions="sys")],
            skill_loader=loader,
            protocol=ScriptProtocol([{"text": "ok"}]),
        )

    assert call_count == 2
    assert loader.is_bound is False

    # Loader MUST still be cleanly bindable to a subsequent server!
    monkeypatch.setattr(agent_server_mod, "build_surface_snapshot", orig_build)
    srv = create_agent_server(
        data_dir=tmp_path / "data-ok",
        providers=[DEFAULT_PROVIDER],
        profiles=[define_profile(id="p1", models={"default": "prov/fast"}, instructions="sys")],
        skill_loader=loader,
        protocol=ScriptProtocol([{"text": "ok"}]),
    )
    assert loader.is_bound is True
    assert [s["id"] for s in srv.list_skills()] == ["alpha"]
    asyncio.run(srv.close())
    assert loader.is_bound is False


def test_v0_11_0_r1_reentrant_reload_fast_fails_while_watcher_pass_blocked_on_commit_lock(tmp_path: Path) -> None:
    """[Cross-pollination #1] Explicit loader.reload() inside commit_lock fails fast 409 even when watcher reload is already in-flight."""
    import contextvars
    from solaris_agent.surface.snapshot import IN_COMMIT_LOCK_SESSIONS

    skills_dir = tmp_path / "skills"
    _write_skill(skills_dir, "alpha", "---\nname: alpha\ndescription: Alpha v1\n---\nBODY_V1\n")

    async def run() -> None:
        loader = create_skill_loader(roots=[skills_dir])
        srv = create_agent_server(
            data_dir=tmp_path / "data",
            providers=[DEFAULT_PROVIDER],
            profiles=[
                define_profile(
                    id="p1",
                    models={"default": "prov/fast"},
                    instructions="sys",
                    knowledge={"allowedSkills": ["*"]},
                )
            ],
            skill_loader=loader,
            protocol=ScriptProtocol([{"text": "ok"}]),
        )
        try:
            sess = await srv.create_session()
            try:
                _write_skill(skills_dir, "alpha", "---\nname: alpha\ndescription: Alpha v2\n---\nBODY_V2\n")

                # Hold session commit_lock (simulating an active commit callback / reentrant caller)
                async with sess._commit_lock:
                    tok = IN_COMMIT_LOCK_SESSIONS.set(IN_COMMIT_LOCK_SESSIONS.get() | {sess.session_id})
                    try:
                        # Start an in-flight watcher reload pass in its own clean Context that will block waiting for sess._commit_lock!
                        watcher_task = asyncio.create_task(
                            loader._enqueue_reload(from_watcher=True),
                            context=contextvars.Context(),
                        )
                        # Let watcher pass scan disk and enter execute_update_surface waiting on sess._commit_lock
                        await asyncio.sleep(0.08)
                        assert not watcher_task.done()

                        # Reentrant explicit reload() MUST fail fast with 409 instead of joining _active_pass & deadlocking!
                        with pytest.raises(ServiceError) as ei:
                            await asyncio.wait_for(loader.reload(), timeout=1.0)
                        assert ei.value.code == "reentrant-surface-update" and ei.value.status == 409
                    finally:
                        IN_COMMIT_LOCK_SESSIONS.reset(tok)

                # Once commit_lock is released, the in-flight watcher pass completes cleanly!
                res = await asyncio.wait_for(watcher_task, timeout=2.0)
                assert res["changed"] is True
                assert srv.skills["alpha"].body == "BODY_V2"
                assert loader.get("alpha").body == "BODY_V2"
            finally:
                await sess.close()
        finally:
            await srv.close()
            await loader.close()

    asyncio.run(run())
