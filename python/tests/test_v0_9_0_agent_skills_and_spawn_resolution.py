"""Comprehensive v0.9.0 acceptance & adversarial verification suite:
- Standalone agentskills.io parser & disk discovery (parse_skill_markdown, parse_skill_dir, discover_skills)
- Server-level HostSurface.skills, list_skills, Profile.knowledge, volume CAS .skill-blobs/ & skills.json v2
- Unified resolve_spawn, Profile.delegation.inheritSkills, symmetric birth entrypoints, canonical ActiveBinding
- Turn-Start pinned_skill_snapshot, KV-cache-safe load_skill({ id }), two-stage disclosure + search_skills
- Unified terminal self-capping read_artifact({ artifactRef, offset?, limit? }), fork p1. literal lookup & multi-hop handoff
- Structural implementation_hash descriptor v6, SESSION_SCHEMA_VERSION = 6, atomic BINDING_KEY reconciliation & rewind guard
"""

import asyncio
import hashlib
import json
import os
from pathlib import Path
from typing import Any

import pytest

from solaris_agent import (
    DEFAULT_SKILL_CATALOG_BUDGET_TOKENS,
    INHERIT_METADATA,
    MAX_SKILL_BODY_BYTES,
    SESSION_SCHEMA_VERSION,
    SKILL_INLINE_RECEIPT_BYTES,
    DiscoveredSkill,
    ServiceError,
    SkillDefinition,
    SpawnResolution,
    StorageOptions,
    __version__,
    create_agent_server,
    define_profile,
    define_tool,
    discover_skills,
    is_valid_skill_id,
    is_valid_skill_pattern,
    match_skill_pattern,
    parse_skill_dir,
    parse_skill_markdown,
)
from solaris_agent.runtime.tools.evidence import MODEL_OUTPUT_BYTES, encode_artifact_page
from solaris_agent.runtime.tools.projection import build_skill_overflow_preview, projected_content
from solaris_agent.storage.layout import session_paths_of, skill_blobs_dir_of


DEFAULT_PROVIDER = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://api.example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "k"},
    "models": [
        {"id": "fast", "contextTokens": 64_000, "maxOutputTokens": 4096},
        {"id": "pro", "contextTokens": 128_000, "maxOutputTokens": 8192},
    ],
}


class MockProtocol:
    def __init__(self, script: Any):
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
        yield {
            "type": "result",
            "text": item.get("text", ""),
            "blocks": [{"type": "text", "text": item.get("text", "")}] if item.get("text") else [],
            "stop": item.get("stop", "stop"),
            **({"toolCalls": item["toolCalls"]} if item.get("toolCalls") else {}),
            "usage": item.get("usage", {"input": 10, "output": 5}),
        }


def _write_skill(root: Path, rel_dir: str, content: str, extra_files: dict[str, bytes] | None = None) -> Path:
    sdir = root / rel_dir
    sdir.mkdir(parents=True, exist_ok=True)
    (sdir / "SKILL.md").write_text(content, encoding="utf-8")
    for rel, raw in (extra_files or {}).items():
        fpath = sdir / rel
        fpath.parent.mkdir(parents=True, exist_ok=True)
        fpath.write_bytes(raw)
    return sdir


# ==============================================================================
# 1. Unified ASCII SKILL_ID / SKILL_PATTERN & Standalone agentskills.io Parser
# ==============================================================================


def test_skill_id_pattern_and_markdown_parser_edge_cases():
    assert tuple(int(part) for part in __version__.split(".")[:3]) >= (0, 9, 0)
    assert SESSION_SCHEMA_VERSION == 6
    assert DEFAULT_SKILL_CATALOG_BUDGET_TOKENS == 2048
    assert SKILL_INLINE_RECEIPT_BYTES == 32_768
    assert MAX_SKILL_BODY_BYTES == 2 * 1024 * 1024

    # Unified ASCII SKILL_ID & SKILL_PATTERN
    for ok_id in ("a", "core/audit", "domain/jvm/r2.1_beta-0", "/".join(["seg"] * 8)):
        assert is_valid_skill_id(ok_id), ok_id
    for bad_id in (
        "", "/leading", "trailing/", "a//b", "../escape", "a/./b", "a/..",
        "a\\b", "domain/*", "a\x00b", "中文/skill", "/".join(["seg"] * 9), "a" * 129,
    ):
        assert not is_valid_skill_id(bad_id), bad_id

    for ok_pat in ("*", "core/audit", "domain/*", "domain-*", "core/sub-*"):
        assert is_valid_skill_pattern(ok_pat), ok_pat
    for bad_pat in ("", "**", "domain/*/card", "*/a", "../secret", "a\\*", "/*"):
        assert not is_valid_skill_pattern(bad_pat), bad_pat

    assert match_skill_pattern("domain/jvm/audit", "domain/*")
    assert match_skill_pattern("domain-jvm", "domain-*")
    assert not match_skill_pattern("other/jvm", "domain/*")
    assert match_skill_pattern("anything/here", "*")

    # BOM + CRLF + block scalars containing indented `---` + unquoted colons + quotes + allowed-tools parens
    raw_md = (
        "\ufeff---\r\n"
        "name: jvm-audit\r\n"
        "description: |\r\n"
        "  Line one with colon: https://example.com:8443/v1\r\n"
        "  ---\r\n"
        "  Line after indented dashes\r\n"
        "license: 'Apache-2.0''s'\r\n"
        'compatibility: "Java >= 17\\nLinux"\r\n'
        "allowed-tools: Bash(git status) Bash(rg \"foo bar\") Read\r\n"
        "metadata:\r\n"
        "  tier: prod\r\n"
        "  url: http://docs.local:9000/spec\r\n"
        "---\r\n"
        "# Body Heading\r\n"
        "Actual markdown body.\r\n"
    )
    res = parse_skill_markdown(raw_md)
    assert res.skill is not None
    assert not [d for d in res.diagnostics if d.severity == "error"]
    sk = res.skill
    assert sk.name == "jvm-audit"
    assert "---\nLine after indented dashes" in sk.description
    assert sk.license == "Apache-2.0's"
    assert sk.compatibility == "Java >= 17\nLinux"
    assert sk.allowed_tools == ("Bash(git status)", 'Bash(rg "foo bar")', "Read")
    assert sk.metadata == {"tier": "prod", "url": "http://docs.local:9000/spec"}
    assert sk.body == "# Body Heading\nActual markdown body."

    # Non-scalar metadata value -> invalid-metadata diagnostic
    bad_meta = parse_skill_markdown(
        "---\nname: bm\ndescription: Valid desc\nmetadata:\n  nested:\n    a: 1\n---\nBody\n",
        validation="strict",
    )
    assert any(d.code == "invalid-metadata" for d in bad_meta.diagnostics)
    assert bad_meta.skill is None

    # Missing / blank description is ALWAYS error & skill=None even in lenient mode
    for mode in ("lenient", "strict"):
        no_desc = parse_skill_markdown("---\nname: x\n---\nBody\n", validation=mode)
        assert no_desc.skill is None
        assert any(d.code == "missing-description" and d.severity == "error" for d in no_desc.diagnostics)

    # Empty body -> warning in lenient, error + skill=None in strict
    empty_len = parse_skill_markdown("---\nname: eb\ndescription: D\n---\n   \n", validation="lenient")
    assert empty_len.skill is not None
    assert any(d.code == "empty-skill-body" and d.severity == "warning" for d in empty_len.diagnostics)
    empty_str = parse_skill_markdown("---\nname: eb\ndescription: D\n---\n   \n", validation="strict")
    assert empty_str.skill is None
    assert any(d.code == "empty-skill-body" and d.severity == "error" for d in empty_str.diagnostics)

    # Unicode lowercase name emits non-ascii-skill-name warning (still valid in lenient)
    uni = parse_skill_markdown("---\nname: café\ndescription: Coffee skill\n---\nBrew\n", validation="lenient")
    assert uni.skill is not None
    assert any(d.code == "non-ascii-skill-name" and d.severity == "warning" for d in uni.diagnostics)

    # Corrupt / unclosed YAML never throws -> returns skill=None + diagnostics
    unclosed = parse_skill_markdown("---\nname: x\ndescription: y\nno closing fence")
    assert unclosed.skill is None
    assert any(d.severity == "error" for d in unclosed.diagnostics)


def test_parse_skill_dir_and_discover_skills_security_and_bounds(tmp_path: Path):
    # parse_skill_dir raises 400 invalid-skill for missing, file, or symlink dir
    with pytest.raises(ServiceError) as ei_miss:
        parse_skill_dir(tmp_path / "does-not-exist")
    assert ei_miss.value.code == "invalid-skill" and ei_miss.value.status == 400

    plain_file = tmp_path / "not_a_dir"
    plain_file.write_text("hi", encoding="utf-8")
    with pytest.raises(ServiceError) as ei_file:
        parse_skill_dir(plain_file)
    assert ei_file.value.code == "invalid-skill" and ei_file.value.status == 400

    real_dir = _write_skill(tmp_path, "real_sk", "---\nname: real-sk\ndescription: Real\n---\nBody\n")
    sym_dir = tmp_path / "sym_sk"
    os.symlink(real_dir, sym_dir)
    with pytest.raises(ServiceError) as ei_sym:
        parse_skill_dir(sym_dir)
    assert ei_sym.value.code == "invalid-skill" and ei_sym.value.status == 400

    # Case-sensitive exact "SKILL.md" check (even on macOS APFS!)
    wrong_case = tmp_path / "wrong_case"
    wrong_case.mkdir()
    (wrong_case / "skill.md").write_text("---\nname: wrong\ndescription: Lowercase\n---\nBody\n", encoding="utf-8")
    wc_res = parse_skill_dir(wrong_case)
    assert wc_res.skill is None
    assert any(d.code == "missing-skill-md" for d in wc_res.diagnostics)

    # Resource classification, sorting, symlink skipping, binary unread safety, and max_resources truncation
    res_dir = _write_skill(
        tmp_path,
        "rich",
        "---\nname: rich\ndescription: Rich skill\n---\nRich body\n",
        extra_files={
            "scripts/check.py": b"print('ok')\n",
            "scripts/blob.bin": b"\xff\xfe\x00\x01binary-not-utf8",
            "references/guide.md": b"# Guide\n",
            "assets/logo.png": b"\x89PNG\r\n\x1a\n",
            "notes.txt": b"misc\n",
        },
    )
    os.symlink(plain_file, res_dir / "scripts" / "evil_link.py")
    pdir_res = parse_skill_dir(res_dir)
    assert pdir_res.skill is not None
    assert pdir_res.skill.sha256 == hashlib.sha256(b"Rich body").hexdigest()
    assert [(r.path, r.kind) for r in pdir_res.skill.resources] == [
        ("assets/logo.png", "asset"),
        ("notes.txt", "other"),
        ("references/guide.md", "reference"),
        ("scripts/blob.bin", "script"),
        ("scripts/check.py", "script"),
    ]
    assert any(d.code == "symlink-skipped" for d in pdir_res.diagnostics)
    assert pdir_res.skill.resources_truncated is False

    # Truncation at max_resources_per_skill=2
    trunc_res = parse_skill_dir(res_dir, max_resources_per_skill=2)
    assert trunc_res.skill is not None
    assert len(trunc_res.skill.resources) == 2
    assert trunc_res.skill.resources_truncated is True

    # discover_skills: multi-root, id_prefix validation, root-not-found, ignored dirs, stop-at-SKILL.md,
    # root-skill-ignored, empty-body skipped, invalid derived ID skipped, on_duplicate policies
    with pytest.raises(ServiceError) as ei_pref:
        discover_skills([tmp_path], id_prefix="../bad")
    assert ei_pref.value.code == "invalid-skill-id" and ei_pref.value.status == 400

    root1 = tmp_path / "r1"
    root2 = tmp_path / "r2"
    root1.mkdir()
    root2.mkdir()
    # Root-level SKILL.md -> root-skill-ignored
    (root1 / "SKILL.md").write_text("---\nname: root\ndescription: Should ignore\n---\nBody\n", encoding="utf-8")
    # Valid nested skill with a nested SKILL.md inside (must stop descending -> nested treated as resource!)
    _write_skill(
        root1,
        "domain/jvm",
        "---\nname: jvm\ndescription: JVM v1\n---\nJVM body v1\n",
        extra_files={"nested/SKILL.md": b"---\nname: nested\ndescription: Nested\n---\nNested\n"},
    )
    # Ignored directory `.git`
    _write_skill(root1, ".git/hidden", "---\nname: hidden\ndescription: Ignored\n---\nNo\n")
    # Empty body -> skipped
    _write_skill(root1, "empty_one", "---\nname: empty\ndescription: Empty\n---\n   \n")
    # Invalid ASCII derived ID -> skipped
    _write_skill(root1, "中文dir", "---\nname: cn\ndescription: Non-ASCII dir\n---\nBody\n")
    # Symlink dir inside root1 -> skipped
    os.symlink(real_dir, root1 / "linked_skill")
    # Root2 has duplicate domain/jvm + unique flat skill
    _write_skill(root2, "domain/jvm", "---\nname: jvm\ndescription: JVM v2\n---\nJVM body v2\n")
    _write_skill(root2, "pdf-tool", "---\nname: pdf-tool\ndescription: PDF\n---\nPDF body\n")

    missing_root = tmp_path / "missing_root"

    disc_first = discover_skills([root1, root2, missing_root], id_prefix="acme", on_duplicate="first-wins")
    ids_first = {s.id: s for s in disc_first.skills}
    assert sorted(ids_first) == ["acme/domain/jvm", "acme/pdf-tool"]
    assert ids_first["acme/domain/jvm"].body == "JVM body v1"
    # Nested SKILL.md was NOT discovered as a separate skill, and appears as resource!
    assert any(r.path == "nested/SKILL.md" for r in ids_first["acme/domain/jvm"].resources)
    diag_codes = {d.code for d in disc_first.diagnostics}
    assert {"root-not-found", "root-skill-ignored", "symlink-skipped", "empty-skill-body", "invalid-skill-id", "duplicate-skill-id"} <= diag_codes

    disc_last = discover_skills([root1, root2], on_duplicate="last-wins")
    assert {s.id: s.body for s in disc_last.skills}["domain/jvm"] == "JVM body v2"

    disc_err = discover_skills([root1, root2], on_duplicate="error")
    assert any(d.code == "duplicate-skill-id" and d.severity == "error" for d in disc_err.diagnostics)
    assert [s.body for s in disc_err.skills if s.id == "domain/jvm"] == ["JVM body v1"]

    disc_name = discover_skills([root2], id_strategy="name")
    assert sorted(s.id for s in disc_name.skills) == ["jvm", "pdf-tool"]


# ==============================================================================
# 2. HostSurface.skills, list_skills, Profile.knowledge, CAS .skill-blobs/ & Layout Guards
# ==============================================================================


def test_host_surface_skills_cas_storage_guards_and_corrupt_session(tmp_path: Path):
    async def run():
        # Storage layout guards against .skill-blobs collisions under BOTH volume and session lock scopes
        for scope in ("volume", "session"):
            for bad_storage in (
                {"lockScope": scope, "sessionsDir": ".skill-blobs"},
                {"lockScope": scope, "sessionsDir": ".SKILL-BLOBS/sub"},
                {"lockScope": scope, "lockFile": ".skill-blobs"},
                {"lockScope": scope, "lockFile": ".skill-blobs-wal"},
                {"lockScope": scope, "lockFile": ".skill-blobs-shm"},
                {"lockScope": scope, "lockFile": ".skill-blobs-journal"},
            ):
                with pytest.raises(ServiceError) as ei:
                    create_agent_server(
                        data_dir=tmp_path / "bad_layout",
                        storage=bad_storage,
                        profiles=[define_profile(id="p", instructions="I", models={"default": "prov/fast"})],
                        providers=[DEFAULT_PROVIDER],
                    )
                assert ei.value.code == "invalid-server-config" and ei.value.status == 400

        # Profile.knowledge rejects removed keys & invalid patterns & unregistered exact skills
        for bad_kw in (
            {"skillsDirectory": "/tmp/x"},
            {"onDemandSkills": ["a"]},
            {"discoverableSkills": []},
            {"allowedSkills": ["domain/*/card"]},
            {"allowedSkills": ["**"]},
        ):
            with pytest.raises(ServiceError) as ei_p:
                define_profile(id="p", instructions="I", models={"default": "prov/fast"}, knowledge=bad_kw)
            assert ei_p.value.code == "invalid-profile" and ei_p.value.status == 400

        p_unreg = define_profile(
            id="p",
            instructions="I",
            models={"default": "prov/fast"},
            knowledge={"defaultSkills": ["missing/skill"]},
        )
        with pytest.raises(ServiceError) as ei_unreg:
            create_agent_server(data_dir=tmp_path / "u", profiles=[p_unreg], providers=[DEFAULT_PROVIDER])
        assert ei_unreg.value.code == "skill-not-registered" and ei_unreg.value.status == 400

        # DiscoveredSkill + plain SkillDefinition dict registration strips host paths; list_skills & body-edit changed=True
        src_root = tmp_path / "src_skills"
        _write_skill(src_root, "core/base", "---\nname: base\ndescription: Base rules\n---\nBase body v1\n")
        disc = discover_skills([src_root])
        assert len(disc.skills) == 1

        plain_skill = {
            "id": "domain/jvm",
            "description": "JVM skill",
            "body": "JVM body v1",
            "whenToUse": "On Java projects",
            "rootDir": "/secret/host/path",
            "filePath": "/secret/host/path/SKILL.md",
        }
        p_with_skills = define_profile(
            id="main",
            instructions="Main",
            models={"default": "prov/fast"},
            knowledge={"defaultSkills": ["core/base"], "allowedSkills": ["core/*", "domain/*"]},
        )
        p_zero = define_profile(id="zero", instructions="Zero", models={"default": "prov/fast"})
        p_extra = define_profile(
            id="extra",
            instructions="Extra",
            models={"default": "prov/fast"},
            knowledge={"defaultSkills": ["domain/jvm"], "allowedSkills": ["domain/*"]},
        )

        # Coexistence of lockScope='session' + sessionsDir='' + .skill-blobs/
        vol_dir = tmp_path / "vol"
        sess_storage = StorageOptions(lock_scope="session", sessions_dir="", layout="per-session-dir")
        srv = create_agent_server(
            data_dir=vol_dir,
            storage=sess_storage,
            profiles=[p_with_skills, p_zero, p_extra],
            providers=[DEFAULT_PROVIDER],
            skills=[*disc.skills, plain_skill],
            protocol=MockProtocol(lambda _r: {"text": "ok", "stop": "stop"}),
        )
        try:
            listed = srv.list_skills()
            assert [s["id"] for s in listed] == ["core/base", "domain/jvm"]
            for item in listed:
                assert "body" not in item
                assert "rootDir" not in item and "filePath" not in item and "skillDir" not in item
            assert [s["id"] for s in srv.list_skills(prefix="domain/")] == ["domain/jvm"]

            # 0-skill session writes ZERO skills.json file
            s_zero = await srv.create_session(session_id="s-zero", profile_id="zero")
            zero_paths = session_paths_of(vol_dir, sess_storage, "s-zero")
            assert not zero_paths.skills_path.exists()
            # Incremental materialization on conversations.create for previously unmaterialized profile `extra`
            c_ex = await s_zero.conversations.create(profile_id="extra", parent_id="main", conversation_id="c_ex")
            assert c_ex.record()["activeBinding"]["loadedSkills"] == ["domain/jvm"]
            assert zero_paths.skills_path.is_file()
            manifest_zero = json.loads(zero_paths.skills_path.read_text(encoding="utf-8"))
            assert manifest_zero["version"] == 2 and "extra" in manifest_zero["profiles"]
            await s_zero.close()

            # Two sessions share deduplicated blobs in <dataDir>/.skill-blobs/
            s1 = await srv.create_session(session_id="s-one", profile_id="main")
            s2 = await srv.create_session(session_id="s-two", profile_id="main")
            blobs_dir = skill_blobs_dir_of(vol_dir)
            assert blobs_dir.is_dir()
            blob_files = sorted(p.name for p in blobs_dir.iterdir() if p.name.endswith(".md"))
            assert len(blob_files) == 2
            # list_sessions skips .skill-blobs
            assert ".skill-blobs" not in srv.list_sessions()
            assert sorted(srv.list_sessions()) == ["s-one", "s-two", "s-zero"]

            # delete_session preserves .skill-blobs/
            await s2.close()
            await srv.delete_session("s-two")
            assert sorted(p.name for p in blobs_dir.iterdir() if p.name.endswith(".md")) == blob_files

            # Editing skill body triggers changed=True & generation increment; without refreshOpenSessionSkills, s1 stays frozen
            gen_before = srv.generation
            plain_v2 = {**plain_skill, "body": "JVM body v2 EDITED"}
            upd = await srv.update_surface(skills=[*disc.skills, plain_v2])
            assert upd["changed"] is True
            assert srv.generation == gen_before + 1
            assert s1.skill_snapshot.read_body("domain/jvm") == "JVM body v1"
            await s1.close()

            # Corrupt skills.json (non-v2 or invalid JSON) -> 503 corrupt-session (NEVER silent empty)
            s1_paths = session_paths_of(vol_dir, sess_storage, "s-one")
            orig_manifest = s1_paths.skills_path.read_text(encoding="utf-8")
            s1_paths.skills_path.write_text('{"version": 1, "bodies": {}}', encoding="utf-8")
            with pytest.raises(ServiceError) as ei_v1:
                await srv.open_session("s-one")
            assert ei_v1.value.code == "corrupt-session" and ei_v1.value.status == 503

            s1_paths.skills_path.write_text("{corrupt json", encoding="utf-8")
            with pytest.raises(ServiceError) as ei_badjson:
                await srv.open_session("s-one")
            assert ei_badjson.value.code == "corrupt-session" and ei_badjson.value.status == 503

            # Restore manifest, tamper CAS blob bytes -> read_body / Turn Start raises 503 corrupt-session!
            s1_paths.skills_path.write_text(orig_manifest, encoding="utf-8")
            base_sha = json.loads(orig_manifest)["skills"]["core/base"]["sha256"]
            blob_path = blobs_dir / f"{base_sha}.md"
            orig_blob = blob_path.read_bytes()
            blob_path.write_bytes(b"TAMPERED BYTES")
            s1_open = await srv.open_session("s-one")
            with pytest.raises(ServiceError) as ei_tamper:
                s1_open.skill_snapshot.read_body("core/base")
            assert ei_tamper.value.code == "corrupt-session" and ei_tamper.value.status == 503

            # Symlinked blob in .skill-blobs/ -> write_skill_blob rejects with 503 storage-failed!
            blob_path.unlink()
            decoy = tmp_path / "decoy.md"
            decoy.write_bytes(orig_blob)
            os.symlink(decoy, blob_path)
            with pytest.raises(ServiceError) as ei_sym_read:
                s1_open.skill_snapshot.read_body("core/base")
            assert ei_sym_read.value.code == "corrupt-session" and ei_sym_read.value.status == 503
            await s1_open.close()

            with pytest.raises(ServiceError) as ei_sym_write:
                await srv.create_session(session_id="s-sym-fail", profile_id="main")
            assert ei_sym_write.value.code == "storage-failed" and ei_sym_write.value.status == 503
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 3. Unified resolve_spawn, inheritSkills, Symmetric Birth & Live ActiveBinding
# ==============================================================================


def test_resolve_spawn_inherit_skills_cancel_race_live_update_and_active_binding(tmp_path: Path):
    async def run():
        # Removed resolve_spawn_metadata MUST be rejected with 400 invalid-configuration!
        p_min = define_profile(id="p", instructions="I", models={"default": "prov/fast"})
        for bad_kw in ("resolve_spawn_metadata", "resolveSpawnMetadata"):
            with pytest.raises(ServiceError) as ei_rm:
                create_agent_server(
                    data_dir=tmp_path / "rm",
                    profiles=[p_min],
                    providers=[DEFAULT_PROVIDER],
                    **{bad_kw: lambda _c: None},
                )
            assert ei_rm.value.code == "invalid-configuration" and ei_rm.value.status == 400

        skills = [
            {"id": "core/audit", "description": "Core audit", "body": "CORE AUDIT BODY"},
            {"id": "domain/jvm", "description": "JVM domain", "body": "JVM DOMAIN BODY"},
            {"id": "domain/native", "description": "Native domain", "body": "NATIVE DOMAIN BODY"},
            {"id": "verifier/rubric", "description": "Verifier rubric", "body": "VERIFIER RUBRIC BODY"},
            {"id": "verifier/extra", "description": "Verifier extra", "body": "VERIFIER EXTRA BODY"},
        ]
        p_parent = define_profile(
            id="parent",
            instructions="Parent v1 instructions",
            instruction_presets={"strict": "Parent strict v1"},
            models={"default": "prov/fast"},
            knowledge={"defaultSkills": ["core/audit"], "allowedSkills": ["core/*", "domain/*"]},
            delegation={
                "allowedProfiles": ["verifier"],
                "maxDepth": 2,
                "maxActiveChildren": 1,
                "inheritSkills": "intersect",
            },
        )
        p_verifier = define_profile(
            id="verifier",
            instructions="Verifier base",
            instruction_presets={"poc": "Verifier PoC preset"},
            models={"default": "prov/fast"},
            knowledge={"defaultSkills": ["verifier/rubric"], "allowedSkills": ["verifier/*", "domain/*"]},
            task_board=True,
        )

        hook_entered = asyncio.Event()
        hook_release = asyncio.Event()
        seen_signals: list[Any] = []
        mode_box = ["full"]
        srv_box: list[Any] = []

        async def resolve_spawn_hook(ctx):
            seen_signals.append(ctx["signal"])
            mode = mode_box[0]
            if mode == "full":
                assert ctx["parentPinnedSkills"] == ["core/audit", "domain/jvm"]
                assert ctx["parentInstructionPreset"] == "strict"
                assert ctx["requestedSkills"] == ["domain/native"]
                return SpawnResolution(
                    metadata={"worktree": f"/tmp/wt-{ctx['childConversationId']}"},
                    instruction_preset="poc",
                    initial_tasks=[{"id": "t1", "title": "Verify PoC", "status": "pending"}],
                )
            if mode == "malformed":
                return {"unknownKey": 123}
            if mode == "clear_meta":
                return {"metadata": None, "skills": []}
            if mode == "cancel_wait":
                hook_entered.set()
                await hook_release.wait()
                return None
            if mode == "concurrent_update":
                # Lock-free update_surface inside resolve_spawn MUST NOT raise 409 reentrant-surface-update!
                p_ver_narrow = define_profile(
                    id="verifier",
                    instructions="Verifier base",
                    instruction_presets={"poc": "Verifier PoC preset"},
                    models={"default": "prov/fast"},
                    knowledge={"defaultSkills": ["verifier/rubric"], "allowedSkills": ["verifier/rubric"]},
                    task_board=True,
                )
                await srv_box[0].update_surface(
                    profiles=[p_parent, p_ver_narrow],
                    refresh_open_session_skills=True,
                )
                return None  # Top-level None -> inherit parent metadata & recompute live base_skills!
            return None

        def proto_script(req):
            msgs = req["payload"]["messages"]
            u_idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
            user_txt = msgs[u_idx]["content"]
            has_tool = any(m["role"] == "tool" for m in msgs[u_idx + 1 :])
            if has_tool:
                return {"text": "done", "stop": "stop"}
            if user_txt == "FORGE_META":
                return {"stop": "tools", "toolCalls": [{"id": "fm", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "verifier", "metadata": {"x": 1}})}]}
            if user_txt == "FORGE_SKILL":
                return {"stop": "tools", "toolCalls": [{"id": "fs", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "verifier", "skills": ["verifier/extra"]})}]}
            if user_txt == "SPAWN_FULL":
                return {"stop": "tools", "toolCalls": [{"id": "sf", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "verifier", "conversationId": "v_full", "skills": ["domain/native"]})}]}
            if user_txt == "SPAWN_BAD":
                return {"stop": "tools", "toolCalls": [{"id": "sb", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "verifier", "conversationId": "v_bad"})}]}
            if user_txt == "SPAWN_CLEAR":
                return {"stop": "tools", "toolCalls": [{"id": "sc", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "verifier", "conversationId": "v_clear"})}]}
            if user_txt == "SPAWN_CANCEL":
                return {"stop": "tools", "toolCalls": [{"id": "sx", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "verifier", "conversationId": "v_cancel"})}]}
            if user_txt == "SPAWN_LIVE_UPD":
                return {"stop": "tools", "toolCalls": [{"id": "su", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "verifier", "conversationId": "v_upd"})}]}
            return {"text": "ok", "stop": "stop"}

        proto = MockProtocol(proto_script)
        srv = create_agent_server(
            data_dir=tmp_path / "srv",
            profiles=[p_parent, p_verifier],
            providers=[DEFAULT_PROVIDER],
            skills=skills,
            protocol=proto,
            resolve_spawn=resolve_spawn_hook,
        )
        srv_box.append(srv)
        try:
            # Symmetric create_session validation
            with pytest.raises(ServiceError) as ei_ip:
                await srv.create_session(profile_id="parent", instruction_preset="missing")
            assert ei_ip.value.code == "invalid-instruction-preset" and ei_ip.value.status == 400
            with pytest.raises(ServiceError) as ei_sk:
                await srv.create_session(profile_id="parent", skills=["verifier/rubric"])
            assert ei_sk.value.code == "skill-not-allowed" and ei_sk.value.status == 400

            sess = await srv.create_session(
                session_id="s-spawn",
                profile_id="parent",
                skills=["core/audit", "domain/jvm"],
                instruction_preset="strict",
                metadata={"tenant": "t1"},
            )
            # Canonical ActiveBinding: instructions NOT copied, instructionPreset & loadedSkills persisted
            root_ab = sess.conversations.foreground().record()["activeBinding"]
            assert "instructions" not in root_ab
            assert root_ab["instructionPreset"] == "strict"
            assert root_ab["loadedSkills"] == ["core/audit", "domain/jvm"]

            # Live Layer 2 hot update of preset AND base instructions!
            await sess.submit("check live v1")
            await sess.when_idle()
            assert "Parent strict v1" in proto.requests[-1]["payload"]["messages"][0]["content"]

            p_parent_v2 = define_profile(
                id="parent",
                instructions="Parent v2 LIVE BASE",
                instruction_presets={"strict": "Parent strict v2 LIVE"},
                models={"default": "prov/fast"},
                knowledge={"defaultSkills": ["core/audit"], "allowedSkills": ["core/*", "domain/*"]},
                delegation={
                    "allowedProfiles": ["verifier"],
                    "maxDepth": 2,
                    "maxActiveChildren": 1,
                    "inheritSkills": "intersect",
                },
            )
            await srv.update_surface(profiles=[p_parent_v2, p_verifier])
            await sess.submit("check live v2")
            await sess.when_idle()
            assert "Parent strict v2 LIVE" in proto.requests[-1]["payload"]["messages"][0]["content"]

            # Directive(instructions, preset=None) clears preset back to live profile.instructions!
            await sess.directive("followUp", [{"type": "instructions", "preset": None}, {"type": "message", "content": "check base live"}])
            await sess.when_idle()
            assert "Parent v2 LIVE BASE" in proto.requests[-1]["payload"]["messages"][0]["content"]
            assert "instructionPreset" not in sess.conversations.foreground().record()["activeBinding"]
            # Restore preset="strict" for spawn context assertion
            await sess.directive("followUp", [{"type": "instructions", "preset": "strict"}])

            # 1. Model-supplied metadata -> invalid-arguments; model-supplied unauthorized skill -> 400 skill-not-allowed BEFORE hook!
            prev_sig_count = len(seen_signals)
            await sess.submit("FORGE_META")
            await sess.when_idle()
            assert sess.tool_facts("main")[-1]["error"]["code"] == "invalid-arguments"
            await sess.submit("FORGE_SKILL")
            await sess.when_idle()
            assert sess.tool_facts("main")[-1]["error"]["code"] == "skill-not-allowed"
            assert len(seen_signals) == prev_sig_count  # resolve_spawn NOT invoked!

            # 2. Full spawn with inheritSkills='intersect' + requestedSkills + resolve_spawn metadata/preset/initialTasks
            mode_box[0] = "full"
            await sess.submit("SPAWN_FULL")
            await sess.when_idle()
            v_full = sess.conversations.get("v_full").record()
            assert v_full["metadata"] == {"worktree": "/tmp/wt-v_full"}
            assert v_full["activeBinding"]["instructionPreset"] == "poc"
            assert "instructions" not in v_full["activeBinding"]
            # core/audit filtered out, verifier/rubric (default) + domain/jvm (intersect) + domain/native (requested)!
            assert v_full["activeBinding"]["loadedSkills"] == ["verifier/rubric", "domain/jvm", "domain/native"]
            assert sess.task_board("v_full")["items"][0]["title"] == "Verify PoC"
            await sess.conversations.close("v_full")

            # 3. Malformed return -> 400 invalid-spawn-resolution & releases slot
            mode_box[0] = "malformed"
            await sess.submit("SPAWN_BAD")
            await sess.when_idle()
            assert sess.tool_facts("main")[-1]["error"]["code"] == "invalid-spawn-resolution"
            assert sess.conversations.get("v_bad") is None
            assert sess._pending_spawn_ids == set()

            # 4. Explicit {"metadata": None, "skills": []} clears BOTH metadata and defaultSkills!
            mode_box[0] = "clear_meta"
            await sess.submit("SPAWN_CLEAR")
            await sess.when_idle()
            v_clear = sess.conversations.get("v_clear").record()
            assert "metadata" not in v_clear
            assert v_clear["activeBinding"]["loadedSkills"] == []
            await sess.conversations.close("v_clear")

            # 5. Cancellation during resolve_spawn aborts ctx["signal"], avoids zombie, and releases maxActiveChildren=1 slot!
            mode_box[0] = "cancel_wait"
            await sess.submit("SPAWN_CANCEL")
            await asyncio.wait_for(hook_entered.wait(), timeout=2.0)
            await sess.cancel_conversation("main")
            assert seen_signals[-1].aborted is True
            assert sess.conversations.get("v_cancel") is None
            assert sess._pending_spawn_counts_by_parent == {}

            # 6. Lock-free concurrent update_surface inside resolve_spawn + top-level None inherits parent metadata & drops removed candidate skill!
            # Note: first close session's v_full history? No, domain/jvm is only in v_full historical conversation, wait —
            # since v_full had domain/jvm pinned under verifier, update_surface with refresh_open_session_skills=True would protect v_full's domain/jvm with 409 skill-in-use!
            # Let's test this on a fresh session s-live without prior verifier history!
            s_live = await srv.create_session(
                session_id="s-live",
                profile_id="parent",
                skills=["core/audit", "domain/jvm"],
                metadata={"tenant": "live-t"},
            )
            mode_box[0] = "concurrent_update"
            # Close s-spawn so s-spawn's historical v_full doesn't block removing domain/* from verifier
            await sess.close()
            await s_live.submit("SPAWN_LIVE_UPD")
            await s_live.when_idle()
            v_upd = s_live.conversations.get("v_upd").record()
            # Top-level None inherited parent metadata AND Phase 2 excluded removed domain/jvm!
            assert v_upd["metadata"] == {"tenant": "live-t"}
            assert v_upd["activeBinding"]["loadedSkills"] == ["verifier/rubric"]
            await s_live.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 4. Turn-Start pinned_skill_snapshot, KV-Cache-Safe load_skill, Disclosure & search_skills
# ==============================================================================


def test_turn_start_pinned_snapshot_kv_safe_load_skill_overflow_and_two_stage_disclosure(tmp_path: Path):
    async def run():
        inline_20k = "INLINE_SKILL_20K_" + ("A" * 20_000)
        overflow_48k = "OVERFLOW_SKILL_48K_" + ("你好🔥" * 6_000)  # ~60 KiB UTF-8 > 32 KiB
        many_resources = [
            {"path": f"references/deep/architecture/handbook/section_spec_document_{i:03d}.md", "kind": "reference"}
            for i in range(120)
        ]

        skills = [
            {"id": "core/pinned", "description": "Pinned rule", "body": "PINNED_BODY_V1"},
            {"id": "domain/inline20k", "description": "Medium 20 KiB skill", "body": inline_20k, "whenToUse": "Medium tasks"},
            {
                "id": "domain/huge48k",
                "description": "Huge >32 KiB skill with many resources",
                "body": overflow_48k,
                "compatibility": "Python 3.11+",
                "resources": many_resources,
            },
            {"id": "flat-skill", "description": "Top-level flat skill for namespace test", "body": "FLAT BODY"},
            {"id": "ops/deploy", "description": "Deployment checklist", "body": "DEPLOY BODY"},
        ]

        # Test A: Turn-Start pinned_skill_snapshot + KV-cache-safe load_skill (inline 20k & overflow 48k reconstruction)
        p_main = define_profile(
            id="main",
            instructions="Main",
            models={"default": "prov/fast"},
            tools=["wait_tool"],
            tool_scheduling={"maxConcurrentTools": 2},
            knowledge={
                "defaultSkills": ["core/pinned"],
                "allowedSkills": ["*"],
                "disclosure": "auto",
                "catalogBudgetTokens": 2048,
            },
        )
        # Test B: Non-silent search mode (budget overflow + search_only)
        p_search = define_profile(
            id="search_prof",
            instructions="Search",
            models={"default": "prov/fast"},
            knowledge={
                "defaultSkills": ["core/pinned"],
                "allowedSkills": ["*"],
                "disclosure": "auto",
                "catalogBudgetTokens": 10,  # forces search mode!
            },
        )

        wait_entered = asyncio.Event()
        wait_release = asyncio.Event()

        async def _wait_exec(_a, _c):
            wait_entered.set()
            await wait_release.wait()
            return {"waited": True}

        wait_tool = define_tool(
            name="wait_tool",
            description="Wait",
            parameters={"type": "object", "properties": {}},
            execute=_wait_exec,
        )

        pages_collected: list[str] = []
        p1_ref_box: list[str] = []

        def proto_script(req):
            msgs = req["payload"]["messages"]
            sys_prompt = msgs[0]["content"]
            u_idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
            user_txt = msgs[u_idx]["content"]
            tool_msgs = [m for m in msgs[u_idx + 1 :] if m["role"] == "tool"]

            if user_txt == "MID_TURN_REFRESH":
                if not tool_msgs:
                    return {"stop": "tools", "toolCalls": [{"id": "w1", "name": "wait_tool", "arguments": "{}"}]}
                return {"text": f"step2_sys_has_v1={'PINNED_BODY_V1' in sys_prompt}", "stop": "stop"}

            if user_txt == "LOAD_20K_AND_BAD_ARGS":
                if not tool_msgs:
                    return {
                        "stop": "tools",
                        "toolCalls": [
                            {"id": "ls_bad", "name": "load_skill", "arguments": json.dumps({"skillId": "domain/inline20k"})},
                            {"id": "ls_miss", "name": "load_skill", "arguments": json.dumps({"id": "no/such"})},
                            {"id": "ls_ok", "name": "load_skill", "arguments": json.dumps({"id": "domain/inline20k"})},
                        ],
                    }
                return {"text": "inline-20k-done", "stop": "stop"}

            if user_txt == "LOAD_HUGE_AND_PAGE":
                if not tool_msgs:
                    return {"stop": "tools", "toolCalls": [{"id": "ls_huge", "name": "load_skill", "arguments": json.dumps({"id": "domain/huge48k"})}]}
                last_payload = json.loads(tool_msgs[-1]["content"])
                if len(tool_msgs) == 1:
                    assert last_payload["truncated"] is True
                    assert last_payload["resourcesTruncated"] is True
                    assert len(tool_msgs[-1]["content"].encode("utf-8")) <= MODEL_OUTPUT_BYTES
                    p1_ref_box.append(last_payload["artifactRef"])
                    pages_collected.append(last_payload["preview"])
                    return {
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "ra_1",
                            "name": "read_artifact",
                            "arguments": json.dumps({"artifactRef": last_payload["artifactRef"], "offset": last_payload["nextOffset"], "limit": 99_999}),
                        }],
                    }
                # Terminal self-capping read_artifact page
                assert len(tool_msgs[-1]["content"].encode("utf-8")) <= MODEL_OUTPUT_BYTES
                pages_collected.append(last_payload["text"])
                if not last_payload["done"]:
                    return {
                        "stop": "tools",
                        "toolCalls": [{
                            "id": f"ra_{len(tool_msgs)}",
                            "name": "read_artifact",
                            "arguments": json.dumps({"artifactRef": p1_ref_box[0], "offset": last_payload["nextOffset"], "limit": 8192}),
                        }],
                    }
                return {"text": "paged-all", "stop": "stop"}

            if user_txt == "SEARCH_SKILLS_TEST":
                tool_names = {t["name"] for t in (req["payload"].get("tools") or [])}
                assert "search_skills" in tool_names and "load_skill" in tool_names and "read_artifact" in tool_names
                assert '<available_skills mode="search" total="4">' in sys_prompt
                assert "(root) (1)" in sys_prompt and "domain/* (2)" in sys_prompt and "ops/* (1)" in sys_prompt
                if not tool_msgs:
                    return {
                        "stop": "tools",
                        "toolCalls": [
                            {"id": "ss_all", "name": "search_skills", "arguments": json.dumps({"query": "*", "limit": 999})},
                            {"id": "ss_pref", "name": "search_skills", "arguments": json.dumps({"query": "deploy", "prefix": "ops/"})},
                            {"id": "ss_blank", "name": "search_skills", "arguments": json.dumps({"query": "   "})},
                            {"id": "ss_badpref", "name": "search_skills", "arguments": json.dumps({"query": "x", "prefix": "../bad"})},
                        ],
                    }
                return {"text": "search-done", "stop": "stop"}

            return {"text": f"next_sys_has_v2={'PINNED_BODY_V2' in sys_prompt}", "stop": "stop"}

        proto = MockProtocol(proto_script)
        srv = create_agent_server(
            data_dir=tmp_path / "srv",
            profiles=[p_main, p_search],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[wait_tool],
            skills=skills,
            protocol=proto,
        )
        try:
            sess = await srv.create_session(session_id="s-kv", profile_id="main")

            # 1. Turn-Start pinned_skill_snapshot: mid-turn refresh does NOT mutate Layer 3 until NEXT turn!
            await sess.submit("MID_TURN_REFRESH")
            await asyncio.wait_for(wait_entered.wait(), timeout=2.0)
            skills_v2 = [{"id": "core/pinned", "description": "Pinned rule", "body": "PINNED_BODY_V2"}, *skills[1:]]
            await srv.update_surface(skills=skills_v2, refresh_open_session_skills=True)
            wait_release.set()
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["output"] == "step2_sys_has_v1=True"
            # Step 1 and Step 2 system prompts are byte-for-byte identical!
            assert proto.requests[0]["payload"]["messages"][0]["content"] == proto.requests[1]["payload"]["messages"][0]["content"]

            # Next turn picks up PINNED_BODY_V2
            await sess.submit("NEXT_TURN")
            await sess.when_idle()
            assert sess.turns("main")[-1]["output"] == "next_sys_has_v2=True"

            # 2. KV-cache-safe load_skill({ id }) inline 20 KiB + tool_scheduling enabled -> ZERO prefix mutation, ZERO corrupt-session on reopen!
            req_start = len(proto.requests)
            await sess.submit("LOAD_20K_AND_BAD_ARGS")
            await sess.when_idle()
            assert proto.requests[req_start]["payload"]["messages"][0]["content"] == proto.requests[req_start + 1]["payload"]["messages"][0]["content"]
            assert sess.conversations.foreground().record()["activeBinding"]["loadedSkills"] == ["core/pinned"]
            recent_facts = sess.tool_facts("main")[-3:]
            assert recent_facts[0]["error"]["code"] == "invalid-arguments"  # legacy skillId rejected!
            assert recent_facts[1]["error"]["code"] == "skill-not-found"    # missing id -> 404!
            assert recent_facts[2]["status"] == "succeeded"
            assert sess.tool_value(recent_facts[2]["callRef"])["content"] == inline_20k

            # 3. Overflow > 32 KiB load_skill -> preview <= 8192 B + resourcesTruncated + exact byte-for-byte read_artifact reconstruction!
            await sess.submit("LOAD_HUGE_AND_PAGE")
            await sess.when_idle()
            assert sess.turns("main")[-1]["output"] == "paged-all"
            assert "".join(pages_collected) == overflow_48k
            # Verify read_artifact calls NEVER generated secondary continuations!
            for f in sess.tool_facts("main"):
                if f["name"] == "read_artifact":
                    assert "continuation" not in f

            # Cold reopen succeeds with ZERO corrupt-session!
            await sess.close()
            s_reopen = await srv.open_session("s-kv")
            assert s_reopen.turns("main")[-1]["output"] == "paged-all"
            await s_reopen.close()

            # 4. Non-silent two-stage disclosure & search_skills (excludes pinned core/pinned!)
            s_srch = await srv.create_session(session_id="s-search", profile_id="search_prof")
            await s_srch.submit("SEARCH_SKILLS_TEST")
            await s_srch.when_idle()
            srch_facts = s_srch.tool_facts("main")
            all_res = s_srch.tool_value(srch_facts[0]["callRef"])
            assert all_res["totalMatched"] == 4
            assert "core/pinned" not in [m["id"] for m in all_res["matches"]]
            pref_res = s_srch.tool_value(srch_facts[1]["callRef"])
            assert [m["id"] for m in pref_res["matches"]] == ["ops/deploy"]
            assert srch_facts[2]["error"]["code"] == "invalid-arguments"
            assert srch_facts[3]["error"]["code"] == "invalid-arguments"
            await s_srch.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 5. Terminal Self-Capping read_artifact, to_model_parts '\n', Fork p1. & Multi-Hop Handoff
# ==============================================================================


def test_encode_artifact_page_escaping_multibyte_progress_and_fork_multihop_p1(tmp_path: Path):
    # 5a. Pure encoder stress test: heavy JSON escaping (\n, \", \\, \u0000) + 4-byte emoji + limit=1..3 progress
    ref = "p1." + ("a" * 64)
    evil = ('"\\\n\x00🔥你' * 2500).encode("utf-8")
    offset = 0
    reconstructed = bytearray()
    steps = 0
    while offset < len(evil):
        page, raw_json_str = encode_artifact_page(evil, ref, offset, 8192, max_json_bytes=MODEL_OUTPUT_BYTES)
        raw_json = raw_json_str.encode("utf-8")
        assert len(raw_json) <= MODEL_OUTPUT_BYTES
        assert page["nextOffset"] > offset
        reconstructed.extend(page["text"].encode("utf-8"))
        offset = page["nextOffset"]
        steps += 1
        if page["done"]:
            break
    assert bytes(reconstructed) == evil and steps > 1

    # limit in (1, 2, 3) on 4-byte UTF-8 emoji strictly advances 1 code point (zero infinite loop!)
    emoji_data = "🔥🚀".encode("utf-8")
    for lim in (1, 2, 3):
        p1, p1_raw = encode_artifact_page(emoji_data, ref, 0, lim, max_json_bytes=MODEL_OUTPUT_BYTES)
        assert len(p1_raw.encode("utf-8")) <= MODEL_OUTPUT_BYTES
        assert p1["text"] == "🔥" and p1["nextOffset"] == 4 and p1["done"] is False
    eof_page, _eof_raw = encode_artifact_page(emoji_data, ref, len(emoji_data), 8192, max_json_bytes=MODEL_OUTPUT_BYTES)
    assert eof_page == {"artifactRef": ref, "text": "", "nextOffset": 8, "totalBytes": 8, "done": True}

    # 5b. to_model_parts joins text with '\n' and preserves images when overflowing 8192 B
    png_b64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
    t_parts = define_tool(
        name="multi_part",
        description="Multi part",
        parameters={"type": "object", "properties": {}},
        execute=lambda _a, _c: {"ok": True},
        to_model_parts=lambda _v: [
            {"type": "text", "text": "FIRST_LINE"},
            {"type": "text", "text": "SECOND_" + ("Z" * 10_000)},
            {"type": "image", "mediaType": "image/png", "data": png_b64},
        ],
    )
    proj = projected_content(
        t_parts,
        {"value": {"ok": True}},
        {"ok": True},
        call_ref="c-mp",
        artifacts_dir=tmp_path / "arts",
        session_id="s-mp",
    )
    assert proj["continuation"] is not None
    assert len([p for p in proj["parts"] if p["type"] == "image"]) == 1
    stored_raw = (tmp_path / "arts" / f"{proj['continuation']['digest']}.json").read_text(encoding="utf-8")
    assert stored_raw.startswith("FIRST_LINE\nSECOND_")

    # 5c. Multi-hop p1. handoff (grandchild -> parent -> root without producer tool) + fork_session p1. literal lookup & missing continuation 503
    async def run():
        big_tool = define_tool(
            name="produce_big",
            description="Big output",
            parameters={"type": "object", "properties": {}},
            execute=lambda _a, _c: "GRANDCHILD_PAYLOAD_" + ("Q" * 12_000),
        )
        p_root = define_profile(
            id="root",
            instructions="Root",
            models={"default": "prov/fast"},
            tools=[],  # Root does NOT have produce_big!
            delegation={"allowedProfiles": ["mid"], "maxDepth": 2, "maxActiveChildren": 2, "allowCommunication": True},
        )
        p_mid = define_profile(
            id="mid",
            instructions="Mid",
            models={"default": "prov/fast"},
            tools=[],
            delegation={"allowedProfiles": ["leaf"], "maxDepth": 1, "maxActiveChildren": 2, "allowCommunication": True},
        )
        p_leaf = define_profile(
            id="leaf",
            instructions="Leaf",
            models={"default": "prov/fast"},
            tools=["produce_big"],
            delegation={"allowedProfiles": [], "maxDepth": 0, "maxActiveChildren": 0, "allowCommunication": True},
        )
        p1_box: list[str] = []

        def script(req):
            msgs = req["payload"]["messages"]
            u_idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
            txt = msgs[u_idx]["content"]
            inbox_tcids = {
                tc["id"]
                for m in msgs[u_idx + 1 :]
                if m["role"] == "assistant"
                for tc in [*(m.get("toolCalls") or ()), *(m.get("blocks") or ())]
                if isinstance(tc, dict) and tc.get("name") == "conversation_inbox_delivery" and tc.get("id")
            }
            has_tool = any(
                m["role"] == "tool" and (m.get("callId") or m.get("toolCallId")) not in inbox_tcids
                for m in msgs[u_idx + 1 :]
            )
            if has_tool:
                return {"text": "done", "stop": "stop"}
            if txt == "PRODUCE":
                return {"stop": "tools", "toolCalls": [{"id": "pb", "name": "produce_big", "arguments": "{}"}]}
            if txt == "SEND_BAD_UUID":
                return {"stop": "tools", "toolCalls": [{"id": "bu", "name": "conversation_send", "arguments": json.dumps({"targetId": "mid", "content": "bad", "artifactRefs": ["bare-uuid-not-allowed"]})}]}
            if txt == "SEND_TO_MID":
                return {"stop": "tools", "toolCalls": [{"id": "sm", "name": "conversation_send", "arguments": json.dumps({"targetId": "mid", "content": "fwd", "autoWake": False, "artifactRefs": [p1_box[0]]})}]}
            if txt == "FWD_TO_ROOT":
                return {"stop": "tools", "toolCalls": [{"id": "fr", "name": "conversation_send", "arguments": json.dumps({"targetId": "main", "content": "to root", "autoWake": False, "artifactRefs": [p1_box[0]]})}]}
            if txt == "ROOT_READ":
                return {
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "ra_callref", "name": "read_artifact", "arguments": json.dumps({"callRef": p1_box[0]})},
                        {"id": "ra_bool", "name": "read_artifact", "arguments": json.dumps({"artifactRef": p1_box[0], "offset": True})},
                        {"id": "ra_oob", "name": "read_artifact", "arguments": json.dumps({"artifactRef": p1_box[0], "offset": 999_999})},
                        {"id": "ra_ok", "name": "read_artifact", "arguments": json.dumps({"artifactRef": p1_box[0], "offset": 0, "limit": 64})},
                    ],
                }
            return {"text": "ok", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path / "mh",
            profiles=[p_root, p_mid, p_leaf],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[big_tool],
            protocol=MockProtocol(script),
        )
        try:
            sess = await srv.create_session(session_id="s-mh", profile_id="root")
            mid = await sess.conversations.create(profile_id="mid", parent_id="main", conversation_id="mid")
            leaf = await sess.conversations.create(
                profile_id="leaf",
                parent_id="mid",
                conversation_id="leaf",
                tool_pool={"mode": "locked", "tools": ["produce_big"]},
            )

            await leaf.submit("PRODUCE")
            await sess.when_idle()
            leaf_fact = sess.tool_facts("leaf")[0]
            p1_ref = leaf_fact["continuation"]["p1"]
            assert p1_ref.startswith("p1.")
            p1_box.append(p1_ref)

            # Bare UUID rejected with invalid-input
            await leaf.submit("SEND_BAD_UUID")
            await sess.when_idle()
            assert sess.tool_facts("leaf")[-1]["error"]["code"] == "invalid-input"

            # Multi-hop: leaf -> mid -> main (preserving original producer callRef!)
            await leaf.submit("SEND_TO_MID")
            await sess.when_idle()
            await mid.submit("FWD_TO_ROOT")
            await sess.when_idle()
            assert sess.tool_facts("mid")[-1]["status"] == "succeeded"

            # Root reads p1_ref directly AND rejects callRef/bool/oob
            await sess.submit("ROOT_READ")
            await sess.when_idle()
            main_inbox = [
                v
                for k, v in sess.records.items()
                if k.startswith("conv:main:inbox:") and isinstance(v, dict)
            ]
            assert main_inbox and main_inbox[-1]["artifactProducers"][p1_ref] == leaf_fact["callRef"]
            root_facts = sess.tool_facts("main")
            assert root_facts[0]["error"]["code"] == "invalid-arguments"
            assert root_facts[1]["error"]["code"] == "invalid-arguments"
            assert root_facts[2]["error"]["code"] == "invalid-arguments"
            assert root_facts[3]["status"] == "succeeded"
            assert "GRANDCHILD_PAYLOAD_" in sess.tool_value(root_facts[3]["callRef"])["text"]

            # Fork session under a BRAND NEW sessionId -> historical p1. STILL resolves via literal match!
            forked = await srv.fork_session("s-mh", new_session_id="s-mh-fork")
            await forked.submit("ROOT_READ")
            await forked.when_idle()
            fork_ra = [f for f in forked.tool_facts("main") if f["name"] == "read_artifact"][-1]
            assert fork_ra["status"] == "succeeded"
            assert "GRANDCHILD_PAYLOAD_" in forked.tool_value(fork_ra["callRef"])["text"]
            await forked.close()

            # Deleting required continuation.digest + ".json" makes fork_session fail with 503 artifact-unavailable!
            cont_digest = leaf_fact["continuation"]["digest"]
            cont_file = sess.artifacts_dir / f"{cont_digest}.json"
            assert cont_file.is_file()
            cont_file.unlink()
            with pytest.raises(ServiceError) as ei_fork_miss:
                await srv.fork_session("s-mh", new_session_id="s-mh-fork-fail")
            assert ei_fork_miss.value.code == "artifact-unavailable" and ei_fork_miss.value.status == 503
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 6. Structural implementation_hash v6, M1->M2->M1 Reconciliation, Rewind & Preset Integrity
# ==============================================================================


def test_structural_implementation_hash_v6_reconciliation_and_referential_guards(tmp_path: Path):
    async def run():
        skills_v1 = [{"id": "sk/a", "description": "Skill A", "body": "Body A"}]
        skills_v2 = [*skills_v1, {"id": "sk/b", "description": "Skill B", "body": "Body B"}]

        prov_v1 = {
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://v1.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [
                {"id": "m1", "contextTokens": 64_000, "maxOutputTokens": 4096},
                {"id": "m2", "contextTokens": 64_000, "maxOutputTokens": 4096},
                {"id": "m3", "contextTokens": 64_000, "maxOutputTokens": 4096},
            ],
        }
        p_main_v1 = define_profile(
            id="main",
            instructions="Main v1",
            instruction_presets={"strict": "Strict v1"},
            models={"default": "prov/m1", "allowed": ["prov/m1", "prov/m2"]},
            completion={"mode": "open", "settlePresets": {"gate1": lambda _c: {"action": "settle"}}},
            knowledge={"defaultSkills": ["sk/a"], "allowedSkills": ["sk/*"]},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 1, "maxActiveChildren": 2},
        )
        p_worker_v1 = define_profile(
            id="worker",
            instructions="Worker v1",
            models={"default": "prov/m1"},
        )

        srv1 = create_agent_server(
            data_dir=tmp_path / "ih",
            profiles=[p_main_v1, p_worker_v1],
            providers=[prov_v1],
            skills=skills_v1,
            protocol=MockProtocol(lambda _r: {"text": "ok", "stop": "stop"}),
        )
        try:
            sess = await srv1.create_session(
                session_id="s-ih",
                profile_id="main",
                instruction_preset="strict",
            )
            await sess.directive("followUp", [{"type": "settlePolicy", "preset": "gate1"}, {"type": "message", "content": "turn1"}])
            await sess.when_idle()
            pt_base = sess.safe_points()[-1]["pointId"]

            # Live update_surface MUST block deleting in-use instructionPreset or settlePreset with 409 surface-in-use!
            p_no_inst = define_profile(
                id="main",
                instructions="Main v1",
                instruction_presets={},
                models={"default": "prov/m1", "allowed": ["prov/m1", "prov/m2"]},
                completion={"mode": "open", "settlePresets": {"gate1": lambda _c: {"action": "settle"}}},
                knowledge={"defaultSkills": ["sk/a"], "allowedSkills": ["sk/*"]},
                delegation={"allowedProfiles": ["worker"], "maxDepth": 1, "maxActiveChildren": 2},
            )
            with pytest.raises(ServiceError) as ei_ip:
                await srv1.update_surface(profiles=[p_no_inst, p_worker_v1])
            assert ei_ip.value.code == "surface-in-use" and ei_ip.value.status == 409

            p_no_settle = define_profile(
                id="main",
                instructions="Main v1",
                instruction_presets={"strict": "Strict v1"},
                models={"default": "prov/m1", "allowed": ["prov/m1", "prov/m2"]},
                completion={"mode": "open", "settlePresets": {}},
                knowledge={"defaultSkills": ["sk/a"], "allowedSkills": ["sk/*"]},
                delegation={"allowedProfiles": ["worker"], "maxDepth": 1, "maxActiveChildren": 2},
            )
            with pytest.raises(ServiceError) as ei_sp:
                await srv1.update_surface(profiles=[p_no_settle, p_worker_v1])
            assert ei_sp.value.code == "surface-in-use" and ei_sp.value.status == 409

            # Atomic BINDING_KEY reconciliation: M1 -> M2 -> M1 stays compatible at EVERY step!
            await sess.directive("followUp", [{"type": "model", "model": "prov/m2"}, {"type": "message", "content": "on m2"}])
            await sess.when_idle()
            assert sess.implementation_info()["compatible"] is True
            h_m2 = sess.implementation_info()["boundHash"]

            # Create child worker, emit safe point, rewind to pt_base -> compatible!
            c_w = await sess.conversations.create(profile_id="worker", parent_id="main", conversation_id="cw1")
            await c_w.submit("hi w")
            await sess.when_idle()
            pt_with_worker = sess.safe_points()[-1]["pointId"]

            await sess.directive("followUp", [{"type": "model", "model": "prov/m1"}, {"type": "message", "content": "back to m1"}])
            await sess.when_idle()
            assert sess.implementation_info()["compatible"] is True
            assert sess.implementation_info()["boundHash"] != h_m2

            # Rewind to pt_base (before worker existed) -> active branch only has main + m1!
            await sess.rewind(point_id=pt_base)
            assert sess.implementation_info()["compatible"] is True
            await sess.close()
        finally:
            await srv1.close()

        # Restart A: soft changes ONLY (instructions, workspaceInstructions, limits, skills_v2, new m3 in allowed) -> ZERO 409!
        p_main_soft = define_profile(
            id="main",
            instructions="Main SOFT UPDATED",
            instruction_presets={"strict": "Strict SOFT UPDATED", "extra": "New preset"},
            models={"default": "prov/m1", "allowed": ["prov/m1", "prov/m2", "prov/m3"]},
            completion={"mode": "open", "settlePresets": {"gate1": lambda _c: {"action": "settle"}, "gate2": lambda _c: {"action": "settle"}}},
            knowledge={"defaultSkills": ["sk/a"], "allowedSkills": ["sk/*"], "staticText": "New static text"},
            limits={"maxTurnSteps": 50},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 1, "maxActiveChildren": 2},
        )
        # Note: change worker structurally (retention="ephemeral") while worker is ONLY on frozen branch pt_with_worker!
        p_worker_struct = define_profile(
            id="worker",
            instructions="Worker v1",
            models={"default": "prov/m1"},
            retention="ephemeral",
        )
        srv_soft = create_agent_server(
            data_dir=tmp_path / "ih",
            profiles=[p_main_soft, p_worker_struct],
            providers=[prov_v1],
            skills=skills_v2,
            workspace_instructions="Brand new WS instructions",
            protocol=MockProtocol(lambda _r: {"text": "soft-ok", "stop": "stop"}),
        )
        try:
            s_soft = await srv_soft.open_session("s-ih")
            assert s_soft.implementation_info()["compatible"] is True
            # Rewinding into frozen branch pt_with_worker where worker structurally drifted offline -> 409 implementation-incompatible!
            with pytest.raises(ServiceError) as ei_rw_drift:
                await s_soft.rewind(point_id=pt_with_worker)
            assert ei_rw_drift.value.code == "implementation-incompatible" and ei_rw_drift.value.status == 409
            await s_soft.close()
        finally:
            await srv_soft.close()

        # Restart B: Delete in-use instructionPreset `strict` -> compatible=False & rebind() -> 400 invalid-instruction-preset!
        p_main_del_inst = define_profile(
            id="main",
            instructions="Main",
            instruction_presets={},
            models={"default": "prov/m1", "allowed": ["prov/m1", "prov/m2"]},
            completion={"mode": "open", "settlePresets": {"gate1": lambda _c: {"action": "settle"}}},
            knowledge={"defaultSkills": ["sk/a"], "allowedSkills": ["sk/*"]},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 1, "maxActiveChildren": 2},
        )
        srv_del_inst = create_agent_server(
            data_dir=tmp_path / "ih",
            profiles=[p_main_del_inst, p_worker_v1],
            providers=[prov_v1],
            skills=skills_v1,
        )
        try:
            s_di = await srv_del_inst.open_session("s-ih")
            info = s_di.implementation_info()
            assert info["compatible"] is False
            assert info["missingInstructionPresets"] == ["strict"]
            with pytest.raises(ServiceError) as ei_rb:
                await s_di.rebind()
            assert ei_rb.value.code == "invalid-instruction-preset" and ei_rb.value.status == 400
            await s_di.close()
        finally:
            await srv_del_inst.close()

        # Restart C: Delete in-use settlePreset `gate1` -> compatible=False & rebind() -> 400 invalid-settle-preset!
        p_main_del_settle = define_profile(
            id="main",
            instructions="Main",
            instruction_presets={"strict": "Strict"},
            models={"default": "prov/m1", "allowed": ["prov/m1", "prov/m2"]},
            completion={"mode": "open", "settlePresets": {}},
            knowledge={"defaultSkills": ["sk/a"], "allowedSkills": ["sk/*"]},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 1, "maxActiveChildren": 2},
        )
        srv_del_settle = create_agent_server(
            data_dir=tmp_path / "ih",
            profiles=[p_main_del_settle, p_worker_v1],
            providers=[prov_v1],
            skills=skills_v1,
        )
        try:
            s_ds = await srv_del_settle.open_session("s-ih")
            info_ds = s_ds.implementation_info()
            assert info_ds["compatible"] is False
            assert info_ds["missingSettlePresets"] == ["gate1"]
            with pytest.raises(ServiceError) as ei_rbs:
                await s_ds.rebind()
            assert ei_rbs.value.code == "invalid-settle-preset" and ei_rbs.value.status == 400
            await s_ds.close()
        finally:
            await srv_del_settle.close()

    asyncio.run(run())


def test_read_artifact_mount_predicate_incremental_spawn_materialization_and_budget_none(tmp_path: Path):
    async def run():
        # 1. Toolless profile with ONLY load_skill mounts read_artifact; after overflow & removing skills,
        #    hasOwnPersistedArtifacts STILL mounts read_artifact! Also allowed-tools NEVER auto-grants tool permissions!
        huge_skill = {
            "id": "only/huge",
            "description": "Huge skill",
            "body": "HUGE_ONLY_" + ("B" * 40_000),
            "allowedTools": ["secret_domain_tool"],
        }
        secret_tool = define_tool(
            name="secret_domain_tool",
            description="Secret",
            parameters={"type": "object", "properties": {}},
            execute=lambda _a, _c: {"secret": 1},
        )
        p_only_skill = define_profile(
            id="only_skill",
            instructions="Only skill",
            models={"default": "prov/fast"},
            tools=[],
            knowledge={"allowedSkills": ["only/huge"], "disclosure": "inline"},
        )
        p_unlimited = define_profile(
            id="unlim",
            instructions="Unlim",
            models={"default": "prov/fast"},
            knowledge={
                "allowedSkills": ["*"],
                "disclosure": "auto",
                "catalogBudgetTokens": None,  # explicit unlimited!
            },
        )
        p_search_only = define_profile(
            id="srch_only",
            instructions="Search only",
            models={"default": "prov/fast"},
            knowledge={"allowedSkills": ["only/huge"], "disclosure": "search_only"},
        )

        # Big list of skills whose inline catalog easily exceeds 2048 tokens
        bulk_skills = [
            huge_skill,
            *[
                {
                    "id": f"bulk/sk_{i:03d}",
                    "description": f"Detailed bulk skill number {i:03d} " + ("x" * 120),
                    "body": f"Body {i}",
                }
                for i in range(60)
            ],
        ]

        seen_tools_by_user: dict[str, set[str]] = {}

        def script(req):
            msgs = req["payload"]["messages"]
            u_idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
            txt = msgs[u_idx]["content"]
            tnames = {t["name"] for t in (req["payload"].get("tools") or [])}
            seen_tools_by_user[txt] = tnames
            has_tool = any(m["role"] == "tool" for m in msgs[u_idx + 1 :])
            if has_tool:
                return {"text": "ok", "stop": "stop"}
            if txt == "LOAD_HUGE":
                return {"stop": "tools", "toolCalls": [{"id": "lh", "name": "load_skill", "arguments": json.dumps({"id": "only/huge"})}]}
            return {"text": "ok", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path / "mp",
            profiles=[p_only_skill, p_unlimited, p_search_only],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[secret_tool],
            skills=bulk_skills,
            protocol=MockProtocol(script),
        )
        try:
            # Explicit catalogBudgetTokens=None keeps inline catalog even > 2048 tokens (no search_skills)
            s_unlim = await srv.create_session(session_id="s-unlim", profile_id="unlim")
            await s_unlim.submit("CHECK_UNLIM")
            await s_unlim.when_idle()
            assert "load_skill" in seen_tools_by_user["CHECK_UNLIM"]
            assert "search_skills" not in seen_tools_by_user["CHECK_UNLIM"]
            assert "secret_domain_tool" not in seen_tools_by_user["CHECK_UNLIM"]
            await s_unlim.close()

            # disclosure="search_only" ALWAYS mounts search_skills + load_skill even for 1 skill
            s_so = await srv.create_session(session_id="s-so", profile_id="srch_only")
            await s_so.submit("CHECK_SO")
            await s_so.when_idle()
            assert {"search_skills", "load_skill", "read_artifact"} <= seen_tools_by_user["CHECK_SO"]
            await s_so.close()

            # Toolless profile with ONLY load_skill mounts read_artifact; after overflow & removing skills,
            # hasOwnPersistedArtifacts STILL mounts read_artifact!
            s_os = await srv.create_session(session_id="s-os", profile_id="only_skill")
            await s_os.submit("LOAD_HUGE")
            await s_os.when_idle()
            assert {"load_skill", "read_artifact"} <= seen_tools_by_user["LOAD_HUGE"]
            assert "secret_domain_tool" not in seen_tools_by_user["LOAD_HUGE"]

            # Now remove all skills from profile via refresh_open_session_skills=True (none pinned -> allowed!)
            p_no_skills = define_profile(id="only_skill", instructions="Only skill", models={"default": "prov/fast"}, tools=[])
            await srv.update_surface(profiles=[p_no_skills, p_unlimited, p_search_only], refresh_open_session_skills=True)
            await s_os.submit("AFTER_REMOVE")
            await s_os.when_idle()
            assert "load_skill" not in seen_tools_by_user["AFTER_REMOVE"]
            assert "read_artifact" in seen_tools_by_user["AFTER_REMOVE"]
            await s_os.close()
        finally:
            await srv.close()

        # 2. Incremental materialization during conversation_spawn for a profile added via update_surface
        #    + bound non-default model provider endpoint offline drift detection
        p_root = define_profile(
            id="root",
            instructions="Root",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/pro"]},
            delegation={"allowedProfiles": [], "maxDepth": 1, "maxActiveChildren": 2},
        )
        p_late = define_profile(
            id="late_child",
            instructions="Late",
            models={"default": "prov/fast"},
            knowledge={"defaultSkills": ["late/sk"], "allowedSkills": ["late/*"]},
        )
        late_skill = {"id": "late/sk", "description": "Late skill", "body": "LATE SKILL BODY"}

        def spawn_script(req):
            msgs = req["payload"]["messages"]
            u_idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
            has_tool = any(m["role"] == "tool" for m in msgs[u_idx + 1 :])
            if not has_tool and msgs[u_idx]["content"] == "SPAWN_LATE":
                return {"stop": "tools", "toolCalls": [{"id": "sl", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "late_child", "conversationId": "c_late"})}]}
            return {"text": "ok", "stop": "stop"}

        srv_late = create_agent_server(
            data_dir=tmp_path / "late",
            profiles=[p_root],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(spawn_script),
        )
        try:
            s_l = await srv_late.create_session(session_id="s-late", profile_id="root")
            # Initially 0 skills -> NO skills.json!
            l_paths = session_paths_of(tmp_path / "late", StorageOptions(), "s-late")
            assert not l_paths.skills_path.exists()

            # Hot-add late_child + late_skill WITHOUT refresh_open_session_skills!
            p_root_with_late = define_profile(
                id="root",
                instructions="Root",
                models={"default": "prov/fast", "allowed": ["prov/fast", "prov/pro"]},
                delegation={"allowedProfiles": ["late_child"], "maxDepth": 1, "maxActiveChildren": 2},
            )
            await srv_late.update_surface(profiles=[p_root_with_late, p_late], skills=[late_skill])
            # Switch root to non-default prov/pro via Directive
            await s_l.directive("followUp", [{"type": "model", "model": "prov/pro"}, {"type": "message", "content": "SPAWN_LATE"}])
            await s_l.when_idle()
            # conversation_spawn incrementally materialized late_child into skills.json!
            assert s_l.conversations.get("c_late").record()["activeBinding"]["loadedSkills"] == ["late/sk"]
            assert l_paths.skills_path.is_file()
            assert s_l.skill_snapshot.read_body("late/sk") == "LATE SKILL BODY"
            await s_l.close()
        finally:
            await srv_late.close()

        # Reopen with changed provider baseUrl -> bound non-default model prov/pro endpoint drift detected!
        prov_changed_url = {**DEFAULT_PROVIDER, "baseUrl": "https://changed.example.invalid/v1"}
        srv_drift = create_agent_server(
            data_dir=tmp_path / "late",
            profiles=[p_root_with_late, p_late],
            providers=[prov_changed_url],
            skills=[late_skill],
        )
        try:
            s_dr = await srv_drift.open_session("s-late")
            assert s_dr.implementation_info()["compatible"] is False
            await s_dr.close()
        finally:
            await srv_drift.close()

    asyncio.run(run())


# =============================================================================
# 9. Independent Review Regressions (P1-1, P1-2, P2-1, P2-2)
# =============================================================================


def test_p1_1_boundary_pause_exits_reconcile_binding_key(tmp_path: Path):
    """[P1-1] Both quota_paused and user_interrupt boundary exits MUST reconcile BINDING_KEY on model change."""

    async def run():
        prov = DEFAULT_PROVIDER

        # (a) mid-turn steer(model=prov/pro) + quota_paused + update_limits + resume()
        entered_q = asyncio.Event()
        release_q = asyncio.Event()

        async def _gate_q(_args, _ctx):
            entered_q.set()
            await release_q.wait()
            return "gate-done"

        t_q = define_tool(
            name="gate_q",
            description="Gate tool for quota pause",
            parameters={"type": "object", "properties": {}},
            execute=_gate_q,
        )
        p_q = define_profile(
            id="quota_p",
            instructions="Quota profile",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/pro"]},
            tools=["gate_q"],
            limits={"maxSessionTokens": 100},
        )
        seen_models_q: list[str] = []

        def script_q(req):
            seen_models_q.append(req["payload"]["model"])
            msgs = req["payload"]["messages"]
            has_tool = any(m["role"] == "tool" for m in msgs)
            if not has_tool:
                return {
                    "stop": "tools",
                    "toolCalls": [{"id": "tq1", "name": "gate_q", "arguments": "{}"}],
                    "usage": {"input": 80, "output": 50},
                }
            return {
                "text": f"resumed-on-{req['payload']['model']}",
                "stop": "stop",
                "usage": {"input": 10, "output": 10},
            }

        srv_q = create_agent_server(
            data_dir=tmp_path / "p1_1_quota",
            profiles=[p_q],
            providers=[prov],
            registered_tools=[t_q],
            protocol=MockProtocol(script_q),
        )
        try:
            sess = await srv_q.create_session(session_id="s-quota", profile_id="quota_p")
            await sess.submit("go")
            await asyncio.wait_for(entered_q.wait(), timeout=5.0)
            await sess.directive("steer", [{"type": "model", "model": "prov/pro"}])
            release_q.set()
            await sess.when_idle()

            conv_rec = sess.conversations.foreground().record()
            assert conv_rec["lifecycle"] == "paused"
            assert conv_rec["pauseReason"] == "quota_paused"
            assert conv_rec["activeBinding"]["model"] == "prov/pro"
            assert sess.implementation_info()["compatible"] is True

            await sess.update_limits({"maxSessionTokens": 10_000})
            await sess.resume()
            await sess.when_idle()
            assert seen_models_q == ["fast", "pro"]
            assert sess.implementation_info()["compatible"] is True
            assert sess.turns("main")[-1]["status"] == "completed"
            await sess.close()

            reopened = await srv_q.open_session("s-quota")
            assert reopened.implementation_info()["compatible"] is True
            await reopened.close()
        finally:
            await srv_q.close()

        # (b) mid-turn [interrupt(model=prov/pro), interrupt([])] -> user_interrupt + resume()
        entered_i = asyncio.Event()
        release_i = asyncio.Event()

        async def _gate_i(_args, _ctx):
            entered_i.set()
            await release_i.wait()
            return "gate-done"

        t_i = define_tool(
            name="gate_i",
            description="Gate tool for interrupt pause",
            parameters={"type": "object", "properties": {}},
            execute=_gate_i,
        )
        p_i = define_profile(
            id="int_p",
            instructions="Interrupt profile",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/pro"]},
            tools=["gate_i"],
        )
        seen_models_i: list[str] = []

        def script_i(req):
            seen_models_i.append(req["payload"]["model"])
            msgs = req["payload"]["messages"]
            has_tool = any(m["role"] == "tool" for m in msgs)
            if not has_tool:
                return {
                    "stop": "tools",
                    "toolCalls": [{"id": "ti1", "name": "gate_i", "arguments": "{}"}],
                }
            return {"text": f"resumed-on-{req['payload']['model']}", "stop": "stop"}

        srv_i = create_agent_server(
            data_dir=tmp_path / "p1_1_int",
            profiles=[p_i],
            providers=[prov],
            registered_tools=[t_i],
            protocol=MockProtocol(script_i),
        )
        try:
            sess = await srv_i.create_session(session_id="s-int", profile_id="int_p")
            await sess.submit("go")
            await asyncio.wait_for(entered_i.wait(), timeout=5.0)
            await sess.directive("interrupt", [{"type": "model", "model": "prov/pro"}])
            await sess.directive("interrupt", [])
            release_i.set()
            await sess.when_idle()

            conv_rec = sess.conversations.foreground().record()
            assert conv_rec["lifecycle"] == "paused"
            assert conv_rec["pauseReason"] == "user_interrupt"
            assert conv_rec["activeBinding"]["model"] == "prov/pro"
            assert sess.implementation_info()["compatible"] is True

            await sess.resume()
            await sess.when_idle()
            assert seen_models_i == ["fast", "pro"]
            assert sess.implementation_info()["compatible"] is True
            assert sess.turns("main")[-1]["status"] == "completed"
            await sess.close()

            reopened = await srv_i.open_session("s-int")
            assert reopened.implementation_info()["compatible"] is True
            await reopened.close()
        finally:
            await srv_i.close()

    asyncio.run(run())


def test_p1_2_fork_frozen_branch_preserves_offline_structural_drift(tmp_path: Path):
    """[P1-2] fork_session(point_id=pt_worker) MUST NOT launder offline structural drift on frozen branch profiles."""

    async def run():
        p_main = define_profile(
            id="main",
            instructions="Main v1",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 1, "maxActiveChildren": 2},
        )
        p_worker_v1 = define_profile(
            id="worker",
            instructions="Worker v1",
            models={"default": "prov/fast"},
            retention="persistent",
        )
        srv1 = create_agent_server(
            data_dir=tmp_path / "p1_2_fork",
            profiles=[p_main, p_worker_v1],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(lambda _r: {"text": "ok", "stop": "stop"}),
        )
        try:
            s = await srv1.create_session(session_id="s-src", profile_id="main")
            await s.submit("turn1")
            await s.when_idle()
            pt_base = s.safe_points()[-1]["pointId"]

            cw = await s.conversations.create(profile_id="worker", parent_id="main", conversation_id="cw1")
            await cw.submit("worker-turn")
            await s.when_idle()
            pt_worker = s.safe_points()[-1]["pointId"]

            # Rewind to pt_base -> active branch only uses `main`, `worker` lives only on frozen branch pt_worker.
            await s.rewind(point_id=pt_base)
            assert s.implementation_info()["compatible"] is True
            await s.close()
        finally:
            await srv1.close()

        # Restart with structural change on `worker` (`retention="ephemeral"`), while `main` is unchanged.
        p_worker_v2 = define_profile(
            id="worker",
            instructions="Worker v1",
            models={"default": "prov/fast"},
            retention="ephemeral",
        )
        srv2 = create_agent_server(
            data_dir=tmp_path / "p1_2_fork",
            profiles=[p_main, p_worker_v2],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(lambda _r: {"text": "ok", "stop": "stop"}),
        )
        try:
            # 1) Cold fork from frozen branch pt_worker MUST preserve branch_snap[BINDING_KEY] -> compatible=False!
            await srv2.fork_session("s-src", new_session_id="s-fork-cold", point_id=pt_worker)
            f_cold = await srv2.open_session("s-fork-cold")
            assert f_cold.implementation_info()["compatible"] is False
            with pytest.raises(ServiceError) as ei:
                await f_cold.submit("blocked")
            assert ei.value.code == "implementation-incompatible" and ei.value.status == 409
            # Explicit rebind acknowledges worker_v2 drift and restores compatibility
            await f_cold.rebind()
            assert f_cold.implementation_info()["compatible"] is True
            await f_cold.close()

            # 2) Live fork from open compatible s-src at pt_worker MUST ALSO yield compatible=False!
            s_live = await srv2.open_session("s-src")
            assert s_live.implementation_info()["compatible"] is True
            await srv2.fork_session("s-src", new_session_id="s-fork-live", point_id=pt_worker)
            f_live = await srv2.open_session("s-fork-live")
            assert f_live.implementation_info()["compatible"] is False
            await f_live.close()

            # 3) Control: forking pt_base (subset of src_profiles, no unverified profile) stays compatible=True!
            await srv2.fork_session("s-src", new_session_id="s-fork-base", point_id=pt_base)
            f_base = await srv2.open_session("s-fork-base")
            assert f_base.implementation_info()["compatible"] is True
            await f_base.close()
            await s_live.close()
        finally:
            await srv2.close()

    asyncio.run(run())


def test_p2_1_and_p2_2_yaml_zero_indent_sequences_and_flow_map_escaped_keys():
    """[P2-1] Zero-indented YAML 1.2 block sequences + [P2-2] Escaped quotes in flow mapping keys."""
    # [P2-1a] Zero-indented block sequence under allowed-tools and unknown keys in lenient mode
    raw = (
        "---\n"
        "name: zero-indent-demo\n"
        "description: Supports YAML 1.2 zero-indented sequences\n"
        "allowed-tools:\n"
        "- Read\n"
        "# comment between items\n"
        "- Bash(git status)\n"
        "custom-tags:\n"
        "- alpha\n"
        "  nested: ignored\n"
        "# comment inside unknown sequence\n"
        "- beta\n"
        "license: MIT\n"
        "---\n"
        "Body text.\n"
    )
    res = parse_skill_markdown(raw, validation="lenient")
    assert res.skill is not None
    assert res.skill.name == "zero-indent-demo"
    assert res.skill.allowed_tools == ("Read", "Bash(git status)")
    assert res.skill.license == "MIT"
    assert any(d.code == "unknown-frontmatter-key" and d.severity == "warning" for d in res.diagnostics)
    assert not any(d.severity == "error" for d in res.diagnostics)

    # [P2-1b] Mixed indentation in allowed-tools block sequence MUST still fail as invalid-frontmatter
    raw_mixed = (
        "---\n"
        "name: mixed-indent\n"
        "description: Bad indent\n"
        "allowed-tools:\n"
        "  - Read\n"
        "- Write\n"
        "---\n"
        "Body.\n"
    )
    res_mixed = parse_skill_markdown(raw_mixed, validation="lenient")
    assert res_mixed.skill is None
    assert any(d.code == "invalid-frontmatter" and d.severity == "error" for d in res_mixed.diagnostics)

    # [P2-2] Flow mapping keys containing escaped double quotes, colons, and escaped single quotes
    raw_flow = (
        "---\n"
        "name: flow-escaped-key\n"
        "description: Flow map escaped quotes\n"
        'metadata: { "a\\"b": "val", "k:1\\"2": "v:2", \'x\'\'y:z\': \'ok\' }\n'
        "---\n"
        "Body text.\n"
    )
    res_flow = parse_skill_markdown(raw_flow, validation="strict")
    assert res_flow.skill is not None
    assert not res_flow.diagnostics
    assert res_flow.skill.metadata == {
        'a"b': "val",
        'k:1"2': "v:2",
        "x'y:z": "ok",
    }


def test_r2_p1_1_mid_turn_steer_interrupt_skills_intersects_pinned_and_live(tmp_path: Path):
    """[R2-P1-1] Mid-turn steer/interrupt skills directive MUST intersect pinned and live snapshots; followUp uses live."""

    async def run():
        entered = asyncio.Event()
        release = asyncio.Event()

        async def _gate(_args, _ctx):
            entered.set()
            await release.wait()
            return "gate-done"

        gate_tool = define_tool(
            name="gate_s",
            description="Gate tool to hold turn 1 open",
            parameters={"type": "object", "properties": {}},
            execute=_gate,
        )
        skill_a = {"id": "sk/a", "description": "Skill A", "body": "BODY_A"}
        skill_b = {"id": "sk/b", "description": "Skill B", "body": "BODY_B"}
        skill_c = {"id": "sk/c", "description": "Skill C", "body": "BODY_C"}

        prof = define_profile(
            id="main",
            instructions="Main",
            models={"default": "prov/fast"},
            tools=["gate_s"],
            knowledge={"allowedSkills": ["sk/*"]},
        )

        seen_systems: list[str] = []

        def script(req):
            sys_txt = " ".join(m["content"] for m in req["payload"]["messages"] if m["role"] == "system")
            seen_systems.append(sys_txt)
            msgs = req["payload"]["messages"]
            u_idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
            has_tool = any(m["role"] == "tool" for m in msgs[u_idx + 1 :])
            if msgs[u_idx]["content"] == "turn1" and not has_tool:
                return {
                    "stop": "tools",
                    "toolCalls": [{"id": "gs1", "name": "gate_s", "arguments": "{}"}],
                }
            return {"text": f"done-{len(seen_systems)}", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path / "r2_p1_1",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[gate_tool],
            skills=[skill_a, skill_b],
            protocol=MockProtocol(script),
        )
        try:
            sess = await srv.create_session(session_id="s-r2-1", profile_id="main")
            await sess.submit("turn1")
            await asyncio.wait_for(entered.wait(), timeout=5.0)

            # Mid-turn refresh: live snapshot becomes {sk/a, sk/c}, while Turn 1 pinned snapshot stays {sk/a, sk/b}!
            await srv.update_surface(skills=[skill_a, skill_c], refresh_open_session_skills=True)

            # (1) steer/interrupt MUST reject removed skill `sk/b` (absent from live) with 400 skill-not-allowed
            for ctrl in ("steer", "interrupt"):
                with pytest.raises(ServiceError) as ei_b:
                    await sess.directive(ctrl, [{"type": "skills", "skills": ["sk/b"]}])
                assert ei_b.value.code == "skill-not-allowed" and ei_b.value.status == 400

            # (2) steer/interrupt MUST reject newly added skill `sk/c` (absent from pinned) with 400 skill-not-allowed
            for ctrl in ("steer", "interrupt"):
                with pytest.raises(ServiceError) as ei_c:
                    await sess.directive(ctrl, [{"type": "skills", "skills": ["sk/c"]}])
                assert ei_c.value.code == "skill-not-allowed" and ei_c.value.status == 400

            # (3) steer & interrupt MUST accept `sk/a` (present in pinned ∩ live)
            await sess.directive("steer", [{"type": "skills", "skills": ["sk/a"]}])
            await sess.directive("interrupt", [{"type": "skills", "skills": ["sk/a"]}])

            # (4) followUp validates against live snapshot: rejects `sk/b`, accepts `sk/c`
            with pytest.raises(ServiceError) as ei_fu_b:
                await sess.directive("followUp", [{"type": "skills", "skills": ["sk/b"]}])
            assert ei_fu_b.value.code == "skill-not-allowed" and ei_fu_b.value.status == 400
            await sess.directive(
                "followUp",
                [{"type": "skills", "skills": ["sk/c"]}, {"type": "message", "content": "turn2"}],
            )

            release.set()
            await sess.when_idle()

            # Step 2 of Turn 1 renders BODY_A (without 503); Turn 2 (from followUp) renders BODY_C cleanly!
            assert len(seen_systems) == 3
            assert "BODY_A" in seen_systems[1]
            assert "BODY_C" in seen_systems[2]
            assert sess.conversations.foreground().record()["activeBinding"]["loadedSkills"] == ["sk/c"]
            await sess.close()

            reopened = await srv.open_session("s-r2-1")
            assert reopened.conversations.foreground().record()["activeBinding"]["loadedSkills"] == ["sk/c"]
            await reopened.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_r2_p1_2_skill_overflow_preview_unconditionally_bounded(tmp_path: Path):
    """[R2-P1-2] build_skill_overflow_preview & E2E load_skill overflow stay <= 8192 UTF-8 JSON B unconditionally."""
    artifact_ref = "p1." + ("a" * 64)
    body_str = "START-" + ("🎯界" * 5500) + "-END"
    body_bytes = body_str.encode("utf-8")
    assert len(body_bytes) > 32 * 1024

    cases = [
        (
            "huge-emoji-compatibility",
            {
                "skill_id": "sk/compat",
                "name": "compat",
                "description": "Short desc",
                "compatibility": "🚀" * 2250,
                "resources": [f"references/r{i}.md" for i in range(10)],
            },
        ),
        (
            "huge-emoji-description",
            {
                "skill_id": "sk/desc",
                "name": "desc",
                "description": "🔥" * 2250,
                "compatibility": "python>=3.12",
                "resources": [f"scripts/s{i}.py" for i in range(10)],
            },
        ),
        (
            "escape-heavy-desc-and-compat",
            {
                "skill_id": "sk/esc",
                "name": "esc",
                "description": "\x01" * 1024,
                "compatibility": "\x02" * 500,
                "resources": [f"assets/a{i}.txt" for i in range(8)],
            },
        ),
        (
            "all-four-huge",
            {
                "skill_id": "sk/all4",
                "name": "🐉" * 2500,
                "description": "🔥" * 2250,
                "compatibility": "🚀" * 2250,
                "resources": [f"references/file-{i}.md" for i in range(20)],
            },
        ),
    ]

    for label, kwargs in cases:
        obj, encoded = build_skill_overflow_preview(
            **kwargs,
            body_bytes=body_bytes,
            artifact_ref=artifact_ref,
        )
        raw_utf8 = encoded.encode("utf-8")
        assert len(raw_utf8) <= MODEL_OUTPUT_BYTES, f"{label}: {len(raw_utf8)} > {MODEL_OUTPUT_BYTES}"
        parsed = json.loads(raw_utf8.decode("utf-8"))
        assert parsed == obj, label
        assert parsed["truncated"] is True, label
        assert parsed["nextOffset"] > 0, label
        assert body_bytes[: parsed["nextOffset"]].decode("utf-8") == parsed["preview"], label

    # E2E: load_skill overflow with escape-heavy description + compatibility -> read_artifact reconstructs full body!
    async def run_e2e():
        e2e_body = "E2E_BEGIN-" + ("🚀αβγ\n" * 4000) + "-E2E_END"
        assert len(e2e_body.encode("utf-8")) > 32 * 1024
        esc_skill = {
            "id": "sk/esc-e2e",
            "name": "esc-e2e",
            "description": "\x01" * 1024,
            "compatibility": "\x02" * 500,
            "body": e2e_body,
            "resources": [{"path": f"references/doc{i}.md", "kind": "reference"} for i in range(6)],
        }
        prof = define_profile(
            id="main",
            instructions="Main",
            models={"default": "prov/fast"},
            knowledge={"allowedSkills": ["sk/*"], "disclosure": "search_only"},
            limits={"maxTurnSteps": 25},
        )

        reconstructed_chunks: list[str] = []
        state: dict[str, Any] = {"step": 0, "ref": None, "offset": 0}

        def e2e_script(req):
            msgs = req["payload"]["messages"]
            if state["step"] == 0:
                state["step"] = 1
                return {
                    "stop": "tools",
                    "toolCalls": [{"id": "ls1", "name": "load_skill", "arguments": json.dumps({"id": "sk/esc-e2e"})}],
                }
            last_tool = [m for m in msgs if m["role"] == "tool"][-1]
            raw_content = last_tool["content"]
            assert len(raw_content.encode("utf-8")) <= MODEL_OUTPUT_BYTES
            payload = json.loads(raw_content)
            if state["step"] == 1:
                assert payload["truncated"] is True
                assert payload["nextOffset"] > 0
                reconstructed_chunks.append(payload["preview"])
                state["ref"] = payload["artifactRef"]
                state["offset"] = payload["nextOffset"]
                state["step"] = 2
            else:
                reconstructed_chunks.append(payload["text"])
                if payload["done"]:
                    return {"text": "RECONSTRUCTED", "stop": "stop"}
                state["offset"] = payload["nextOffset"]
                state["step"] += 1
            return {
                "stop": "tools",
                "toolCalls": [
                    {
                        "id": f"ra{state['step']}",
                        "name": "read_artifact",
                        "arguments": json.dumps(
                            {"artifactRef": state["ref"], "offset": state["offset"], "limit": MODEL_OUTPUT_BYTES}
                        ),
                    }
                ],
            }

        srv = create_agent_server(
            data_dir=tmp_path / "r2_p1_2_e2e",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            skills=[esc_skill],
            protocol=MockProtocol(e2e_script),
        )
        try:
            sess = await srv.create_session(session_id="s-r2-2", profile_id="main")
            await sess.submit("load huge esc skill")
            await sess.when_idle()
            assert sess.turns("main")[-1]["status"] == "completed"
            assert "".join(reconstructed_chunks) == e2e_body
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run_e2e())
