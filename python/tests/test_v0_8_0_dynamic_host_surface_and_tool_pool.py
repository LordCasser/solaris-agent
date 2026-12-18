"""Comprehensive v0.8.0 adversarial & parity verification suite:
Dynamic Host Surface, Neutral ToolPool, Schema v5, 3-Layer Overrides,
Layer 7 <tool_changes>, 3-Point Pre-Dispatch Re-Check, and Sideband Dual Mode.
"""

import asyncio
import json
from pathlib import Path
from typing import Any
import pytest

from solaris_agent import (
    DEFAULT_TOOL_GROUP,
    DEFAULT_TOOL_KIND,
    LAYER7_NOTICE_NAMES,
    RESERVED_TOOL_NAMES,
    SESSION_SCHEMA_VERSION,
    ModelError,
    ServiceError,
    ToolGroupUpdate,
    create_agent_server,
    define_profile,
    define_tool,
    discover_skills,
    intersect_group_patterns,
)
from solaris_agent.runtime.context.messages import fold_tool_history_to_text
from solaris_agent.surface.tool_pool import compute_tool_changes_notice
from solaris_agent.runtime.tools.mcp_tool import McpToolSource, convert_face
from solaris_agent.llm.anthropic_messages import _wire_input as anthropic_wire_input
from solaris_agent.llm.chat_completions import _wire_input as chat_wire_input
from solaris_agent.llm.estimate import estimate_input_tokens
from solaris_agent.llm.openai_responses import _wire_input as responses_wire_input
from solaris_agent.storage.layout import StorageOptions, session_paths_of

from .helpers import DEFAULT_PROVIDER, MockProtocol


def make_provider(provider_id: str, *, models: list[dict[str, Any]], ptype: str = "chat-completions") -> dict[str, Any]:
    return {
        "id": provider_id,
        "type": ptype,
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": f"{provider_id}-key"},
        "models": [
            {
                "id": m["id"],
                "contextTokens": m.get("contextTokens", m.get("contextWindow", 32_000)),
                "maxOutputTokens": m.get("maxOutputTokens", 4_000),
                **({"reasoningEfforts": m["reasoningEfforts"]} if "reasoningEfforts" in m else {}),
            }
            for m in models
        ],
    }


def _make_tool(
    name: str,
    *,
    kind: str | None = None,
    group: str | None = None,
    delivery: str | None = None,
    description: str | None = None,
    usage_prompt: str | None = None,
    parameters: dict[str, Any] | None = None,
    execute: Any = None,
    approval_policy: Any = None,
    background: dict[str, Any] | None = None,
):
    return define_tool(
        name=name,
        description=description or f"Tool {name}",
        parameters=parameters
        or {
            "type": "object",
            "properties": {"x": {"type": "string"}},
        },
        kind=kind,
        group=group,
        delivery=delivery,
        usage_prompt=usage_prompt,
        approval_policy=approval_policy,
        background=background,
        execute=execute or (lambda args, _ctx: {"tool": name, "args": args}),
    )


# ==============================================================================
# 1. Tool Taxonomy, Partition, & Validation
# ==============================================================================


def test_tool_taxonomy_partition_conflicts_and_startup_mcp_preservation(tmp_path: Path):
    async def run():
        # Reserved names include tool_changes_notice
        assert "tool_changes_notice" in RESERVED_TOOL_NAMES
        assert LAYER7_NOTICE_NAMES == frozenset({"task_board_notice", "tool_changes_notice"})
        with pytest.raises(ServiceError) as exc_res:
            _make_tool("tool_changes_notice")
        assert exc_res.value.code == "reserved-tool-name"
        assert exc_res.value.status == 400

        # Invalid kind / group / delivery validation
        with pytest.raises(ServiceError) as exc_k:
            _make_tool("t1", kind="UPPER_BAD")
        assert exc_k.value.code == "invalid-tool" and exc_k.value.status == 400

        with pytest.raises(ServiceError) as exc_g:
            _make_tool("t1", group="bad group!")
        assert exc_g.value.code == "invalid-tool" and exc_g.value.status == 400

        with pytest.raises(ServiceError) as exc_d:
            _make_tool("t1", delivery="lazy")
        assert exc_d.value.code == "invalid-tool" and exc_d.value.status == 400

        # MCP convert_face auto-sets kind="mcp"
        from types import SimpleNamespace

        class _FakeConn:
            def __init__(self):
                self.tools = [
                    SimpleNamespace(
                        name="ping",
                        description="MCP ping",
                        inputSchema={"type": "object", "properties": {}},
                    )
                ]

            async def call_tool(self, name, arguments):
                return SimpleNamespace(is_error=False, content=[SimpleNamespace(type="text", text="pong")])

        fake_conn = _FakeConn()
        fake_src = McpToolSource(command=["fake"], env=None, name_prefix="mcp_s1_")
        fake_src._store(fake_conn)
        mcp_defs = convert_face(fake_conn, fake_src)
        assert len(mcp_defs) == 1
        assert mcp_defs[0].name == "mcp_s1_ping"
        assert mcp_defs[0].kind == "mcp"

        # Core registered_tools MUST NOT declare non-default group
        bad_core = _make_tool("bad_core", group="mcp:gh")
        p_ok = define_profile(id="p", instructions="I", models={"default": "prov/fast"}, tools=["bad_core"])
        with pytest.raises(ServiceError) as exc_cg:
            create_agent_server(
                data_dir=tmp_path / "d1",
                profiles=[p_ok],
                providers=[DEFAULT_PROVIDER],
                registered_tools=[bad_core],
            )
        assert exc_cg.value.code == "invalid-tool" and exc_cg.value.status == 400

        # Dynamic tool_groups key MUST NOT be "default"
        p_base = define_profile(id="p", instructions="I", models={"default": "prov/fast"})
        with pytest.raises(ServiceError) as exc_dg:
            create_agent_server(
                data_dir=tmp_path / "d2",
                profiles=[p_base],
                providers=[DEFAULT_PROVIDER],
                tool_groups={"default": {"tools": [_make_tool("x")]}},
            )
        assert exc_dg.value.code == "invalid-tool" and exc_dg.value.status == 400

        # Group kind inference: mixed kinds rejected; unanimous inferred; omitted defaults to "custom"
        with pytest.raises(ServiceError) as exc_mix:
            create_agent_server(
                data_dir=tmp_path / "d3",
                profiles=[p_base],
                providers=[DEFAULT_PROVIDER],
                tool_groups={
                    "grp:mix": {"tools": [_make_tool("a", kind="mcp"), _make_tool("b", kind="custom")]},
                },
            )
        assert exc_mix.value.code == "invalid-tool" and exc_mix.value.status == 400

        # Profile.tools / deferred_tools / serialTools referencing dynamic tool -> 400 tool-not-registered
        p_ref_dyn = define_profile(id="p", instructions="I", models={"default": "prov/fast"}, tools=["gh_issue"])
        with pytest.raises(ServiceError) as exc_ref1:
            create_agent_server(
                data_dir=tmp_path / "d4",
                profiles=[p_ref_dyn],
                providers=[DEFAULT_PROVIDER],
                tool_groups={"mcp:gh": {"tools": [_make_tool("gh_issue", kind="mcp")]}},
            )
        assert exc_ref1.value.code == "tool-not-registered" and exc_ref1.value.status == 400

        p_ref_def = define_profile(
            id="p",
            instructions="I",
            models={"default": "prov/fast"},
            tools=["core_a"],
            deferred_tools=["gh_issue"],
        )
        with pytest.raises(ServiceError) as exc_ref2:
            create_agent_server(
                data_dir=tmp_path / "d5",
                profiles=[p_ref_def],
                providers=[DEFAULT_PROVIDER],
                registered_tools=[_make_tool("core_a")],
                tool_groups={"mcp:gh": {"tools": [_make_tool("gh_issue", kind="mcp")]}},
            )
        assert exc_ref2.value.code == "tool-not-registered" and exc_ref2.value.status == 400

        p_ref_ser = define_profile(
            id="p",
            instructions="I",
            models={"default": "prov/fast"},
            tools=["core_a"],
            tool_scheduling={"maxConcurrentTools": 2, "serialTools": ["gh_issue"]},
        )
        with pytest.raises(ServiceError) as exc_ref3:
            create_agent_server(
                data_dir=tmp_path / "d6",
                profiles=[p_ref_ser],
                providers=[DEFAULT_PROVIDER],
                registered_tools=[_make_tool("core_a")],
                tool_groups={"mcp:gh": {"tools": [_make_tool("gh_issue", kind="mcp")]}},
            )
        assert exc_ref3.value.code == "tool-not-registered" and exc_ref3.value.status == 400

        # Cross-group collision -> 409 tool-name-conflict with exact details
        with pytest.raises(ServiceError) as exc_col:
            create_agent_server(
                data_dir=tmp_path / "d7",
                profiles=[p_base],
                providers=[DEFAULT_PROVIDER],
                registered_tools=[_make_tool("dup")],
                tool_groups={"mcp:gh": {"tools": [_make_tool("dup", kind="mcp")]}},
            )
        assert exc_col.value.code == "tool-name-conflict"
        assert exc_col.value.status == 409
        assert exc_col.value.details["tool"] == "dup"
        assert exc_col.value.details["existingGroup"] == DEFAULT_TOOL_GROUP
        assert exc_col.value.details["incomingGroup"] == "mcp:gh"

        # Startup mcp_sources preserved when update_surface(registered_tools=...) replaces static core tools!
        t_static_1 = _make_tool("static_1")
        t_static_2 = _make_tool("static_2")
        p_main = define_profile(
            id="p",
            instructions="I",
            models={"default": "prov/fast"},
            tools=["mcp_s1_ping", "static_1"],
            tool_pool={"mode": "dynamic", "groups": ["*"]},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "d8",
            profiles=[p_main],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_static_1],
            mcp_sources=[fake_src],
            tool_groups={
                "mcp:inferred": {"tools": [_make_tool("gh_a", kind="mcp")]},
                "custom:default": {"tools": [_make_tool("c_a")]},
            },
        )
        try:
            assert srv._surface.tool_groups["mcp:inferred"].kind == "mcp"
            assert srv._surface.tool_groups["custom:default"].kind == DEFAULT_TOOL_KIND

            # Replace static core tools while keeping startup mcp_sources intact
            p_main_2 = define_profile(
                id="p",
                instructions="I",
                models={"default": "prov/fast"},
                tools=["mcp_s1_ping", "static_2"],
                tool_pool={"mode": "dynamic", "groups": ["*"]},
            )
            upd = await srv.update_surface(profiles=[p_main_2], registered_tools=[t_static_2])
            assert upd["changed"] is True
            assert "mcp_s1_ping" in srv._surface.core_tools
            assert "static_2" in srv._surface.core_tools
            assert "static_1" not in srv._surface.core_tools
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 2. Schema v5 Guard, Neutral ToolPool, & Delegation Convergence Algebra
# ==============================================================================


def test_schema_v5_rejection_across_open_fork_and_delete(tmp_path: Path):
    async def run():
        assert SESSION_SCHEMA_VERSION == 8
        p = define_profile(id="p", instructions="I", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
        )
        try:
            sess = await srv.create_session(profile_id="p", session_id="s-v7")
            await sess.close()
            paths = session_paths_of(tmp_path, StorageOptions(), "s-v7")
            orig_text = paths.journal_path.read_text(encoding="utf-8")

            # Mutate schemaVersion -> 4, 5, 6, 7, 9, None AND inject legacy birthTools to prove schema check runs BEFORE conv parsing!
            for bad_ver in (4, 5, 6, 7, 9, None):
                sid = f"s-bad-{bad_ver}"
                bad_paths = session_paths_of(tmp_path, StorageOptions(), sid)
                bad_paths.journal_path.parent.mkdir(parents=True, exist_ok=True)
                lines = []
                for line in orig_text.splitlines():
                    row = json.loads(line)
                    for ch in row["changes"]:
                        if ch["id"] == "session:meta":
                            ch["value"]["sessionId"] = sid
                            if bad_ver is None:
                                ch["value"].pop("schemaVersion", None)
                            else:
                                ch["value"]["schemaVersion"] = bad_ver
                        if ch["id"] == "conversation:main":
                            ch["value"].pop("toolPool", None)
                            ch["value"]["birthTools"] = []
                    lines.append(json.dumps(row, separators=(",", ":")))
                bad_paths.journal_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

                # open_session -> 409 session-schema-unsupported (NEVER 503 corrupt-session!)
                with pytest.raises(ServiceError) as exc_open:
                    await srv.open_session(sid)
                assert exc_open.value.code == "session-schema-unsupported"
                assert exc_open.value.status == 409
                assert exc_open.value.details == {"found": bad_ver, "supported": 8}

                # fork_session -> 409 session-schema-unsupported
                with pytest.raises(ServiceError) as exc_fork:
                    await srv.fork_session(sid, new_session_id=f"fork-{sid}")
                assert exc_fork.value.code == "session-schema-unsupported"
                assert exc_fork.value.status == 409

                # unopened delete_session -> 409 session-schema-unsupported
                with pytest.raises(ServiceError) as exc_del:
                    await srv.delete_session(sid)
                assert exc_del.value.code == "session-schema-unsupported"
                assert exc_del.value.status == 409
        finally:
            await srv.close()

    asyncio.run(run())


def test_intersect_group_patterns_and_delegation_convergence_matrix(tmp_path: Path):
    # Pure pattern algebra unit checks
    assert intersect_group_patterns(["*"], ["mcp:*", "plugin:a"]) == ["mcp:*", "plugin:a"]
    assert intersect_group_patterns(["mcp:*"], ["mcp:gh*", "mcp:gh:read", "other:*"]) == ["mcp:gh*"]
    assert intersect_group_patterns(["mcp:gh*", "mcp:*"], ["mcp:slack"]) == ["mcp:slack"]
    assert intersect_group_patterns(["a:*"], ["b:*"]) == []
    assert intersect_group_patterns(["*"], ["*"]) == ["*"]

    # Invalid profile toolPool patterns rejected with 400 invalid-profile
    for bad_pat in ("**", "mcp:*:read", "", "bad pattern"):
        with pytest.raises(ServiceError) as exc_p:
            define_profile(
                id="bad",
                instructions="I",
                models={"default": "prov/fast"},
                tool_pool={"mode": "dynamic", "groups": [bad_pat]},
            )
        assert exc_p.value.code == "invalid-profile" and exc_p.value.status == 400

    async def run():
        t_a = _make_tool("core_a")
        t_b = _make_tool("core_b")
        t_c = _make_tool("core_c")
        t_gh = _make_tool("gh_read", kind="mcp")
        t_sl = _make_tool("slack_post", kind="mcp")

        p_dyn_parent = define_profile(
            id="dyn_parent",
            instructions="P",
            models={"default": "prov/fast"},
            tools=["core_a", "core_b"],
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "eager"},
            delegation={
                "allowedProfiles": ["dyn_child", "locked_child"],
                "maxDepth": 3,
                "maxOpenChildren": 5,
            },
        )
        p_dyn_child = define_profile(
            id="dyn_child",
            instructions="C",
            models={"default": "prov/fast"},
            tools=["core_b", "core_c"],
            tool_pool={"mode": "dynamic", "groups": ["mcp:git*", "other:*"], "dynamicDelivery": "eager"},
            delegation={"allowedProfiles": ["dyn_child"], "maxDepth": 2, "maxOpenChildren": 2},
        )
        p_locked_child = define_profile(
            id="locked_child",
            instructions="L",
            models={"default": "prov/fast"},
            tools=["core_a", "core_c"],
            tool_pool={"mode": "locked"},
            delegation={"allowedProfiles": ["dyn_child"], "maxDepth": 2, "maxOpenChildren": 2},
        )

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_dyn_parent, p_dyn_child, p_locked_child],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_a, t_b, t_c],
            tool_groups={
                "mcp:github": {"tools": [t_gh], "delivery": "eager"},
                "mcp:slack": {"tools": [t_sl], "delivery": "eager"},
            },
        )
        try:
            sess = await srv.create_session(profile_id="dyn_parent")
            root_rec = sess.conversations.foreground().record()
            # Root dynamic omits allowedTools/allowedGroups and activeBinding omits tools!
            assert root_rec["toolPool"] == {"mode": "dynamic"}
            assert "tools" not in root_rec["activeBinding"]

            # Memory disable on parent MUST NOT shrink child delegation boundary!
            await sess.set_overrides({"toolGroups": {"mcp:github": "disabled"}}, scope="memory")

            # 1) dynamic parent + dynamic child -> materializes BOTH allowedTools and canonical allowedGroups!
            c_dyn = await sess.conversations.create(
                profile_id="dyn_child",
                parent_id="main",
                conversation_id="c-dyn",
            )
            assert c_dyn.record()["toolPool"] == {
                "mode": "dynamic",
                "allowedTools": ["core_b"],
                "allowedGroups": ["mcp:git*"],
            }

            # 2) dynamic parent + locked child -> locked intersection (core_a)
            c_lock = await sess.conversations.create(
                profile_id="locked_child",
                parent_id="main",
                conversation_id="c-lock",
            )
            assert c_lock.record()["toolPool"] == {"mode": "locked", "tools": ["core_a"]}

            # 3) locked parent + dynamic child profile -> FORCED locked!
            c_from_lock = await sess.conversations.create(
                profile_id="dyn_child",
                parent_id="c-lock",
                conversation_id="c-from-lock",
            )
            assert c_from_lock.record()["toolPool"] == {"mode": "locked", "tools": []}

            # 4) dynamic parent + dynamic child + explicit tools -> FORCED locked!
            c_exp = await sess.conversations.create(
                profile_id="dyn_child",
                parent_id="main",
                conversation_id="c-exp",
                tools=["core_b", "gh_read"],
            )
            assert c_exp.record()["toolPool"] == {"mode": "locked", "tools": ["core_b", "gh_read"]}

            # 5) reparent NEVER widens locked child or converts locked -> dynamic!
            reparented = await sess.conversations.reparent("c-from-lock", "main")
            assert reparented["toolPool"] == {"mode": "locked", "tools": []}

            # 6) Directive({type:"tools", tools:[...]}) checks pool boundary WITHOUT memory overrides;
            #    out-of-pool -> 403 tool-outside-pool; tools=None clears narrowing!
            # gh_read IS in c-dyn's pool boundary even though mcp:github is memory-disabled -> allowed!
            await c_dyn.directive("followUp", [{"type": "tools", "tools": ["core_b", "gh_read"]}])
            assert c_dyn.record()["activeBinding"]["tools"] == ["core_b", "gh_read"]

            # slack_post is NOT in c-dyn's allowedGroups (["mcp:gh*"]) -> 403 tool-outside-pool!
            with pytest.raises(ServiceError) as exc_out:
                await c_dyn.directive("followUp", [{"type": "tools", "tools": ["slack_post"]}])
            assert exc_out.value.code == "tool-outside-pool" and exc_out.value.status == 403

            # Reserved tool name -> 403 tool-outside-pool!
            with pytest.raises(ServiceError) as exc_res:
                await c_dyn.directive("followUp", [{"type": "tools", "tools": ["search_tools"]}])
            assert exc_res.value.code == "tool-outside-pool" and exc_res.value.status == 403

            # tools=None clears activeBinding.tools narrowing!
            await c_dyn.directive("followUp", [{"type": "tools", "tools": None}])
            assert "tools" not in c_dyn.record()["activeBinding"]

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())



# ==============================================================================
# 3. Single update_surface, Concurrency, Closure-Refresh, Referential Integrity,
#    BINDING_KEY Guard, Reentrancy Guard, & Two-Phase Atomic Skill Refresh
# ==============================================================================


def test_update_surface_concurrency_closure_refresh_and_retired_drain(tmp_path: Path):
    async def run():
        in_flight_started = asyncio.Event()
        release_old_call = asyncio.Event()
        executed_versions: list[str] = []

        async def _gh_v1(_args, _ctx):
            executed_versions.append("v1")
            in_flight_started.set()
            await release_old_call.wait()
            return {"ver": "v1"}

        async def _gh_v2(_args, _ctx):
            executed_versions.append("v2")
            return {"ver": "v2"}

        p = define_profile(
            id="main",
            instructions="M",
            models={"default": "prov/fast"},
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "eager"},
        )
        proto = MockProtocol([
            {"stop": "tools", "toolCalls": [{"id": "c1", "name": "gh_issue", "arguments": "{}"}]},
            {"text": "turn1-done", "stop": "stop"},
            {"stop": "tools", "toolCalls": [{"id": "c2", "name": "gh_issue", "arguments": "{}"}]},
            {"text": "turn2-done", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="main")
            watch = sess.watch()
            snap_ev = await anext(watch)
            assert snap_ev["type"] == "snapshot"

            # 1) Concurrent async group injections -> zero lost updates!
            t_gh_v1 = _make_tool("gh_issue", kind="mcp", execute=_gh_v1)
            t_slack = _make_tool("slack_msg", kind="mcp")
            r1, r2 = await asyncio.gather(
                srv.update_surface(tool_groups={"mcp:github": ToolGroupUpdate(tools=[t_gh_v1])}),
                srv.update_surface(tool_groups={"mcp:slack": {"tools": [t_slack]}}),
            )
            assert r1["changed"] is True and r2["changed"] is True
            assert set(srv._surface.tool_groups.keys()) == {"mcp:github", "mcp:slack"}
            gen_after_inject = srv._surface.generation

            # 2) True no-op -> changed=False, same generation
            noop_res = await srv.update_surface(tool_groups={"mcp:slack": {"tools": [t_slack]}})
            assert noop_res["changed"] is False
            assert noop_res["generation"] == gen_after_inject
            await noop_res["retired"]

            # Drain watch events before testing closure refresh
            watch_events: list[dict[str, Any]] = []
            while True:
                try:
                    watch_events.append(await asyncio.wait_for(anext(watch), timeout=0.05))
                except TimeoutError:
                    break
            assert any(e["type"] == "tools_changed" for e in watch_events)

            # 3) Start Turn 1 executing gh_v1; while v1 is in-flight, reconnect with IDENTICAL schema & NEW closure v2!
            await sess.submit("run gh")
            await asyncio.wait_for(in_flight_started.wait(), timeout=2.0)

            t_gh_v2 = _make_tool("gh_issue", kind="mcp", execute=_gh_v2)
            refresh_res = await srv.update_surface(tool_groups={"mcp:github": {"tools": [t_gh_v2]}})
            assert refresh_res["changed"] is False
            assert refresh_res["generation"] == gen_after_inject
            # retired MUST NOT resolve while v1 is still in-flight!
            assert not refresh_res["retired"].done()

            # Release v1 -> retired resolves cleanly!
            release_old_call.set()
            await asyncio.wait_for(refresh_res["retired"], timeout=2.0)
            await sess.when_idle()

            # Zero tools_changed events emitted for closure-refresh!
            refresh_tc_events = []
            while True:
                try:
                    ev = await asyncio.wait_for(anext(watch), timeout=0.05)
                    if ev["type"] == "tools_changed":
                        refresh_tc_events.append(ev)
                except TimeoutError:
                    break
            assert refresh_tc_events == []

            # 4) Turn 2 executes NEW closure v2 and has ZERO <tool_changes> notice!
            await sess.submit("run gh again")
            await sess.when_idle()
            assert executed_versions == ["v1", "v2"]
            # Check Turn 2 request payload had NO <tool_changes>
            turn2_msgs = proto.requests[2]["payload"]["messages"]
            assert not any("<tool_changes>" in str(m.get("content", "")) for m in turn2_msgs)

            watch.close()
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())



def test_update_surface_referential_integrity_binding_guard_and_reentrancy(tmp_path: Path):
    async def run():
        prov_two_models = make_provider(
            "prov",
            models=[
                {"id": "fast", "contextWindow": 32768, "maxOutputTokens": 4096},
                {"id": "pro", "contextWindow": 32768, "maxOutputTokens": 4096},
            ],
        )
        prov_one_model = make_provider(
            "prov",
            models=[{"id": "fast", "contextWindow": 32768, "maxOutputTokens": 4096}],
        )
        p_main = define_profile(
            id="main",
            instructions="M",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/pro"]},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 2, "maxOpenChildren": 2},
        )
        p_worker = define_profile(
            id="worker",
            instructions="W",
            models={"default": "prov/fast"},
        )
        spawn_gate = asyncio.Event()
        spawn_entered = asyncio.Event()

        async def _slow_spawn_meta(_ctx):
            spawn_entered.set()
            await spawn_gate.wait()
            return {"metadata": {"tag": "spawned"}}

        proto = MockProtocol([
            {"text": "turn1-ok", "stop": "stop"},
            {"stop": "tools", "toolCalls": [{"id": "sp", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "worker", "conversationId": "w1"})}]},
            {"text": "spawned", "stop": "stop"},
            {"text": "sideband-ok", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path / "srv",
            profiles=[p_main, p_worker],
            providers=[prov_two_models],
            protocol=proto,
            resolve_spawn=_slow_spawn_meta,
            binding_fallback="strict",
        )
        try:
            sess = await srv.create_session(profile_id="main", session_id="s1")
            await sess.submit("hello")
            await sess.when_idle()
            sp_before = sess.safe_points()[-1]["pointId"]

            # Create child with worker profile, switch main to prov/pro, capture frozen branch point, then rewind!
            c = await sess.conversations.create(profile_id="worker", parent_id="main", conversation_id="w-old")
            await c.terminate()
            await sess.directive("followUp", [{"type": "model", "model": "prov/pro"}])
            sp_on_frozen = sess.safe_points()[-1]["pointId"]

            # While active branch STILL references `worker` profile & `prov/pro` model:
            # Deleting `worker` -> 409 surface-in-use; deleting/removing `prov/pro` -> 409 model-in-use!
            p_main_no_worker = define_profile(
                id="main",
                instructions="M",
                models={"default": "prov/fast", "allowed": ["prov/fast", "prov/pro"]},
            )
            with pytest.raises(ServiceError) as exc_prof:
                await srv.update_surface(profiles=[p_main_no_worker])
            assert exc_prof.value.code == "surface-in-use" and exc_prof.value.status == 409

            p_main_one = define_profile(
                id="main",
                instructions="M",
                models={"default": "prov/fast", "allowed": ["prov/fast"]},
                delegation={"allowedProfiles": ["worker"], "maxDepth": 2, "maxOpenChildren": 2},
            )
            with pytest.raises(ServiceError) as exc_mod1:
                await srv.update_surface(providers=[prov_one_model], profiles=[p_main_one, p_worker])
            assert exc_mod1.value.code == "model-in-use" and exc_mod1.value.status == 409

            with pytest.raises(ServiceError) as exc_mod2:
                await srv.update_surface(profiles=[p_main_one, p_worker])
            assert exc_mod2.value.code == "model-in-use" and exc_mod2.value.status == 409

            # v0.18.0 Pillar 4: After rewinding back to sp_before, `worker` & `prov/pro` exist ONLY on the
            # frozen historical branch -> update_surface ALLOWS retiring them online, and attempting to rewind
            # back into that retired frozen branch is atomically blocked with 409 implementation-incompatible!
            await sess.rewind(point_id=sp_before)
            p_main_one_no_worker = define_profile(
                id="main",
                instructions="M",
                models={"default": "prov/fast", "allowed": ["prov/fast"]},
            )
            await srv.update_surface(providers=[prov_one_model], profiles=[p_main_one_no_worker])
            with pytest.raises(ServiceError) as exc_rw:
                await sess.rewind(point_id=sp_on_frozen)
            assert exc_rw.value.code == "implementation-incompatible" and exc_rw.value.status == 409
            # Restore providers & profiles for the remaining pending-spawn / queued-directive checks below.
            await srv.update_surface(providers=[prov_two_models], profiles=[p_main, p_worker])

            # Pending spawn protects target profile even BEFORE child conversation is committed!
            sess2 = await srv.create_session(profile_id="main", session_id="s2")
            await sess.close()
            await sess2.submit("spawn worker")
            await asyncio.wait_for(spawn_entered.wait(), timeout=2.0)

            # Queue a PendingDirective referencing prov/pro while active -> blocks removing prov/pro!
            await sess2.directive("followUp", [{"type": "model", "model": "prov/pro"}])
            with pytest.raises(ServiceError) as exc_ps:
                await srv.update_surface(profiles=[p_main_no_worker])
            assert exc_ps.value.code == "surface-in-use" and exc_ps.value.status == 409
            with pytest.raises(ServiceError) as exc_pd:
                await srv.update_surface(profiles=[p_main_one, p_worker])
            assert exc_pd.value.code == "model-in-use" and exc_pd.value.status == 409

            spawn_gate.set()
            await sess2.when_idle()

            # Reentrancy guard inside commit_lock -> 409 reentrant-surface-update!
            async def _bad_reentrant_update():
                await srv.update_surface(workspace_instructions="nope")

            with pytest.raises(ServiceError) as exc_re1:
                await sess2.run_with_commit_lock(_bad_reentrant_update)
            assert exc_re1.value.code == "reentrant-surface-update" and exc_re1.value.status == 409

            async def _bad_reentrant_override():
                await sess2.set_overrides({"tools": {"x": "disabled"}}, scope="session")

            with pytest.raises(ServiceError) as exc_re2:
                await sess2.run_with_commit_lock(_bad_reentrant_override)
            assert exc_re2.value.code == "reentrant-surface-update" and exc_re2.value.status == 409

            # sideband.on_complete executes OUTSIDE commit_lock -> calling update_surface & set_overrides SUCCEEDS!
            on_complete_ran = []

            async def _sb_on_complete(_res, _commit):
                await srv.update_surface(workspace_instructions="Updated from sideband!")
                await sess2.set_overrides({"toolGroups": {"mcp:future": "disabled"}}, scope="session")
                on_complete_ran.append(True)

            await sess2.conversations.foreground().sideband(
                directive_prompt="inspect",
                on_complete=_sb_on_complete,
            )
            assert on_complete_ran == [True]
            assert srv.workspace_instructions == "Updated from sideband!"
            assert sess2.overrides()["session"]["toolGroups"] == {"mcp:future": "disabled"}

            # Compatible session's BINDING_KEY auto-advanced on update_surface!
            assert sess2.implementation_info()["compatible"] is True
            await sess2.close()
        finally:
            await srv.close()

        # Cold-opened incompatible session MUST NOT be auto-rebound by update_surface,
        # and missing profile on rebind -> 404 profile-not-found!
        p_main_changed = define_profile(
            id="main",
            instructions="CHANGED-OFFLINE",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/pro"]},
            task_board=True,
        )
        srv2 = create_agent_server(
            data_dir=tmp_path / "srv",
            profiles=[p_main_changed],
            providers=[prov_two_models],
        )
        try:
            # s1 had no worker on current branch (rewound), only main -> incompatible due to structural drift!
            s1_reopened = await srv2.open_session("s1")
            assert s1_reopened.implementation_info()["compatible"] is False
            # update_surface MUST NOT auto-wash already-incompatible s1!
            await srv2.update_surface(workspace_instructions="Another update")
            assert s1_reopened.implementation_info()["compatible"] is False
            await s1_reopened.close()

            # s2 has live child `w1` using removed profile `worker` -> open_session succeeds (compatible=False),
            # rebind() MUST fail with 404 profile-not-found!
            s2_reopened = await srv2.open_session("s2")
            assert s2_reopened.implementation_info()["compatible"] is False
            with pytest.raises(ServiceError) as exc_pnf:
                await s2_reopened.rebind()
            assert exc_pnf.value.code == "profile-not-found" and exc_pnf.value.status == 404
            await s2_reopened.close()
        finally:
            await srv2.close()

    asyncio.run(run())


def test_two_phase_atomic_skill_refresh_and_offline_isolation(tmp_path: Path):
    async def run():
        skills_dir = tmp_path / "skills_src"
        sk1_dir = skills_dir / "sk1"
        sk1_dir.mkdir(parents=True)
        (sk1_dir / "SKILL.md").write_text(
            "---\nname: sk1\ndescription: Skill one\n---\nSkill v1 body",
            encoding="utf-8",
        )
        disc_v1 = discover_skills([skills_dir])
        assert [s.id for s in disc_v1.skills] == ["sk1"]

        p = define_profile(
            id="main",
            instructions="M",
            models={"default": "prov/fast"},
            knowledge={"defaultSkills": ["sk1"], "allowedSkills": ["sk1"]},
        )
        proto = MockProtocol([
            {"text": "ok1", "stop": "stop"},
            {"text": "ok2", "stop": "stop"},
            {"text": "ok3", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path / "data",
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
            skills=disc_v1.skills,
            protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="main", session_id="sk-sess")
            await sess.submit("t1")
            await sess.when_idle()
            assert "Skill v1 body" in proto.requests[0]["payload"]["messages"][0]["content"]
            # v0.11.0: zero .skill-blobs/ and zero skills.json written on disk!
            assert not (tmp_path / "data" / ".skill-blobs").exists()
            sess_dir = session_paths_of(tmp_path / "data", StorageOptions(), "sk-sess").session_dir
            assert not (sess_dir / "skills.json").exists()

            # Update disk skill to v2 -> live update_surface(skills=...) takes effect on next turn immediately!
            (sk1_dir / "SKILL.md").write_text(
                "---\nname: sk1\ndescription: Skill one\n---\nSkill v2 UPDATED",
                encoding="utf-8",
            )
            disc_v2 = discover_skills([skills_dir])
            res = await srv.update_surface(skills=disc_v2.skills)
            assert res["changed"] is True
            assert "skillsRefreshed" not in res
            await sess.submit("t2")
            await sess.when_idle()
            assert "Skill v2 UPDATED" in proto.requests[1]["payload"]["messages"][0]["content"]

            # Revoking skill from profile no longer raises 409 skill-in-use; Layer 3 smoothly omits it!
            p_empty = define_profile(id="main", instructions="M", models={"default": "prov/fast"})
            res_empty = await srv.update_surface(profiles=[p_empty])
            assert res_empty["changed"] is True
            await sess.submit("t3")
            await sess.when_idle()
            assert "Skill v2 UPDATED" not in proto.requests[2]["payload"]["messages"][0]["content"]
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 4. 3-Layer Overrides (memory > session > server) & list_tools Enumeration
# ==============================================================================


def test_three_layer_overrides_rewind_fork_and_list_tools(tmp_path: Path):
    async def run():
        t_core = _make_tool("core_a")
        t_gh1 = _make_tool("gh_list", kind="mcp")
        t_gh2 = _make_tool("gh_create", kind="mcp")
        t_beta = _make_tool("beta_run", kind="mcp")
        t_jira = _make_tool("jira_open", kind="mcp")

        p_dyn = define_profile(
            id="dyn",
            instructions="D",
            models={"default": "prov/fast"},
            tools=["core_a"],
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "eager"},
        )
        p_lock = define_profile(
            id="lock",
            instructions="L",
            models={"default": "prov/fast"},
            tools=["core_a"],
            tool_pool={"mode": "locked"},
        )
        proto_s2 = MockProtocol([{"text": "hi", "stop": "stop"}, {"text": "hi2", "stop": "stop"}])
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_dyn, p_lock],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_core],
            tool_groups={
                "mcp:github": {"tools": [t_gh1, t_gh2], "enabled": True, "delivery": "eager"},
                "mcp:beta": {"tools": [t_beta], "enabled": False, "delivery": "eager"},
            },
            protocol=proto_s2,
        )
        try:
            # server.list_tools: registered only; owner="system" -> []
            assert srv.list_tools(owner="system") == []
            mcp_srv_tools = srv.list_tools(kind="mcp")
            assert {t["name"] for t in mcp_srv_tools} == {"gh_list", "gh_create", "beta_run"}

            # S1 (dynamic)
            s1 = await srv.create_session(profile_id="dyn", session_id="s1")

            # Reserved names & "default" group rejected with 400 invalid-override
            with pytest.raises(ServiceError) as exc1:
                await s1.set_overrides({"tools": {"tool_changes_notice": "disabled"}})
            assert exc1.value.code == "invalid-override" and exc1.value.status == 400

            with pytest.raises(ServiceError) as exc2:
                await s1.set_overrides({"toolGroups": {"default": "disabled"}})
            assert exc2.value.code == "invalid-override" and exc2.value.status == 400

            # Unknown future group/tool allowed!
            await s1.set_overrides({"toolGroups": {"mcp:future": "disabled"}}, scope="memory")

            # Disable mcp:github & enable server standby mcp:beta in memory!
            await s1.set_overrides(
                {"toolGroups": {"mcp:github": "disabled", "mcp:beta": "enabled"}},
                scope="memory",
            )
            # Tool-level "enabled" CANNOT override a closed group!
            await s1.set_overrides({"tools": {"gh_list": "enabled"}}, scope="memory")
            by_name_1 = {t["name"]: t for t in s1.list_tools(kind="mcp")}
            assert by_name_1["gh_list"]["status"] == "disabled_by_session"
            assert by_name_1["gh_list"]["overrideScope"] == "memory"
            assert by_name_1["beta_run"]["status"] == "active"
            assert by_name_1["beta_run"]["overrideScope"] == "memory"

            # Global update_surface preserves memory overrides AND makes newly added mcp:jira visible!
            await srv.update_surface(
                workspace_instructions="Hot reloaded",
                tool_groups={"mcp:jira": {"tools": [t_jira], "enabled": True, "delivery": "eager"}},
            )
            by_name_2 = {t["name"]: t for t in s1.list_tools(kind="mcp")}
            assert by_name_2["gh_list"]["status"] == "disabled_by_session"
            assert by_name_2["beta_run"]["status"] == "active"
            assert by_name_2["jira_open"]["status"] == "active"

            # Layer 3 tool "enabled" DOES cancel Layer 2 tool "disabled" when group is ON!
            await s1.set_overrides({"tools": {"jira_open": "disabled"}}, scope="session")
            assert {t["name"]: t for t in s1.list_tools()}["jira_open"]["status"] == "disabled_by_session"
            assert {t["name"]: t for t in s1.list_tools()}["jira_open"]["overrideScope"] == "session"
            await s1.set_overrides({"tools": {"jira_open": "enabled"}}, scope="memory")
            assert {t["name"]: t for t in s1.list_tools()}["jira_open"]["status"] == "active"
            assert {t["name"]: t for t in s1.list_tools()}["jira_open"]["overrideScope"] == "memory"

            # Narrowing by binding shows "narrowed_by_binding"; locked shows "outside_pool" & cannot enable standby!
            await s1.directive("followUp", [{"type": "tools", "tools": ["core_a"]}])
            assert {t["name"]: t for t in s1.list_tools()}["jira_open"]["status"] == "narrowed_by_binding"

            # Close & reopen S1 -> memory overrides reset to zero, session overrides persist!
            await s1.close()
            s1_re = await srv.open_session("s1")
            assert s1_re.overrides()["memory"] == {"toolGroups": {}, "tools": {}}
            assert s1_re.overrides()["session"]["tools"] == {"jira_open": "disabled"}
            re_map = {t["name"]: t for t in s1_re.list_tools()}
            assert re_map["beta_run"]["status"] == "disabled_by_server"
            assert re_map["jira_open"]["status"] == "disabled_by_session"
            await s1_re.close()

            # Locked conversation CANNOT enable standby group via "enabled" and marks non-pool tools outside_pool!
            s_lock = await srv.create_session(profile_id="lock", session_id="s-lock")
            await s_lock.set_overrides({"toolGroups": {"mcp:beta": "enabled"}}, scope="memory")
            lock_map = {t["name"]: t for t in s_lock.list_tools()}
            assert lock_map["beta_run"]["status"] == "outside_pool"
            # System tools included when owner="system"
            sys_tools = s_lock.list_tools(owner="system")
            assert any(t["name"] == "read_artifact" and t["owner"] == "system" for t in sys_tools)
            await s_lock.close()

            # S2: scope="session" persists, rolls back on rewind(point_id), and inherited on fork_session(point_id)!
            s2 = await srv.create_session(profile_id="dyn", session_id="s2")
            await s2.set_overrides({"toolGroups": {"mcp:github": "disabled"}}, scope="session")
            await s2.submit("t1")
            await s2.when_idle()
            p1 = s2.safe_points()[-1]["pointId"]

            # After P1, restore mcp:github to inherit!
            await s2.set_overrides({"toolGroups": {"mcp:github": "inherit"}}, scope="session")
            await s2.submit("t2")
            await s2.when_idle()
            assert {t["name"]: t for t in s2.list_tools()}["gh_list"]["status"] == "active"

            # Fork at P1 -> forked session inherits mcp:github disabled!
            s2_fork = await srv.fork_session("s2", point_id=p1, new_session_id="s2-fork")
            assert s2_fork.overrides()["session"]["toolGroups"] == {"mcp:github": "disabled"}
            assert {t["name"]: t for t in s2_fork.list_tools()}["gh_list"]["status"] == "disabled_by_session"
            await s2_fork.close()

            # Rewind S2 to P1 -> restores mcp:github disabled!
            await s2.rewind(point_id=p1)
            assert s2.overrides()["session"]["toolGroups"] == {"mcp:github": "disabled"}
            assert {t["name"]: t for t in s2.list_tools()}["gh_list"]["status"] == "disabled_by_session"
            await s2.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 5. 4-Segment Outbound Order, Pure commitSeq Admission Across Restart,
#    discovery="always" Byte-Identical Prefix, & Active background_task Keepalive
# ==============================================================================


def test_four_segment_order_pure_commitseq_admission_and_discovery_always(tmp_path: Path):
    async def run():
        # 5A: discovery="always" keeps system[0] and tools 100% byte-identical before & after async deferred MCP!
        p_always = define_profile(
            id="always",
            instructions="Sys",
            models={"default": "prov/fast"},
            tool_pool={
                "mode": "dynamic",
                "groups": ["mcp:*"],
                "dynamicDelivery": "deferred",
                "discovery": "always",
            },
        )
        proto_a = MockProtocol([
            {"text": "r1", "stop": "stop"},
            {"text": "r2", "stop": "stop"},
        ])
        srv_a = create_agent_server(
            data_dir=tmp_path / "always",
            profiles=[p_always],
            providers=[DEFAULT_PROVIDER],
            protocol=proto_a,
        )
        try:
            sess = await srv_a.create_session(profile_id="always")
            await sess.submit("turn 1 before mcp")
            await sess.when_idle()

            # Inject deferred MCP group before turn 2
            await srv_a.update_surface(
                tool_groups={"mcp:gh": {"tools": [_make_tool("gh_pr", kind="mcp", usage_prompt="Use gh_pr carefully")]}}
            )
            await sess.submit("turn 2 after mcp")
            await sess.when_idle()

            req1 = proto_a.requests[0]["payload"]
            req2 = proto_a.requests[1]["payload"]
            assert req1["messages"][0]["content"] == req2["messages"][0]["content"]
            assert "<deferred_tools>" in req1["messages"][0]["content"]
            assert req1["tools"] == req2["tools"]
            assert [t["name"] for t in req1["tools"]] == ["read_artifact", "search_tools"]
            # Turn 2 has <tool_changes> with search_tools hint!
            tail_str = json.dumps(req2["messages"][-2:])
            assert "<tool_changes>" in tail_str
            assert "Added groups: mcp:gh [mcp]" in tail_str
            assert "Use search_tools({ query, group?, limit? }) to discover deferred tools, or search_tools({ names }) to admit exact canonical names." in tail_str
            await sess.close()
        finally:
            await srv_a.close()

        # 5B: 4-segment order + pure commitSeq admission (`zeta_query` then `alpha_query`) surviving restart!
        t_c2 = _make_tool("core_z")
        t_c1 = _make_tool("core_a")
        t_def_z = _make_tool("zeta_query", delivery="deferred", usage_prompt="ZETA_USAGE")
        t_def_a = _make_tool("alpha_query", kind="mcp", delivery="deferred", usage_prompt="ALPHA_USAGE")
        t_ed_b = _make_tool("dyn_b", kind="mcp", delivery="eager")
        t_ed_a = _make_tool("dyn_a", kind="mcp", delivery="eager")

        p_ord = define_profile(
            id="ord",
            instructions="O",
            models={"default": "prov/fast"},
            tools=["core_z", "core_a", "zeta_query"],
            deferred_tools=["zeta_query"],
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "deferred"},
        )
        proto_b1 = MockProtocol([
            {"stop": "tools", "toolCalls": [{"id": "s1", "name": "search_tools", "arguments": json.dumps({"query": "zeta_query"})}]},
            {"stop": "tools", "toolCalls": [{"id": "s2", "name": "search_tools", "arguments": json.dumps({"query": "alpha_query"})}]},
            {"text": "done1", "stop": "stop"},
        ])
        srv_b1 = create_agent_server(
            data_dir=tmp_path / "order",
            profiles=[p_ord],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_c2, t_c1, t_def_z],
            tool_groups={
                "mcp:b": {"tools": [t_ed_b], "delivery": "eager"},
                "mcp:a": {"tools": [t_ed_a, t_def_a]},
            },
            protocol=proto_b1,
        )
        try:
            sess = await srv_b1.create_session(profile_id="ord", session_id="s-ord")
            await sess.submit("search both")
            await sess.when_idle()

            # Step 3 request has exact 4-segment order:
            # [core_z, core_a] -> [read_artifact, search_tools] -> [dyn_a (mcp:a), dyn_b (mcp:b)] -> [zeta_query, alpha_query]!
            req3 = proto_b1.requests[2]["payload"]
            names3 = [t["name"] for t in req3["tools"]]
            assert names3 == [
                "core_z",
                "core_a",
                "read_artifact",
                "search_tools",
                "dyn_a",
                "dyn_b",
                "zeta_query",
                "alpha_query",
            ]
            sys3 = req3["messages"][0]["content"]
            assert "ZETA_USAGE" in sys3 and "ALPHA_USAGE" in sys3
            assert sys3.index("ZETA_USAGE") < sys3.index("ALPHA_USAGE")

            # list_tools shows admitted=True for both zeta_query and alpha_query!
            lt = {t["name"]: t for t in sess.list_tools()}
            assert lt["zeta_query"]["status"] == "active" and lt["zeta_query"]["admitted"] is True
            assert lt["alpha_query"]["status"] == "active" and lt["alpha_query"]["admitted"] is True
            await sess.close()
        finally:
            await srv_b1.close()

        # Reopen fresh server -> admitted order STILL [..., zeta_query, alpha_query] from pure Journal commitSeq!
        proto_b2 = MockProtocol([{"text": "done2", "stop": "stop"}])
        srv_b2 = create_agent_server(
            data_dir=tmp_path / "order",
            profiles=[p_ord],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_c2, t_c1, t_def_z],
            tool_groups={
                "mcp:b": {"tools": [t_ed_b], "delivery": "eager"},
                "mcp:a": {"tools": [t_ed_a, t_def_a]},
            },
            protocol=proto_b2,
        )
        try:
            sess2 = await srv_b2.open_session("s-ord")
            await sess2.submit("after restart")
            await sess2.when_idle()
            names_after = [t["name"] for t in proto_b2.requests[0]["payload"]["tools"]]
            assert names_after == [
                "core_z",
                "core_a",
                "read_artifact",
                "search_tools",
                "dyn_a",
                "dyn_b",
                "zeta_query",
                "alpha_query",
            ]
            await sess2.close()
        finally:
            await srv_b2.close()

    asyncio.run(run())


def test_deferred_tool_discovery_and_selection_across_restart(tmp_path: Path):
    async def run():
        zeta = "mcp__z__lookup"
        alpha = "mcp__a__lookup"
        case_variant = "mcp__z__Lookup"
        additional = "mcp__z__audit"
        description = "支" * 100 + " billing <directory>"
        calls: list[str] = []
        groups = {
            "mcp:a": {"tools": [_make_tool(alpha, kind="mcp", description=description)]},
            "mcp:z": {"tools": [
                _make_tool(zeta, kind="mcp", usage_prompt="ZETA_USAGE", execute=lambda _a, _c: calls.append(zeta)),
                _make_tool(case_variant, kind="mcp"),
                _make_tool(additional, kind="mcp", description="Audit <directory> & logs"),
                _make_tool("zeta_unselected", kind="mcp"),
            ]},
            "mcp:disabled": {"tools": [_make_tool("disabled_lookup", kind="mcp")]},
        }
        profile = define_profile(
            id="p", instructions="Search first.", models={"default": "prov/fast"},
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"]},
        )

        def call(call_id, arguments, name="search_tools"):
            return {"id": call_id, "name": name, "arguments": json.dumps(arguments)}

        def batch(*tool_calls):
            return {"stop": "tools", "toolCalls": list(tool_calls)}

        protocol = MockProtocol([
            batch(
                call("fuzzy", {"query": "BiLliNg"}),
                call("ambiguous", {"query": "lookup", "limit": 1}),
                call("case", {"query": "LOOKUP", "group": "mcp:a"}),
                call("group", {"query": "*", "group": "MCP:a"}),
                call("invalid_names", {"names": ["zeta_unselected", "disabled_lookup"]}),
                call("mixed", {"names": [zeta], "query": "lookup"}),
                call("blank", {"query": " "}),
                call("null", {"query": "*", "group": None}),
                call("limit", {"query": "*", "limit": True}),
                call("unknown_field", {"query": "*", "extra": 1}),
            ),
            batch(
                call("too_early", {}, zeta),
                call("full", {"query": zeta, "limit": 1}),
            ),
            batch(call("names", {"names": [additional, alpha, zeta, additional]}), call("execute", {}, zeta)),
            batch(call("scoped", {"query": "lookup", "group": "mcp:a", "limit": 1})),
        ])

        def server(mock):
            return create_agent_server(
                data_dir=tmp_path, profiles=[profile], providers=[DEFAULT_PROVIDER],
                tool_groups=groups, protocol=mock,
            )

        srv = server(protocol)
        try:
            sess = await srv.create_session(profile_id="p", session_id="discovery")
            await sess.set_overrides({"toolGroups": {"mcp:disabled": "disabled"}}, scope="session")
            budget_before_submit = sess.context_budget()
            await sess.submit("Find a tool.")
            await sess.when_idle()
            facts = {fact["callId"]: fact for fact in sess.tool_facts()}

            def result(call_id):
                return sess.tool_value(facts[call_id]["callRef"])

            assert result("fuzzy") == {
                "tools": [{"name": alpha, "description": "支" * 85, "group": "mcp:a", "kind": "mcp"}],
                "admitted": [],
                "totalMatched": 1,
            }
            ambiguous = result("ambiguous")
            assert ambiguous["totalMatched"] == 3 and len(ambiguous["tools"]) == 1
            assert ambiguous["admitted"] == []
            assert result("case")["admitted"] == []
            assert result("group") == {"tools": [], "admitted": [], "totalMatched": 0}
            for call_id in ("invalid_names", "mixed", "blank", "null", "limit", "unknown_field"):
                assert facts[call_id]["error"]["code"] == "invalid-arguments"
            assert facts["mixed"]["error"]["details"] == {
                "field": "names",
                "reason": "mutually-exclusive",
                "unexpectedKeys": ["query"],
            }
            assert facts["unknown_field"]["error"]["details"] == {
                "reason": "unexpected-keys",
                "unexpectedKeys": ["extra"],
            }
            assert facts["invalid_names"]["error"]["details"] == {
                "field": "names",
                "name": "disabled_lookup",
            }
            assert facts["limit"]["error"]["details"] == {"field": "limit"}
            tool_receipts = {
                m["callId"]: json.loads(m["content"])
                for m in protocol.requests[1]["payload"]["messages"]
                if m.get("role") == "tool"
            }
            assert tool_receipts["mixed"]["error"]["details"] == {
                "field": "names",
                "reason": "mutually-exclusive",
                "unexpectedKeys": ["query"],
            }
            assert tool_receipts["unknown_field"]["error"]["details"] == {
                "reason": "unexpected-keys",
                "unexpectedKeys": ["extra"],
            }
            assert not facts["too_early"]["dispatchStarted"]
            assert result("full")["admitted"] == [zeta]
            assert result("full")["totalMatched"] == 2
            assert result("full")["tools"][0]["name"] == zeta
            assert result("names")["admitted"] == [additional, alpha, zeta]
            assert result("scoped")["admitted"] == [alpha]
            assert calls == [zeta]

            requests = [request["payload"] for request in protocol.requests]
            before_submit = {**requests[0], "messages": requests[0]["messages"][:1]}
            assert budget_before_submit["estimatedInputTokens"] == estimate_input_tokens(before_submit)
            system = requests[0]["messages"][0]["content"]
            assert '<deferred_tools mode="inline" total="5">' in system
            assert "Audit &lt;directory&gt; &amp; logs" in system
            assert "disabled_lookup" not in system and "ZETA_USAGE" not in system
            assert requests[0]["tools"] == requests[1]["tools"]
            assert requests[0]["messages"][0] == requests[1]["messages"][0]
            assert [tool["name"] for tool in requests[3]["tools"]][-3:] == [zeta, additional, alpha]
            assert "ZETA_USAGE" in requests[3]["messages"][0]["content"]
            conversation = sess.conversations.foreground()
            await conversation.probe(prompt="Check inherited inventory.", tools_mode="inherit")
            await conversation.probe(prompt="Read-only without tools.", tools_mode="disabled")
            inherited, disabled = (request["payload"] for request in protocol.requests[-2:])
            assert inherited["messages"][0]["content"] == requests[3]["messages"][0]["content"]
            assert inherited["tools"] == requests[3]["tools"]
            assert "<deferred_tools" not in disabled["messages"][0]["content"]
            assert "search_tools" not in disabled["messages"][0]["content"]
            assert "tools" not in disabled
            await sess.close()
        finally:
            await srv.close()

        reopened_protocol = MockProtocol()
        srv = server(reopened_protocol)
        try:
            sess = await srv.open_session("discovery")
            await sess.submit("Check recovered tools.")
            await sess.when_idle()
            tools = reopened_protocol.requests[0]["payload"]["tools"]
            assert [tool["name"] for tool in tools] == ["read_artifact", "search_tools", zeta, additional, alpha]
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_deferred_tool_catalog_byte_budget():
    from solaris_agent.runtime.context.tool_assembly import build_search_tools_tool
    from solaris_agent.surface.discovery import render_deferred_tool_catalog

    # Provider-safe flat schema (no top-level oneOf / anyOf / not / boolean subschemas).
    params = build_search_tools_tool().parameters
    assert params["type"] == "object" and params["additionalProperties"] is False
    assert "oneOf" not in params and "anyOf" not in params and "not" not in params
    assert all(isinstance(prop, dict) for prop in params["properties"].values())

    # Single verbose/multi-line description is bounded to 256 bytes and does not blow out inline mode.
    prefix_tool = _make_tool("large", group="mcp:z", kind="mcp", description="line1\n- [fake] bad\n" + "搜" * 2048)
    small_tool = _make_tool("small", group="mcp:a", kind="mcp")
    inline_verbose = render_deferred_tool_catalog([prefix_tool, small_tool], "auto")
    assert '<deferred_tools mode="inline" total="2">' in inline_verbose
    assert "\n- [fake]" not in inline_verbose
    assert len(inline_verbose.encode("utf-8")) <= 6144

    # Large pool (> 6144 bytes even after 256B per-entry summaries) switches to search mode with sorted group counts.
    oversized_pool = [
        _make_tool(f"tool_{i}", group="mcp:a" if i % 2 else "mcp:z", kind="mcp", description="搜" * 100)
        for i in range(30)
    ]
    summary = render_deferred_tool_catalog(oversized_pool, "auto")
    assert '<deferred_tools mode="search" total="30">' in summary
    assert "Groups: mcp:a (15), mcp:z (15)" in summary
    assert "tool_0" not in summary
    assert summary.endswith("</deferred_tools>")

    many_groups = [
        _make_tool(f"tool_{i}", group=f"mcp:{'a' * 60}{i}", kind="mcp")
        for i in range(110)
    ]
    omitted = render_deferred_tool_catalog(many_groups, "auto")
    assert '<deferred_tools mode="search" total="110">' in omitted
    assert "... and " in omitted and " more" in omitted
    assert len(omitted.encode("utf-8")) <= 6144
    assert omitted.endswith("</deferred_tools>")

    from solaris_agent.records.summary import extract_search_tools_admitted
    assert extract_search_tools_admitted({
        "name": "search_tools",
        "status": "succeeded",
        "evidence": {"value": {"tools": [{"name": "ignored"}], "admitted": []}},
        "discovery": {"admitted": ["ignored"]},
    }) == []
    assert extract_search_tools_admitted({
        "name": "search_tools",
        "status": "succeeded",
        "receiptContent": json.dumps({"tools": [{"name": "x"}], "admitted": ["x"]}),
    }) == ["x"]


def test_background_task_tool_kept_mounted_after_originating_group_disabled(tmp_path: Path):
    async def run():
        bg_started = asyncio.Event()
        bg_release = asyncio.Event()

        async def _slow_bg(_args, _ctx):
            bg_started.set()
            await bg_release.wait()
            return {"done": True}

        t_bg = _make_tool(
            "bg_worker",
            kind="mcp",
            delivery="eager",
            background={"foregroundTimeoutMs": 100, "maxLifetimeMs": 10000, "allowDetach": True},
            execute=_slow_bg,
        )
        p = define_profile(
            id="p",
            instructions="P",
            models={"default": "prov/fast"},
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "eager"},
        )
        # Turn 1 starts bg_worker -> hands off -> model detaches task -> Turn 1 settles with detached task STILL running!
        # Then host disables mcp:bg, then Turn 2 runs -> MUST NOT have bg_worker, MUST STILL have background_task!
        task_id_holder: list[str] = []

        def _bg_script(req):
            idx = len(proto.requests)
            if idx == 1:
                return {"stop": "tools", "toolCalls": [{"id": "b1", "name": "bg_worker", "arguments": "{}"}]}
            if idx == 2:
                # Extract taskId from previous tool receipt
                tool_msg = next(m for m in reversed(req["payload"]["messages"]) if m.get("role") == "tool")
                tid = json.loads(tool_msg["content"])["taskId"]
                task_id_holder.append(tid)
                return {
                    "stop": "tools",
                    "toolCalls": [
                        {
                            "id": "b2",
                            "name": "background_task",
                            "arguments": json.dumps({"action": "detach", "taskId": tid}),
                        }
                    ],
                }
            if idx == 3:
                return {"text": "detached", "stop": "stop"}
            return {"text": "still-has-bg", "stop": "stop"}

        proto = MockProtocol(_bg_script)
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
            tool_groups={"mcp:bg": {"tools": [t_bg], "delivery": "eager"}},
            protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="p")
            await sess.submit("start and detach bg")
            await sess.when_idle()
            assert len(task_id_holder) == 1
            assert sess.background_tasks.has_active_for_conversation("main") is True

            # Disable originating mcp:bg group while detached background task is STILL running!
            await sess.set_overrides({"toolGroups": {"mcp:bg": "disabled"}}, scope="memory")

            await sess.submit("check bg after disable")
            await sess.when_idle()

            # Turn 2 request MUST NOT have bg_worker, MUST STILL have background_task!
            req_t2_tools = [t["name"] for t in proto.requests[-1]["payload"]["tools"]]
            assert "bg_worker" not in req_t2_tools
            assert "background_task" in req_t2_tools
            bg_release.set()
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())



# ==============================================================================
# 6. Layer 7 <tool_changes>, Double Notice + Anthropic Extended Thinking,
#    3-Point Pre-Dispatch Re-Check, & Turn-Start Core Pinning
# ==============================================================================


def test_tool_changes_notice_truncation_escaping_and_double_layer7_anthropic_thinking(tmp_path: Path):
    # Unit test: XML escaping, entry-boundary <= 2048 byte truncation, and conditional search_tools hint
    prev = {"standalone": ["old_a"], "groups": {"mcp:legacy": {"kind": "mcp", "tools": ["l1", "l2"]}}}
    many_groups = {
        f"mcp:grp_{i:03d}": {"kind": "mcp", "tools": [f"t_{i}_{j}" for j in range(5)]}
        for i in range(150)
    }
    curr = {"standalone": ["new_b"], "groups": many_groups}
    notice_no_hint = compute_tool_changes_notice(
        prev_announced=prev,
        curr_announced=curr,
        has_search_tools=False,
    )
    assert notice_no_hint is not None
    xml = notice_no_hint["content"]
    assert len(xml.encode("utf-8")) <= 2048
    assert xml.startswith("<tool_changes>\n") and xml.endswith("\n</tool_changes>")
    assert "... and " in xml and " more" in xml
    assert "Use search_tools" not in xml
    assert "t_0_0" not in xml  # Whole-group add never expands individual tool names!

    # Surviving-group internal tool diff shows Added tools / Removed tools
    notice_surv = compute_tool_changes_notice(
        prev_announced={"standalone": [], "groups": {"mcp:gh": {"kind": "mcp", "tools": ["a", "b"]}}},
        curr_announced={"standalone": [], "groups": {"mcp:gh": {"kind": "mcp", "tools": ["b", "c"]}}},
        has_search_tools=True,
    )
    assert notice_surv is not None
    assert "Added groups:" not in notice_surv["content"]
    assert "Removed groups:" not in notice_surv["content"]
    assert "Added tools: c" in notice_surv["content"]
    assert "Removed tools: a" in notice_surv["content"]
    assert "Use search_tools({ query, group?, limit? }) to discover deferred tools, or search_tools({ names }) to admit exact canonical names." in notice_surv["content"]

    # End-to-end: TaskBoard + <tool_changes> + restart + 502 retry + Anthropic Extended Thinking!
    async def run():
        anth_prov = {
            "id": "anth",
            "type": "anthropic-messages",
            "baseUrl": "https://api.anthropic.com/v1",
            "auth": {"scheme": "x-api-key", "header": "x-api-key", "credentialRef": "k"},
            "models": [
                {
                    "id": "claude",
                    "contextTokens": 64000,
                    "maxOutputTokens": 4096,
                    "reasoningEfforts": ["low", "medium"],
                }
            ],
        }
        p_tb = define_profile(
            id="tb",
            instructions="TB",
            models={"default": "anth/claude", "defaultEffort": "low"},
            task_board={"maxItems": 10, "staleStepsReminder": 1, "requireCleanOnSettle": False},
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "deferred"},
            limits={"modelRetry": {"maxAttempts": 1}},
        )
        legacy_tools = [_make_tool(f"leg_{i}", kind="mcp") for i in range(3)]
        gh_20_tools = [_make_tool(f"gh_tool_{i:02d}", kind="mcp", description=f"VERY_LONG_DESC_{i}") for i in range(20)]

        # Server 1: Turn 1 runs with initial_tasks so task_board_notice is active on Turn 2 too!
        proto1 = MockProtocol([
            {
                "text": "turn1-ok",
                "blocks": [
                    {"type": "reasoning", "text": "thinking 2", "signature": "sig_2"},
                    {"type": "text", "text": "turn1-ok"},
                ],
                "stop": "stop",
            },
        ])
        srv1 = create_agent_server(
            data_dir=tmp_path / "anth_tb",
            profiles=[p_tb],
            providers=[anth_prov],
            tool_groups={"mcp:legacy": {"tools": legacy_tools}},
            protocol=proto1,
        )
        try:
            sess = await srv1.create_session(
                profile_id="tb",
                session_id="s-tb",
                initial_tasks=[{"id": "t1", "title": "Work", "status": "in_progress"}],
            )
            await sess.submit("start")
            await sess.when_idle()
            # First turn has ZERO <tool_changes>
            assert not any("<tool_changes>" in str(m.get("content", "")) for m in proto1.requests[0]["payload"]["messages"])
            await sess.close()
        finally:
            await srv1.close()

        # Server 2: offline removed mcp:legacy & added 20-tool mcp:github!
        # Attempt 1 fails with retryable 502/transport -> Attempt 2 succeeds -> Turn 3 has no <tool_changes>!
        proto2 = MockProtocol([
            ModelError("transport", retryable=True),
            {"text": "turn2-ok", "blocks": [{"type": "reasoning", "text": "th3", "signature": "sig_3"}, {"type": "text", "text": "turn2-ok"}], "stop": "stop"},
            {"text": "turn3-ok", "stop": "stop"},
        ])
        srv2 = create_agent_server(
            data_dir=tmp_path / "anth_tb",
            profiles=[p_tb],
            providers=[anth_prov],
            tool_groups={"mcp:github": {"tools": gh_20_tools}},
            protocol=proto2,
        )
        try:
            sess2 = await srv2.open_session("s-tb")
            # Turn 2 fails on first try (502) -> baseline MUST NOT advance!
            await sess2.submit("turn 2 fail")
            await sess2.when_idle()
            assert sess2.turns()[-1]["status"] == "failed"

            # Retry Turn 2 -> succeeds & carries BOTH task_board_notice AND tool_changes_notice!
            await sess2.submit("turn 2 retry")
            await sess2.when_idle()
            assert sess2.turns()[-1]["status"] == "completed"

            # Verify BOTH attempts carried <tool_changes>, had NO 20-tool descriptions,
            # AND Anthropic wire adapter stripped BOTH pairs before BP3 & preserved Extended Thinking!
            for idx in (0, 1):
                payload = proto2.requests[idx]["payload"]
                tail_msgs = payload["messages"][-2:]
                tail_names = [m["event"] for m in tail_msgs if m.get("role") == "event"]
                assert tail_names == ["task_board_notice", "tool_changes_notice"]
                tc_text = tail_msgs[-1]["content"]
                assert "Added groups: mcp:github [mcp]" in tc_text
                assert "Removed groups: mcp:legacy [mcp]" in tc_text
                assert "VERY_LONG_DESC_" not in tc_text

                wire = anthropic_wire_input(payload, anth_prov["models"][0], target_model_key="anth/claude")
                assert wire.get("thinking", {}).get("type") == "enabled"
                last_user = wire["messages"][-1]
                assert last_user["role"] == "user"
                # Breakpoint #3 is BEFORE the two folded notice text blocks!
                blocks = last_user["content"]
                assert len(blocks) >= 3
                assert "cache_control" in blocks[-3]
                assert "cache_control" not in blocks[-2]
                assert "cache_control" not in blocks[-1]
                assert "<task_board" in blocks[-2]["text"]
                assert "<tool_changes>" in blocks[-1]["text"]

            # Turn 3: baseline ACKed on Turn 2 -> NO <tool_changes> repeated!
            await sess2.submit("turn 3")
            await sess2.when_idle()
            req3_msgs = proto2.requests[2]["payload"]["messages"]
            assert not any("<tool_changes>" in str(m.get("content", "")) for m in req3_msgs)
            await sess2.close()
        finally:
            await srv2.close()

    asyncio.run(run())


def test_three_point_pre_dispatch_recheck_and_crash_recovery(tmp_path: Path):
    async def run():
        exec_calls: list[str] = []
        policy_calls: list[str] = []

        def _exec(args, _ctx):
            exec_calls.append(str(args))
            return {"ran": True}

        # Case A & B: Point 2 (in-process HITL approval pending -> disable OR schema change -> approve -> blocked!)
        t_del_v1 = _make_tool(
            "gh_delete",
            kind="mcp",
            delivery="eager",
            parameters={"type": "object", "required": ["branch"], "properties": {"branch": {"type": "string"}}},
            approval_policy="always",
            execute=_exec,
        )
        t_del_v2_schema = _make_tool(
            "gh_delete",
            kind="mcp",
            delivery="eager",
            parameters={
                "type": "object",
                "required": ["branch", "force"],
                "properties": {"branch": {"type": "string"}, "force": {"type": "boolean"}},
            },
            approval_policy="always",
            execute=_exec,
        )
        p = define_profile(
            id="p",
            instructions="P",
            models={"default": "prov/fast"},
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "eager"},
        )
        inter_ready = asyncio.Event()
        inter_ids: list[str] = []

        def _on_inter(rec):
            inter_ids.append(rec["interactionId"])
            inter_ready.set()

        # Point 2A: Disabled before approval resolution -> not-executed + tool-disabled!
        proto_2a = MockProtocol([
            {"stop": "tools", "toolCalls": [{"id": "d1", "name": "gh_delete", "arguments": json.dumps({"branch": "main"})}]},
            {"text": "seen-disabled", "stop": "stop"},
        ])
        srv_2a = create_agent_server(
            data_dir=tmp_path / "p2a",
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
            tool_groups={"mcp:gh": {"tools": [t_del_v1], "delivery": "eager"}},
            protocol=proto_2a,
            on_interaction=_on_inter,
        )
        try:
            sess = await srv_2a.create_session(profile_id="p")
            await sess.submit("delete branch")
            await asyncio.wait_for(inter_ready.wait(), timeout=2.0)
            await sess.set_overrides({"toolGroups": {"mcp:gh": "disabled"}}, scope="memory")
            await sess.interactions.resolve(inter_ids[-1], {"approved": True})
            await sess.when_idle()
            assert exec_calls == []
            facts = sess.tool_facts()
            assert facts[0]["status"] == "not-executed"
            assert facts[0]["error"]["code"] == "tool-disabled"
            assert facts[0]["dispatchStarted"] is False
            await sess.close()
        finally:
            await srv_2a.close()

        # Point 2B: Schema changed (different toolFingerprint) while approval pending -> not-executed + tool-changed!
        inter_ready.clear()
        proto_2b = MockProtocol([
            {"stop": "tools", "toolCalls": [{"id": "d2", "name": "gh_delete", "arguments": json.dumps({"branch": "main"})}]},
            {"text": "seen-changed", "stop": "stop"},
        ])
        srv_2b = create_agent_server(
            data_dir=tmp_path / "p2b",
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
            tool_groups={"mcp:gh": {"tools": [t_del_v1], "delivery": "eager"}},
            protocol=proto_2b,
            on_interaction=_on_inter,
        )
        try:
            sess = await srv_2b.create_session(profile_id="p")
            await sess.submit("delete branch")
            await asyncio.wait_for(inter_ready.wait(), timeout=2.0)
            await srv_2b.update_surface(tool_groups={"mcp:gh": {"tools": [t_del_v2_schema], "delivery": "eager"}})
            await sess.interactions.resolve(inter_ids[-1], {"approved": True})
            await sess.when_idle()
            assert exec_calls == []
            facts = sess.tool_facts()
            assert facts[0]["status"] == "not-executed"
            assert facts[0]["error"]["code"] == "tool-changed"
            assert facts[0]["dispatchStarted"] is False
            await sess.close()
        finally:
            await srv_2b.close()

        # Point 1: Blocked BEFORE approval policy runs (zero approval prompt, zero execute)!
        first_call_started = asyncio.Event()
        first_call_go = asyncio.Event()

        async def _blocker(_args, _ctx):
            first_call_started.set()
            await first_call_go.wait()
            return {"ok": True}

        def _should_not_run_policy(_args, _ctx):
            policy_calls.append("CALLED")
            return {"action": "require_approval", "summary": "should not appear"}

        t_blocker = _make_tool("blocker", execute=_blocker)
        t_guarded = _make_tool("guarded", kind="mcp", delivery="eager", approval_policy=_should_not_run_policy, execute=_exec)
        p_ser = define_profile(
            id="pser",
            instructions="P",
            models={"default": "prov/fast"},
            tools=["blocker"],
            tool_scheduling={"maxConcurrentTools": 1},
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "eager"},
        )
        proto_1 = MockProtocol([
            {
                "stop": "tools",
                "toolCalls": [
                    {"id": "b1", "name": "blocker", "arguments": "{}"},
                    {"id": "g1", "name": "guarded", "arguments": "{}"},
                ],
            },
            {"text": "done-p1", "stop": "stop"},
        ])
        srv_1 = create_agent_server(
            data_dir=tmp_path / "p1",
            profiles=[p_ser],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_blocker],
            tool_groups={"mcp:g": {"tools": [t_guarded], "delivery": "eager"}},
            protocol=proto_1,
        )
        try:
            sess = await srv_1.create_session(profile_id="pser")
            await sess.submit("run two")
            await asyncio.wait_for(first_call_started.wait(), timeout=2.0)
            # While blocker holds the sole concurrency slot, disable mcp:g before guarded reaches Point 1!
            await sess.set_overrides({"toolGroups": {"mcp:g": "disabled"}}, scope="memory")
            first_call_go.set()
            await sess.when_idle()
            assert policy_calls == []
            assert exec_calls == []
            g_fact = next(f for f in sess.tool_facts() if f["name"] == "guarded")
            assert g_fact["status"] == "not-executed"
            assert g_fact["error"]["code"] == "tool-disabled"
            await sess.close()
        finally:
            await srv_1.close()

        # Point 3: Crash recovery (unexpired HITL survives restart -> schema changed before approve -> blocked!)
        inter_ready.clear()
        proto_3a = MockProtocol([
            {"stop": "tools", "toolCalls": [{"id": "d3", "name": "gh_delete", "arguments": json.dumps({"branch": "prod"})}]},
        ])
        srv_3a = create_agent_server(
            data_dir=tmp_path / "p3",
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
            tool_groups={"mcp:gh": {"tools": [t_del_v1], "delivery": "eager"}},
            protocol=proto_3a,
            on_interaction=_on_inter,
        )
        try:
            sess = await srv_3a.create_session(profile_id="p", session_id="s-crash")
            await sess.submit("delete prod")
            await asyncio.wait_for(inter_ready.wait(), timeout=2.0)
            saved_iid = inter_ids[-1]
            # Simulate hard crash without settling interaction (close journal directly without cancel!)
            sess._closed = True
            sess.drivers["main"]._turn_task.cancel()
            await asyncio.gather(sess.drivers["main"]._turn_task, return_exceptions=True)
            sess._journal.close()
            srv_3a._open_sessions.clear()
        finally:
            await srv_3a.close()

        # Reopen with changed schema on gh_delete -> recover() -> approve -> Point 3 blocks with tool-changed!
        proto_3b = MockProtocol([{"text": "recovered-blocked", "stop": "stop"}])
        srv_3b = create_agent_server(
            data_dir=tmp_path / "p3",
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
            tool_groups={"mcp:gh": {"tools": [t_del_v2_schema], "delivery": "eager"}},
            protocol=proto_3b,
        )
        try:
            sess_re = await srv_3b.open_session("s-crash")
            rec_res = await sess_re.recover()
            assert saved_iid in rec_res["resumedInteractions"]
            await sess_re.interactions.resolve(saved_iid, {"approved": True})
            await sess_re.when_idle()
            assert exec_calls == []
            fact = sess_re.tool_facts()[0]
            assert fact["status"] == "not-executed"
            assert fact["error"]["code"] == "tool-changed"
            assert fact["dispatchStarted"] is False
            await sess_re.close()
        finally:
            await srv_3b.close()

    asyncio.run(run())


def test_turn_start_core_pinning_vs_mid_turn_dynamic_group_arrival(tmp_path: Path):
    async def run():
        tool_entered = asyncio.Event()
        tool_go = asyncio.Event()

        async def _slow_core(_args, _ctx):
            tool_entered.set()
            await tool_go.wait()
            return {"ok": True}

        t_core = _make_tool("core_step", execute=_slow_core)
        t_dyn = _make_tool("dyn_new", kind="mcp", delivery="eager")
        p = define_profile(
            id="p",
            instructions="CoreV1",
            models={"default": "prov/fast"},
            tools=["core_step"],
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "eager"},
        )
        proto = MockProtocol([
            {"stop": "tools", "toolCalls": [{"id": "c1", "name": "core_step", "arguments": "{}"}]},
            {"text": "turn1-done", "stop": "stop"},
            {"text": "turn2-done", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_core],
            workspace_instructions="WS_V1",
            protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="p")
            await sess.submit("turn 1")
            await asyncio.wait_for(tool_entered.wait(), timeout=2.0)

            # Mid-turn: update BOTH core workspaceInstructions AND dynamic toolGroups!
            await srv.update_surface(
                workspace_instructions="WS_V2",
                tool_groups={"mcp:hot": {"tools": [t_dyn], "delivery": "eager"}},
            )
            tool_go.set()
            await sess.when_idle()

            # Step 2 of Turn 1 MUST STILL see pinned WS_V1 (core pinned!), YET DOES see dyn_new (dynamic group!)
            req_step2 = proto.requests[1]["payload"]
            assert "WS_V1" in req_step2["messages"][0]["content"]
            assert "WS_V2" not in req_step2["messages"][0]["content"]
            assert "dyn_new" in [t["name"] for t in req_step2["tools"]]

            # Turn 2 sees NEW core WS_V2!
            await sess.submit("turn 2")
            await sess.when_idle()
            req_turn2 = proto.requests[2]["payload"]
            assert "WS_V2" in req_turn2["messages"][0]["content"]
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())



# ==============================================================================
# 7. Sideband Dual Mode (`inherit` vs `disabled`) Across All 3 Wire Adapters
# ==============================================================================


def test_sideband_dual_mode_inherit_vs_disabled_across_three_wire_adapters(tmp_path: Path):
    async def run():
        t_calc = _make_tool(
            "calc",
            description="A very verbose calculator description " + ("X" * 400),
            usage_prompt="CALC_USAGE_GUIDE",
            execute=lambda args, _ctx: {"sum": 42},
        )
        settle_seen: list[str] = []

        async def _on_before_settle(ctx):
            pr = await ctx.probe(prompt="check settle", tools_mode="disabled")
            settle_seen.append(pr.text)
            return {"action": "settle"}

        p = define_profile(
            id="p",
            instructions="Main instructions",
            models={"default": "prov/fast"},
            tools=["calc"],
            completion={"mode": "open", "onBeforeSettle": _on_before_settle},
            context={"compaction": {"toolsMode": "disabled"}},
        )
        proto = MockProtocol([
            # Turn 1: calls calc -> gets tool receipt -> replies
            {"stop": "tools", "toolCalls": [{"id": "c1", "name": "calc", "arguments": json.dumps({"x": "1+1"})}]},
            {"text": "Answer is 42", "stop": "stop"},
            # Settle probe (tools_mode="disabled")
            {"text": "settle-probe-ok", "stop": "stop"},
            # Manual probe inherit
            {"text": "probe-inherit-ok", "stop": "stop"},
            # Manual probe disabled
            {"text": "probe-disabled-ok", "stop": "stop"},
            # Compaction (profile toolsMode="disabled")
            {"text": json.dumps({"spans": []}), "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_calc],
            workspace_instructions="WORKSPACE_KEEP",
            protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="p")
            await sess.submit("compute 1+1")
            await sess.when_idle()
            assert settle_seen == ["settle-probe-ok"]

            conv = sess.conversations.foreground()
            r_inh = await conv.probe(prompt="summarize inherit", tools_mode="inherit")
            r_dis = await conv.probe(prompt="summarize disabled", tools_mode="disabled")
            assert r_inh["text"] == "probe-inherit-ok"
            assert r_dis["text"] == "probe-disabled-ok"

            await conv.compact()

            # Compare inherit (idx 3) vs disabled (idx 4) payloads!
            p_settle_dis = proto.requests[2]["payload"]
            p_inh = proto.requests[3]["payload"]
            p_dis = proto.requests[4]["payload"]
            p_comp_dis = proto.requests[5]["payload"]

            # inherit keeps tools + toolChoice="none" + CALC_USAGE_GUIDE
            assert p_inh.get("tools") is not None and len(p_inh["tools"]) > 0
            assert p_inh.get("toolChoice") == "none"
            assert "CALC_USAGE_GUIDE" in p_inh["messages"][0]["content"]

            # disabled omits tools & toolChoice, omits CALC_USAGE_GUIDE, keeps WORKSPACE_KEEP,
            # has strictly lower estimatedInputTokens, and folds toolCalls/role=="tool" to plain text!
            for dis_payload in (p_settle_dis, p_dis, p_comp_dis):
                assert "tools" not in dis_payload
                assert "toolChoice" not in dis_payload
                sys_txt = dis_payload["messages"][0]["content"]
                assert "Main instructions" in sys_txt
                assert "WORKSPACE_KEEP" in sys_txt
                assert "CALC_USAGE_GUIDE" not in sys_txt
                assert all(m.get("role") != "tool" for m in dis_payload["messages"])
                assert all("toolCalls" not in m for m in dis_payload["messages"])
                # Folded tool text is preserved
                joined = "\n".join(str(m.get("content", "")) for m in dis_payload["messages"])
                assert "[tool_call name=calc" in joined
                assert "[tool_result name=calc" in joined

            # Budget check on persisted FrozenRequests: disabled < inherit
            req_inh = sess._journal.records[f"request:{r_inh['requestRef']}"]
            req_dis = sess._journal.records[f"request:{r_dis['requestRef']}"]
            assert req_dis["estimatedInputTokens"] < req_inh["estimatedInputTokens"]

            # Wire adapter verification across ALL 3 protocols: ZERO tool_use/tool_result/function_call/tool_calls!
            # 1) chat-completions
            cc_wire = chat_wire_input(p_dis)
            assert "tools" not in cc_wire and "tool_choice" not in cc_wire
            assert all(m.get("role") != "tool" and "tool_calls" not in m for m in cc_wire["messages"])

            # 2) openai-responses
            resp_wire = responses_wire_input(p_dis, target_model_key="prov/fast")
            assert "tools" not in resp_wire and "tool_choice" not in resp_wire
            assert all(it.get("type") not in ("function_call", "function_call_output") for it in resp_wire["input"])

            # 3) anthropic-messages
            anth_wire = anthropic_wire_input(p_dis, target_model_key="prov/fast")
            assert "tools" not in anth_wire and "tool_choice" not in anth_wire
            for m in anth_wire["messages"]:
                for b in m["content"]:
                    assert b.get("type") not in ("tool_use", "tool_result")

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())



def test_rewind_fork_tool_changes_baseline_and_descriptor_v5_and_ask_inherit(tmp_path: Path):
    async def run():
        t_core_1 = _make_tool("core_t", kind="custom", delivery="eager")
        t_core_2 = _make_tool("core_t", kind="plugin", delivery="eager")
        t_a = _make_tool("a_tool", kind="mcp", delivery="deferred")
        t_b = _make_tool("b_tool", kind="mcp", delivery="deferred")

        p_parent = define_profile(
            id="parent",
            instructions="P",
            models={"default": "prov/fast"},
            tools=["core_t"],
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "deferred"},
            delegation={
                "allowedProfiles": ["peer"],
                "maxDepth": 2,
                "maxOpenChildren": 2,
                "allowCommunication": True,
            },
        )
        p_peer = define_profile(
            id="peer",
            instructions="Peer",
            models={"default": "prov/fast"},
            tools=["core_t"],
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "eager"},
        )
        proto = MockProtocol([
            {"text": "t1", "stop": "stop"},  # Turn 1 (only mcp:a)
            {"text": "t2", "stop": "stop"},  # Turn 2 (mcp:a + mcp:b -> sees Added groups: mcp:b)
            {"text": "t3-rewound", "stop": "stop"},  # Turn 3 after rewind to P1 -> MUST see Added groups: mcp:b AGAIN!
            {"text": "t4-fork", "stop": "stop"},  # Fork from P1 -> MUST see Added groups: mcp:b!
            # Peer ask: parent calls conversation_ask -> peer sideband -> parent replies
            {"stop": "tools", "toolCalls": [{"id": "a1", "name": "conversation_ask", "arguments": json.dumps({"targetId": "peer1", "question": "status?"})}]},
            {"text": "peer-answer", "stop": "stop"},
            {"text": "parent-done", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_parent, p_peer],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_core_1],
            tool_groups={"mcp:a": {"tools": [t_a]}},
            protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="parent", session_id="s-base")
            h0 = sess.implementation_info()["availableHash"]

            # Turn 1 establishes baseline {standalone: [core_t], groups: {mcp:a}}
            await sess.submit("turn 1")
            await sess.when_idle()
            p1 = sess.safe_points()[-1]["pointId"]

            # Dynamic group addition does NOT change implementation hash v5!
            await srv.update_surface(tool_groups={"mcp:b": {"tools": [t_b]}})
            assert sess.implementation_info()["availableHash"] == h0

            # Live context_budget() shares Layer 7 <tool_changes> projection with Turn 2!
            live_budget_before_t2 = sess.context_budget()
            assert live_budget_before_t2["estimatedInputTokens"] > 0

            # Turn 2 sees Added groups: mcp:b and ACKs it on this branch
            await sess.submit("turn 2")
            await sess.when_idle()
            assert "Added groups: mcp:b [mcp]" in json.dumps(proto.requests[1]["payload"]["messages"][-2:])

            # Rewind to P1 -> branch baseline resets to Turn 1 (only mcp:a)!
            await sess.rewind(point_id=p1)
            await sess.submit("turn 3 after rewind")
            await sess.when_idle()
            assert "Added groups: mcp:b [mcp]" in json.dumps(proto.requests[2]["payload"]["messages"][-2:])

            # Fork from P1 -> forked session baseline ALSO resets to Turn 1 (only mcp:a)!
            forked = await srv.fork_session("s-base", point_id=p1, new_session_id="s-fork")
            await forked.submit("fork turn")
            await forked.when_idle()
            assert "Added groups: mcp:b [mcp]" in json.dumps(proto.requests[3]["payload"]["messages"][-2:])
            await forked.close()

            # Core tool kind change DOES change implementation hash v5 (and auto-advances compatible session!)
            await srv.update_surface(registered_tools=[t_core_2])
            h1 = sess.implementation_info()["availableHash"]
            assert h1 != h0
            assert sess.implementation_info()["compatible"] is True

            # conversation_ask defaults to tools_mode="inherit" (target tools + toolChoice="none")
            await sess.conversations.create(profile_id="peer", parent_id="main", conversation_id="peer1")
            await sess.submit("ask peer")
            await sess.when_idle()
            peer_sb_payload = proto.requests[5]["payload"]
            assert peer_sb_payload.get("toolChoice") == "none"
            assert "core_t" in [t["name"] for t in peer_sb_payload.get("tools") or ()]

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())



def test_r1_p1_1_core_tool_pinned_mid_turn_closure_refresh_and_approval_lease(tmp_path: Path):
    """P1-1 + P2-2:
    1) Core tool hot-updated mid-turn (schema changed) still executes cleanly on Step 2 under pinned_core,
       while a dynamic group disabled mid-turn is blocked at Point 1/2 with tool-disabled.
    2) Same-schema closure refresh of a core tool mid-turn is adopted seamlessly by compose_turn_surface
       without tool-changed mismatch.
    3) Replacing ONLY approval_policy callable creates a distinct lease key so update_surface().retired
       drains cleanly only after the old-policy call finishes.
    """
    async def run():
        step1_started = asyncio.Event()
        step1_release = asyncio.Event()
        log: list[str] = []

        async def _gate_exec(_args, _ctx):
            step1_started.set()
            await step1_release.wait()
            return {"ok": True}

        async def _core_v1(_args, _ctx):
            log.append("core_v1")
            return {"v": 1}

        async def _core_v2_schema(_args, _ctx):
            log.append("core_v2_schema")
            return {"v": 2}

        async def _dyn_exec(_args, _ctx):
            log.append("dyn")
            return {"d": 1}

        t_gate = _make_tool("gate", execute=_gate_exec)
        t_core_v1 = _make_tool("core_op", description="core v1", execute=_core_v1)
        t_core_v2_schema = _make_tool("core_op", description="core v2 CHANGED SCHEMA", execute=_core_v2_schema)
        t_dyn = _make_tool("dyn_op", kind="mcp", delivery="eager", execute=_dyn_exec)

        p = define_profile(
            id="p",
            instructions="P",
            models={"default": "prov/fast"},
            tools=["gate", "core_op"],
            tool_scheduling={"maxConcurrentTools": 1},
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "eager"},
        )
        proto_a = MockProtocol([
            {
                "stop": "tools",
                "toolCalls": [
                    {"id": "c1", "name": "gate", "arguments": "{}"},
                    {"id": "c2", "name": "core_op", "arguments": "{}"},
                    {"id": "c3", "name": "dyn_op", "arguments": "{}"},
                ],
            },
            # Step 2: core_op STILL executes cleanly under pinned_core despite changed schema in live surface!
            {"stop": "tools", "toolCalls": [{"id": "c4", "name": "core_op", "arguments": "{}"}]},
            {"text": "all-done", "stop": "stop"},
        ])
        srv_a = create_agent_server(
            data_dir=tmp_path / "part_a",
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_gate, t_core_v1],
            tool_groups={"mcp:dyn": {"tools": [t_dyn], "delivery": "eager"}},
            protocol=proto_a,
        )
        try:
            sess = await srv_a.create_session(profile_id="p")
            await sess.submit("go")
            await asyncio.wait_for(step1_started.wait(), timeout=2.0)

            # Mid-turn (while gate holds the sole slot): hot-update core_op schema AND disable dynamic group mcp:dyn
            await srv_a.update_surface(
                registered_tools=[t_gate, t_core_v2_schema],
                tool_groups={"mcp:dyn": {"tools": [t_dyn], "delivery": "eager", "enabled": False}},
            )
            step1_release.set()
            await sess.when_idle()

            # core_op MUST have executed cleanly TWICE under pinned_core (v1), while dyn_op MUST be blocked at Point 1/2!
            assert log == ["core_v1", "core_v1"]
            all_facts = sess.tool_facts()
            core_facts = [f for f in all_facts if f["name"] == "core_op"]
            dyn_facts = [f for f in all_facts if f["name"] == "dyn_op"]
            assert len(core_facts) == 2
            assert all(f["status"] == "succeeded" for f in core_facts)
            assert len(dyn_facts) == 1
            assert dyn_facts[0]["status"] == "not-executed"
            assert dyn_facts[0]["error"]["code"] == "tool-disabled"
            await sess.close()
        finally:
            await srv_a.close()

        # Part B: Same-schema closure refresh of core_op mid-turn -> compose_turn_surface adopts live closure!
        step1_started.clear()
        step1_release.clear()
        log.clear()
        policy_log: list[str] = []

        def _pol_v1(_args, _ctx):
            policy_log.append("pol_v1")
            return {"status": "allow"}

        def _pol_v2(_args, _ctx):
            policy_log.append("pol_v2")
            return {"status": "allow"}

        async def _core_v1_b(_args, _ctx):
            log.append("exec_v1")
            return {"v": 1}

        async def _core_v2_closure(_args, _ctx):
            log.append("exec_v2_refreshed")
            return {"v": 2}

        t_core_b1 = _make_tool("core_op", description="same desc", execute=_core_v1_b, approval_policy=_pol_v1)
        t_core_b2 = _make_tool("core_op", description="same desc", execute=_core_v2_closure, approval_policy=_pol_v2)

        proto_b = MockProtocol([
            {"stop": "tools", "toolCalls": [{"id": "b1", "name": "gate", "arguments": "{}"}]},
            {"stop": "tools", "toolCalls": [{"id": "b2", "name": "core_op", "arguments": "{}"}]},
            {"text": "refreshed-ok", "stop": "stop"},
        ])
        srv_b = create_agent_server(
            data_dir=tmp_path / "part_b",
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_gate, t_core_b1],
            protocol=proto_b,
        )
        try:
            sess = await srv_b.create_session(profile_id="p")
            await sess.submit("go b")
            await asyncio.wait_for(step1_started.wait(), timeout=2.0)
            upd = await srv_b.update_surface(registered_tools=[t_gate, t_core_b2])
            assert upd["changed"] is False  # same-schema closure refresh
            step1_release.set()
            await sess.when_idle()
            assert log == ["exec_v2_refreshed"]
            assert policy_log == ["pol_v2"]
            await sess.close()
        finally:
            await srv_b.close()

        # Part C (P2-2): Replacing ONLY approval_policy callable drains retired after in-flight call exits!
        slow_started = asyncio.Event()
        slow_release = asyncio.Event()

        async def _shared_exec(_args, _ctx):
            slow_started.set()
            await slow_release.wait()
            return {"ok": True}

        t_pol_1 = _make_tool("pol_t", description="same", execute=_shared_exec, approval_policy=_pol_v1)
        t_pol_2 = _make_tool("pol_t", description="same", execute=_shared_exec, approval_policy=_pol_v2)
        p_pol = define_profile(
            id="ppol",
            instructions="P",
            models={"default": "prov/fast"},
            tools=["pol_t"],
        )
        proto_c = MockProtocol([
            {"stop": "tools", "toolCalls": [{"id": "p1", "name": "pol_t", "arguments": "{}"}]},
            {"text": "done", "stop": "stop"},
        ])
        srv_c = create_agent_server(
            data_dir=tmp_path / "part_c",
            profiles=[p_pol],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_pol_1],
            protocol=proto_c,
        )
        try:
            sess = await srv_c.create_session(profile_id="ppol")
            await sess.submit("run pol")
            await asyncio.wait_for(slow_started.wait(), timeout=2.0)
            upd_c = await srv_c.update_surface(registered_tools=[t_pol_2])
            assert upd_c["changed"] is False
            retired = upd_c["retired"]
            assert not retired.done()
            slow_release.set()
            await asyncio.wait_for(retired, timeout=2.0)
            await sess.when_idle()
            await sess.close()
        finally:
            await srv_c.close()

    asyncio.run(run())


def test_r1_p1_2_mid_turn_steer_rejects_hot_added_model_against_pinned_core(tmp_path: Path):
    """P1-2: Mid-turn steer/interrupt validates against compose_turn_surface(pinned_core, live_surface),
    so a newly hot-added model not in pinned_core is rejected cleanly at directive submission rather than
    crashing the active turn asynchronously; followUp still validates against live surface for the next turn.
    """
    async def run():
        hold_started = asyncio.Event()
        hold_release = asyncio.Event()

        async def _hold(_args, _ctx):
            hold_started.set()
            await hold_release.wait()
            return {"ok": True}

        t_hold = _make_tool("hold", execute=_hold)
        prov = make_provider(
            "prov",
            models=[
                {"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_000},
                {"id": "smart", "contextTokens": 32_000, "maxOutputTokens": 4_000},
            ],
        )
        p_v1 = define_profile(
            id="p",
            instructions="P",
            models={"default": "prov/fast", "allowed": ["prov/fast"]},
            tools=["hold"],
        )
        p_v2 = define_profile(
            id="p",
            instructions="P",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/smart"]},
            tools=["hold"],
        )
        proto = MockProtocol([
            {"stop": "tools", "toolCalls": [{"id": "h1", "name": "hold", "arguments": "{}"}]},
            {"text": "turn1-ok", "stop": "stop"},
            {"text": "turn2-smart-ok", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_v1],
            providers=[prov],
            registered_tools=[t_hold],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="p")
            await sess.submit("start turn 1")
            await asyncio.wait_for(hold_started.wait(), timeout=2.0)

            # Hot-add prov/smart to profile's allowed models mid-turn!
            await srv.update_surface(profiles=[p_v2])

            # Mid-turn steer requesting prov/smart MUST fail synchronously at directive submission!
            with pytest.raises(ServiceError) as ei:
                await sess.directive("steer", [{"type": "model", "model": "prov/smart"}])
            assert ei.value.status == 400
            assert ei.value.code == "model-not-allowed"

            # Same for mid-turn interrupt!
            with pytest.raises(ServiceError) as ei2:
                await sess.directive("interrupt", [{"type": "model", "model": "prov/smart"}])
            assert ei2.value.status == 400
            assert ei2.value.code == "model-not-allowed"

            # followUp targets NEXT turn -> validated against live surface -> accepted cleanly!
            await sess.directive(
                "followUp",
                [{"type": "model", "model": "prov/smart"}, {"type": "message", "content": "turn 2"}],
            )

            hold_release.set()
            await sess.when_idle()

            # Turn 1 completed cleanly without crash on prov/fast, and Turn 2 ran on prov/smart!
            turns = sess.conversations.foreground().turns()
            assert len(turns) == 2
            assert turns[0]["status"] == "completed"
            assert turns[1]["status"] == "completed"
            assert proto.requests[1]["payload"]["model"] == "fast"
            assert proto.requests[2]["payload"]["model"] == "smart"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_r1_p1_3_tool_changes_exact_separator_boundary_truncation():
    """P1-3: When remaining bytes after Section 1 equals the exact length of Section 2 without the
    leading '\\n' separator, Section 2 MUST still be emitted (truncated within remaining - 1) instead
    of overshooting by 1 byte and being silently dropped.
    """
    # Compute exact remaining bytes after Section 1 when hint_line is False:
    # overhead = len("<tool_changes>\n\n</tool_changes>") == 31, so total budget == 2017.
    # Make Added groups fill 2017 - 60 == 1957 bytes (leaving remaining == 60 for Removed groups).
    # Then construct Removed groups whose full line is EXACTLY 60 bytes:
    # "Removed groups: g_rem_a [mcp], g_rem_b [mcp], g_rem_c [mcp]" -> len == 59, add 1 char -> 60!
    # Under the old bug, budget_here == min(max(48, 60), 60) == 60 -> line len == 60 -> cost == 61 > 60 -> DROPPED!
    # With the fix, avail == 60 - 1 == 59 -> budget_here == 59 -> truncated cleanly to <= 59 bytes -> EMITTED!
    rem_items = ["g_rem_aa", "g_rem_b", "g_rem_c"]
    rem_full = "Removed groups: " + ", ".join(f"{g} [mcp]" for g in rem_items)
    assert len(rem_full.encode("utf-8")) == 60

    # Build Added groups whose exact formatted line length is 2017 - 60 == 1957 bytes.
    # Each entry "g_add_XXX [mcp]" is 15 bytes + ", " (2 bytes) = 17 bytes.
    # Prefix "Added groups: " is 14 bytes.
    # 114 items -> 14 + 114*15 + 113*2 = 14 + 1710 + 226 = 1950 bytes -> pad last item by +7 chars -> 1957 bytes!
    add_groups = [f"g_add_{i:03d}" for i in range(113)] + ["g_add_113_pad799"]
    add_full = "Added groups: " + ", ".join(f"{g} [mcp]" for g in add_groups)
    assert len(add_full.encode("utf-8")) == 1957

    prev = {"standalone": [], "groups": {g: {"kind": "mcp", "tools": [f"t_{g}"]} for g in rem_items}}
    curr = {"standalone": [], "groups": {g: {"kind": "mcp", "tools": [f"t_{g}"]} for g in add_groups}}

    notice = compute_tool_changes_notice(
        prev_announced=prev,
        curr_announced=curr,
        has_search_tools=False,
    )
    assert notice is not None
    xml = notice["content"]
    assert len(xml.encode("utf-8")) <= 2048
    assert "Added groups:" in xml
    assert "Removed groups: g_rem_aa [mcp], ... and 2 more" in xml


def test_r1_p1_4_and_p2_regressions(tmp_path: Path):
    """P1-4 (system tool fingerprint), P2-1 (fold_tool_history_to_text preserves assistant.content),
    P2-3 (cross-session set_overrides reentrancy guard), P2-4 (v4/v6 journal with incomplete tail
    rejected with zero bytes truncated/modified), and P2-5 (custom toolPool TOOL_NAME / reserved checks).
    """
    async def run():
        # P2-1: fold_tool_history_to_text preserves non-empty assistant.content when blocks=[] or reasoning-only
        folded_empty_blocks = fold_tool_history_to_text([
            {
                "role": "assistant",
                "content": "Checking deployment status now.",
                "blocks": [],
                "toolCalls": [{"id": "tc1", "name": "deploy_check", "arguments": '{"env":"prod"}'}],
            },
            {"role": "tool", "callId": "tc1", "content": '{"ok":true}'},
        ])
        a_msg_1 = folded_empty_blocks[0]
        assert "toolCalls" not in a_msg_1
        assert [b["text"] for b in a_msg_1["blocks"]] == [
            "Checking deployment status now.",
            '[tool_call name=deploy_check id=tc1] {"env":"prod"}',
        ]

        folded_reasoning_only = fold_tool_history_to_text([
            {
                "role": "assistant",
                "content": "Running verification.",
                "blocks": [{"type": "reasoning", "text": "Need to inspect logs."}],
                "toolCalls": [{"id": "tc2", "name": "read_logs", "arguments": "{}"}],
            },
        ])
        a_msg_2 = folded_reasoning_only[0]
        # v0.11.1 D8: reasoning blocks are stripped from folded tool-calling assistants so
        # openai-responses never replays orphaned reasoning items, while assistant.content is preserved.
        assert a_msg_2["blocks"] == [
            {"type": "text", "text": "Running verification."},
            {"type": "text", "text": "[tool_call name=read_logs id=tc2] {}"},
        ]

        # Verify Anthropic wire adapter carries the preserved assistant text block (never drops it!)
        anth_wire = anthropic_wire_input(
            {
                "maxOutputTokens": 1000,
                "messages": [{"role": "user", "content": "hi"}, *folded_empty_blocks],
            },
            {"id": "claude-sonnet", "contextTokens": 32_000, "maxOutputTokens": 4_000},
        )
        anth_text_blocks = [
            b["text"]
            for m in anth_wire["messages"]
            if m["role"] == "assistant"
            for b in m["content"]
            if b.get("type") == "text"
        ]
        assert any("Checking deployment status now." in txt for txt in anth_text_blocks)

        # P1-4, P2-3, P2-4, P2-5 live server checks
        t_a = _make_tool("alpha", delivery="deferred")
        p = define_profile(
            id="p",
            instructions="P",
            models={"default": "prov/fast"},
            tools=["alpha"],
            deferred_tools=["alpha"],
            tool_pool={"mode": "dynamic", "groups": ["*"], "discovery": "always"},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "srv",
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_a],
            protocol=MockProtocol([]),
        )
        try:
            sess_a = await srv.create_session(profile_id="p", session_id="sess-a")
            sess_b = await srv.create_session(profile_id="p", session_id="sess-b")

            # P1-4: Every owner="system" item in session.list_tools() includes a 64-hex fingerprint!
            sys_tools = sess_a.list_tools(owner="system")
            assert len(sys_tools) >= 2  # search_tools, read_artifact
            for entry in sys_tools:
                assert entry["owner"] == "system"
                assert isinstance(entry.get("fingerprint"), str)
                assert len(entry["fingerprint"]) == 64

            # P2-3: Cross-session set_overrides inside another session's commit_lock -> 409 reentrant-surface-update!
            async def _cross_reenter() -> None:
                await sess_b.set_overrides({"tools": {"alpha": "disabled"}}, scope="memory")

            inner_err: list[ServiceError] = []

            def _inside_a_lock() -> None:
                # Invoke synchronously? Use a task scheduled while IN_COMMIT_LOCK_SESSIONS holds sess-a!
                coro = _cross_reenter()
                try:
                    coro.send(None)
                except ServiceError as exc:
                    inner_err.append(exc)
                finally:
                    coro.close()

            await sess_a.run_with_commit_lock(_inside_a_lock)
            assert len(inner_err) == 1
            assert inner_err[0].status == 409
            assert inner_err[0].code == "reentrant-surface-update"

            # P2-5: Custom toolPool validates TOOL_NAME and rejects RESERVED_TOOL_NAMES -> 400 invalid-profile!
            for bad_pool in (
                {"mode": "locked", "tools": ["bad name!"]},
                {"mode": "locked", "tools": ["search_tools"]},
                {"mode": "dynamic", "allowedTools": ["tool_changes_notice"]},
                {"mode": "dynamic", "allowedTools": ["bad/name"]},
            ):
                with pytest.raises(ServiceError) as ei:
                    await sess_a.conversations.create(
                        profile_id="p",
                        tool_pool=bad_pool,
                    )
                assert ei.value.status == 400
                assert ei.value.code == "invalid-profile"

            await sess_a.close()
            await sess_b.close()

            # P2-4: Rejected v5/v6/v7/v9 journal with incomplete trailing bytes -> 409 with ZERO bytes modified!
            for bad_ver, sid in ((5, "legacy-v5-tail"), (6, "legacy-v6-tail"), (7, "legacy-v7-tail"), (9, "future-v9-tail")):
                paths = session_paths_of(tmp_path / "srv", srv.storage, sid)
                paths.journal_path.parent.mkdir(parents=True, exist_ok=True)
                line1 = json.dumps({
                    "seq": 1,
                    "changes": [
                        {
                            "id": "session:meta",
                            "value": {
                                "sessionId": sid,
                                "schemaVersion": bad_ver,
                                "rootProfileId": "p",
                                "foregroundConversationId": "main",
                            },
                        },
                    ],
                }) + "\n"
                raw_payload = line1.encode("utf-8") + b'{"seq":2,"changes":[{"id":"conversation:main","value":{"birthTools":'
                paths.journal_path.write_bytes(raw_payload)

                # open_session -> 409, zero bytes truncated, zero index dir written
                with pytest.raises(ServiceError) as ei_open:
                    await srv.open_session(sid)
                assert ei_open.value.status == 409
                assert ei_open.value.code == "session-schema-unsupported"
                assert ei_open.value.details == {"found": bad_ver, "supported": 8}
                assert paths.journal_path.read_bytes() == raw_payload
                assert not paths.index_dir.exists()

                # fork_session -> 409, zero bytes modified
                with pytest.raises(ServiceError) as ei_fork:
                    await srv.fork_session(sid, new_session_id=f"{sid}-fork")
                assert ei_fork.value.status == 409
                assert ei_fork.value.code == "session-schema-unsupported"
                assert paths.journal_path.read_bytes() == raw_payload

                # unopened delete_session -> 409, zero bytes modified, journal still intact
                with pytest.raises(ServiceError) as ei_del:
                    await srv.delete_session(sid)
                assert ei_del.value.status == 409
                assert ei_del.value.code == "session-schema-unsupported"
                assert paths.journal_path.read_bytes() == raw_payload
        finally:
            await srv.close()

    asyncio.run(run())
