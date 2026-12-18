"""v0.18.0 comprehensive adversarial tests covering all 5 pillars:

0. Version (`0.18.0`), zero runtime deps, schema v6 / implementationHash zero-drift, INDEX_VERSION = 8.
1. Model / effort full lifecycle, birth binding, safe-boundary switching, conversations.configure(),
   conversation_configure built-in tool, Profile.delegation.allowConfigure, 18th WatchEvent conversation_binding,
   wait_for_round & conversation_observe(wait=True) pure-config non-interruption.
2. Cross-protocol & same-key gateway hot-switch hardening: modelBindingHash, is_same_origin_model,
   build_protocol_tool_id_map, sanitize_wire_tool_arguments, Chat/Anthropic empty-assistant skip, route_handoff.
3. 1M compaction recovery loop & O(1) upward input-token calibration: Profile.context.compaction.{maxOutputTokens, effort},
   manual compact() full overrides & pre-validation, 4096 removal & effort decoupling, is_context_overflow prose-free
   classifier, single BlockingCompact retry on upstream context-overflow, pre-send 400 context-overflow,
   compaction_settled closed status/reason/stopReason, O(1) branch-visible upward calibration & reset semantics.
4. update_surface narrowing to active branch + queued directives + pending spawns, and rewind() gate.
"""

from __future__ import annotations

import asyncio
import json
import shutil
import tomllib
from pathlib import Path
from typing import Any

import pytest

import solaris_agent
from solaris_agent import (
    RESERVED_TOOL_NAMES,
    SESSION_SCHEMA_VERSION,
    ModelError,
    ServiceError,
    SpawnResolution,
    create_agent_server,
    define_profile,
    define_tool,
)
from solaris_agent.definitions.provider import model_binding_hash
from solaris_agent.llm.anthropic_messages import _wire_input as anthropic_wire_input
from solaris_agent.llm.chat_completions import _wire_input as chat_wire_input
from solaris_agent.llm.estimate import estimate_input_tokens
from solaris_agent.llm.openai_responses import _wire_input as responses_wire_input
from solaris_agent.llm.projection import (
    build_protocol_tool_id_map,
    is_same_origin_model,
    sanitize_wire_tool_arguments,
)
from solaris_agent.llm.wire import (
    _from_error_object,
    _non_2xx_error,
    _stream_error,
)
from solaris_agent.records.conversation import (
    load_pending_directives,
    pending_directive_change,
)
from solaris_agent.records.attempt import request_key
from solaris_agent.runtime.context.selection import (
    default_compaction_max_output_tokens,
    resolve_input_token_calibration_ratio,
)
from solaris_agent.storage.journal_index import INDEX_VERSION
from solaris_agent.surface.implementation import compute_session_implementation_hash
from solaris_agent.surface.snapshot import build_surface_snapshot
from solaris_agent.util.time import now

from .helpers import MockProtocol


def _rich_provider(
    *,
    provider_id: str = "prov",
    ptype: str = "chat-completions",
    base_url: str = "https://api.example.invalid/v1",
    wire_fast: str | None = None,
) -> dict[str, Any]:
    fast_entry: dict[str, Any] = {
        "id": "fast",
        "contextTokens": 32_000,
        "maxOutputTokens": 16_000,
        "reasoningEfforts": ["low", "medium", "high"],
    }
    if wire_fast is not None:
        fast_entry["wireModelId"] = wire_fast
    return {
        "id": provider_id,
        "type": ptype,
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "prov-key"},
        "models": [
            fast_entry,
            {
                "id": "no-effort",
                "contextTokens": 32_000,
                "maxOutputTokens": 4_096,
            },
            {
                "id": "low-only",
                "contextTokens": 32_000,
                "maxOutputTokens": 8_192,
                "reasoningEfforts": ["low"],
            },
            {
                "id": "mega-1m",
                "contextTokens": 1_000_000,
                "maxOutputTokens": 65_536,
                "reasoningEfforts": ["low", "medium", "high"],
            },
            {
                "id": "small-8k",
                "contextTokens": 8_000,
                "maxOutputTokens": 4_000,
            },
        ],
    }


def _sys_text(req: dict[str, Any]) -> str:
    msgs = req["payload"]["messages"]
    if msgs and msgs[0].get("role") == "system":
        return str(msgs[0].get("content", ""))
    return ""


# ==============================================================================
# Pillar 0: Version, Zero Deps, INDEX_VERSION=8, Zero implementationHash v6 Drift
# ==============================================================================


def test_p0_version_index_zero_deps_and_zero_v6_hash_drift() -> None:
    assert solaris_agent.__version__ == "2.0.1"
    assert SESSION_SCHEMA_VERSION == 8
    assert INDEX_VERSION == 10
    assert "conversation_configure" in RESERVED_TOOL_NAMES
    assert "conversation_delegate" in RESERVED_TOOL_NAMES
    assert "route_handoff" in RESERVED_TOOL_NAMES

    pyproject_path = Path(__file__).resolve().parents[1] / "pyproject.toml"
    pyproject = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    assert pyproject["project"]["version"] == "2.0.1"
    assert pyproject["project"]["dependencies"] == []

    # Reserved tool names cannot be shadowed by host tools
    for reserved in ("conversation_configure", "route_handoff"):
        with pytest.raises(ServiceError) as exc:
            define_tool(
                name=reserved,
                description="shadow",
                parameters={"type": "object"},
                execute=lambda _a, _c: None,
            )
        assert exc.value.code == "reserved-tool-name" and exc.value.status == 400

    # Zero implementationHash v6 drift: adding delegation.allowConfigure and context.compaction.{maxOutputTokens, effort}
    # MUST NOT change implementationHash!
    prov = _rich_provider()
    base_profile = define_profile(
        id="agent",
        instructions="base",
        models={"default": "prov/fast", "allowed": ["prov/fast", "prov/no-effort"]},
        delegation={"allowedProfiles": ["agent"], "maxDepth": 2, "maxOpenChildren": 4},
        context={"compaction": {}},
    )
    extended_profile = define_profile(
        id="agent",
        instructions="base",
        models={"default": "prov/fast", "allowed": ["prov/fast", "prov/no-effort"]},
        delegation={"allowedProfiles": ["agent"], "maxDepth": 2, "maxOpenChildren": 4, "allowConfigure": True},
        context={
            "compaction": {
                "maxOutputTokens": 12_000,
                "effort": "low",
            }
        },
    )
    snap_base = build_surface_snapshot(generation=1, providers=[prov], profiles=[base_profile])
    snap_ext = build_surface_snapshot(generation=1, providers=[prov], profiles=[extended_profile])

    h_base = compute_session_implementation_hash(
        root_profile_id="agent",
        profiles=snap_base.profiles,
        providers=snap_base.providers,
        registered_tools=snap_base.core_tools,
        active_models=["prov/fast", "prov/no-effort"],
    )
    h_ext = compute_session_implementation_hash(
        root_profile_id="agent",
        profiles=snap_ext.profiles,
        providers=snap_ext.providers,
        registered_tools=snap_ext.core_tools,
        active_models=["prov/fast", "prov/no-effort"],
    )
    assert h_base == h_ext

    # Explicit default values vs omitted values produce identical canonical surfaceHash (update_surface changed == False)
    explicit_defaults_profile = define_profile(
        id="agent",
        instructions="base",
        models={"default": "prov/fast", "allowed": ["prov/fast", "prov/no-effort"]},
        delegation={"allowedProfiles": ["agent"], "maxDepth": 2, "maxOpenChildren": 4, "allowConfigure": False},
        context={
            "compaction": {
                "backgroundTriggerRatio": 0.75,
                "blockingLimitRatio": 0.95,
                "toolsMode": "inherit",
            }
        },
    )
    snap_explicit_defaults = build_surface_snapshot(
        generation=1, providers=[prov], profiles=[explicit_defaults_profile]
    )
    assert snap_base.canonical_descriptor == snap_explicit_defaults.canonical_descriptor


# ==============================================================================
# Pillar 1A: Profile Validation, Snapshot Fix, & Unified Birth Binding
# ==============================================================================


def test_p1_profile_snapshot_validation_and_max_output_tokens_fix() -> None:
    prov = _rich_provider()

    # 1. Fixed bug: profile.models.maxOutputTokens validates ONLY against profile.models.default,
    #    NOT smaller allowed models (prov/no-effort=4096) or smaller compaction.model (prov/small-8k=4000)!
    ok_profile = define_profile(
        id="main",
        instructions="hi",
        models={
            "default": "prov/mega-1m",
            "allowed": ["prov/mega-1m", "prov/no-effort", "prov/small-8k"],
            "defaultEffort": "high",
            "maxOutputTokens": 32_768,
        },
        context={
            "compaction": {
                "model": "prov/small-8k",
                "maxOutputTokens": 2_000,
            }
        },
    )
    snap = build_surface_snapshot(generation=1, providers=[prov], profiles=[ok_profile])
    assert snap.profiles["main"].models["maxOutputTokens"] == 32_768

    # 2. profile.models.maxOutputTokens > default model's maxOutputTokens -> 400 invalid-profile
    bad_default_max = define_profile(
        id="bad_def",
        instructions="hi",
        models={"default": "prov/no-effort", "maxOutputTokens": 8_000},
    )
    with pytest.raises(ServiceError) as exc:
        build_surface_snapshot(generation=1, providers=[prov], profiles=[bad_default_max])
    assert exc.value.code == "invalid-profile" and exc.value.status == 400

    # 3. compaction.maxOutputTokens > compaction.model maxOutputTokens -> 400 invalid-profile
    bad_comp_max = define_profile(
        id="bad_cmax",
        instructions="hi",
        models={"default": "prov/mega-1m"},
        context={"compaction": {"model": "prov/small-8k", "maxOutputTokens": 5_000}},
    )
    with pytest.raises(ServiceError) as exc:
        build_surface_snapshot(generation=1, providers=[prov], profiles=[bad_comp_max])
    assert exc.value.code == "invalid-profile" and exc.value.status == 400

    # 4. compaction.effort unsupported by compaction.model (or defaultModel) -> 400 invalid-profile
    bad_comp_eff = define_profile(
        id="bad_ceff",
        instructions="hi",
        models={"default": "prov/mega-1m"},
        context={"compaction": {"model": "prov/no-effort", "effort": "low"}},
    )
    with pytest.raises(ServiceError) as exc:
        build_surface_snapshot(generation=1, providers=[prov], profiles=[bad_comp_eff])
    assert exc.value.code == "invalid-profile" and exc.value.status == 400

    # 5. Ratio bounds: blockingLimitRatio == 1.0 rejected (strict 0 < bg < blocking < 1)
    with pytest.raises(ServiceError) as exc:
        define_profile(
            id="bad_ratio",
            instructions="hi",
            models={"default": "prov/fast"},
            context={"compaction": {"backgroundTriggerRatio": 0.75, "blockingLimitRatio": 1.0}},
        )
    assert exc.value.code == "invalid-profile" and exc.value.status == 400

    # 6. Dual-alias rejection & bad types for allowConfigure and compaction.{maxOutputTokens, effort}
    for bad_deleg in (
        {"maxDepth": 1, "maxOpenChildren": 1, "allowConfigure": "yes"},
        {"maxDepth": 1, "maxOpenChildren": 1, "allowConfigure": None},
        {"maxDepth": 1, "maxOpenChildren": 1, "allowConfigure": True, "allow_configure": False},
    ):
        with pytest.raises(ServiceError) as exc:
            define_profile(id="d", instructions="hi", models={"default": "prov/fast"}, delegation=bad_deleg)
        assert exc.value.code == "invalid-profile" and exc.value.status == 400

    for bad_comp in (
        {"maxOutputTokens": None},
        {"maxOutputTokens": 0},
        {"maxOutputTokens": 100, "max_output_tokens": 100},
        {"effort": None},
        {"effort": "ultra"},
    ):
        with pytest.raises(ServiceError) as exc:
            define_profile(
                id="c",
                instructions="hi",
                models={"default": "prov/fast"},
                context={"compaction": bad_comp},
            )
        assert exc.value.code == "invalid-profile" and exc.value.status == 400


def test_p1_unified_birth_binding_auto_degrade_and_strict_errors(tmp_path: Path) -> None:
    async def run() -> None:
        mock = MockProtocol()
        profile = define_profile(
            id="agent",
            instructions="hi",
            models={
                "default": "prov/fast",
                "allowed": ["prov/fast", "prov/no-effort", "prov/low-only"],
                "defaultEffort": "high",
                "maxOutputTokens": 12_000,
            },
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[profile],
            protocol=mock,
        )

        # 1. Birth with non-default model that does NOT support defaultEffort ("high") ->
        #    explicitly writes effort=None and clamps maxOutputTokens to min(12_000, 4_096) = 4_096.
        #    First turn runs cleanly without crashing!
        s1 = await server.create_session(profile_id="agent", model="prov/no-effort")
        try:
            rec = s1.conversations.get("main").record()
            assert rec["activeBinding"]["model"] == "prov/no-effort"
            assert rec["activeBinding"]["effort"] is None
            assert rec["activeBinding"]["maxOutputTokens"] == 4_096
            await s1.submit("hello")
            await s1.when_idle()
            assert len(mock.requests) == 1
            assert mock.requests[0]["payload"]["model"] == "no-effort"
            assert "reasoningEffort" not in mock.requests[0]["payload"]
            assert mock.requests[0]["payload"]["maxOutputTokens"] == 4_096

            # 2. conversations.create with explicit effort=None clears defaultEffort even on supporting model!
            c2 = await s1.conversations.create(
                profile_id="agent",
                model="prov/fast",
                effort=None,
                max_output_tokens=None,
            )
            c2_rec = c2.record()
            assert c2_rec["activeBinding"]["model"] == "prov/fast"
            assert c2_rec["activeBinding"]["effort"] is None
            assert c2_rec["activeBinding"]["maxOutputTokens"] == 12_000

            # 3. Explicit max_output_tokens > entry.maxOutputTokens -> 400 invalid-sampling
            with pytest.raises(ServiceError) as exc:
                await s1.conversations.create(profile_id="agent", model="prov/no-effort", max_output_tokens=5_000)
            assert exc.value.code == "invalid-sampling" and exc.value.status == 400

            # 4. model-not-allowed includes allowedModels; whitespace is NOT trimmed
            with pytest.raises(ServiceError) as exc:
                await s1.conversations.create(profile_id="agent", model=" prov/fast ")
            assert exc.value.code == "model-not-allowed" and exc.value.status == 400
            assert exc.value.details["allowedModels"] == ["prov/fast", "prov/no-effort", "prov/low-only"]

            # 5. effort-not-allowed includes supportedEfforts (including [] for non-reasoning model!)
            with pytest.raises(ServiceError) as exc:
                await s1.conversations.create(profile_id="agent", model="prov/no-effort", effort="low")
            assert exc.value.code == "effort-not-allowed" and exc.value.status == 400
            assert exc.value.details["supportedEfforts"] == []

            with pytest.raises(ServiceError) as exc:
                await s1.conversations.create(profile_id="agent", model="prov/low-only", effort="high")
            assert exc.value.code == "effort-not-allowed" and exc.value.status == 400
            assert exc.value.details["supportedEfforts"] == ["low"]
        finally:
            await s1.close()
            await server.close()

    asyncio.run(run())


# ==============================================================================
# Pillar 1B: conversations.configure(), safe-boundary switching, 18th WatchEvent,
#            active directive dual-surface validation, & wait_for_round semantics
# ==============================================================================


def test_p1_configure_all_states_watch_event_and_dual_surface_guard(tmp_path: Path) -> None:
    async def run() -> None:
        tool_started = asyncio.Event()
        tool_release = asyncio.Event()

        async def slow_tool(_args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            tool_started.set()
            await tool_release.wait()
            return {"done": True}

        t_slow = define_tool(
            name="slow_tool",
            description="slow tool",
            parameters={"type": "object"},
            execute=slow_tool,
        )

        step = {"n": 0}

        def script(_req: dict[str, Any]) -> dict[str, Any]:
            step["n"] += 1
            if step["n"] == 1:
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "c1", "name": "slow_tool", "arguments": "{}"}],
                }
            return {"text": f"reply-{step['n']}", "stop": "stop"}

        mock = MockProtocol(script)
        profile = define_profile(
            id="agent",
            instructions="hi",
            tools=["slow_tool"],
            models={
                "default": "prov/fast",
                "allowed": ["prov/fast", "prov/low-only", "prov/no-effort"],
                "defaultEffort": "high",
                "maxOutputTokens": 12_000,
            },
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[profile],
            registered_tools=[t_slow],
            protocol=mock,
        )

        session = await server.create_session(profile_id="agent")
        stream = session.watch()
        try:
            # Initial snapshot includes model & effort on conversation items
            snap_ev = await asyncio.wait_for(stream.__anext__(), timeout=2.0)
            assert snap_ev["type"] == "snapshot"
            main_snap = next(c for c in snap_ev["conversations"] if c["conversationId"] == "main")
            assert main_snap["model"] == "prov/fast"
            assert main_snap["effort"] == "high"

            main = session.conversations.get("main")

            # 1. Validation rejections on configure()
            for bad_patch in (
                {},
                {"unknownKey": 1},
                {"model": None},
                {"model": ""},
                {"model": " prov/fast "},
                {"effort": 123},
                {"maxOutputTokens": True},
            ):
                with pytest.raises(ServiceError) as exc:
                    await main.configure(bad_patch)
                assert exc.value.status == 400

            # 2. Idle (no queued directives): in-place update + safePoint, emits conversation_binding with ASCII-sorted changedFields
            res_idle = await main.configure(model="prov/no-effort", max_output_tokens=2_048)
            assert res_idle["applied"] == "immediate"
            assert res_idle["model"] == "prov/no-effort"
            assert "effort" not in res_idle
            assert res_idle["maxOutputTokens"] == 2_048
            assert res_idle["conversation"]["lifecycle"] == "idle"
            assert res_idle["conversation"]["activeBinding"]["model"] == "prov/no-effort"
            assert res_idle["conversation"]["activeBinding"]["effort"] is None
            assert res_idle["conversation"]["activeBinding"]["maxOutputTokens"] == 2_048
            ev_binding = None
            for _ in range(5):
                ev = await asyncio.wait_for(stream.__anext__(), timeout=2.0)
                if ev["type"] == "conversation_binding":
                    ev_binding = ev
                    break
            assert ev_binding is not None
            assert ev_binding["conversationId"] == "main"
            assert ev_binding["model"] == "prov/no-effort"
            assert "effort" not in ev_binding  # omitted when None
            assert ev_binding["maxOutputTokens"] == 2_048
            assert ev_binding["changedFields"] == ["effort", "maxOutputTokens", "model"]

            # Reset back to prov/fast before starting active turn
            await main.configure(model="prov/fast", effort="high", max_output_tokens=None)
            ab_reset = main.record()["activeBinding"]
            assert ab_reset["model"] == "prov/fast"
            assert ab_reset["effort"] == "high"
            assert ab_reset["maxOutputTokens"] == 12_000

            # 3. Active turn + running slow_tool:
            #    configure() queues a pure-config steer and MUST NOT interrupt wait_for_round!
            await main.submit("run tool")
            await asyncio.wait_for(tool_started.wait(), timeout=2.0)

            # Hot-remove prov/low-only from live_surface AFTER turn started (pinned_core still has it!)
            # Dual-surface validation MUST reject switching to prov/low-only both on configure() AND directive()!
            narrowed_profile = define_profile(
                id="agent",
                instructions="hi",
                tools=["slow_tool"],
                models={
                    "default": "prov/fast",
                    "allowed": ["prov/fast", "prov/no-effort"],
                    "defaultEffort": "high",
                    "maxOutputTokens": 12_000,
                },
            )
            await server.update_surface(profiles=[narrowed_profile])

            with pytest.raises(ServiceError) as exc:
                await main.configure(model="prov/low-only")
            assert exc.value.code == "model-not-allowed" and exc.value.status == 400

            with pytest.raises(ServiceError) as exc:
                await main.directive("steer", [{"type": "model", "model": "prov/low-only"}])
            assert exc.value.code == "model-not-allowed" and exc.value.status == 400

            # Valid configure() while slow_tool is running queues pure-config steer; slow_tool is NOT interrupted!
            res_active = await main.configure(model="prov/no-effort")
            assert res_active["applied"] == "queued"
            assert res_active["model"] == "prov/no-effort"
            assert "effort" not in res_active
            assert res_active["conversation"]["lifecycle"] == "active"
            await asyncio.sleep(0.08)
            assert len(mock.requests) == 1  # wait_for_round did NOT exit prematurely!

            # Release slow_tool -> round completes naturally -> BoundaryCommit absorbs pure-config steer -> step 2 uses prov/no-effort!
            tool_release.set()
            await session.when_idle()
            assert len(mock.requests) == 2
            assert mock.requests[1]["payload"]["model"] == "no-effort"
            assert "reasoningEffort" not in mock.requests[1]["payload"]
            msgs = main.messages()
            tool_msgs = [m for m in msgs if m["role"] == "tool" and not m.get("synthetic")]
            assert any(json.loads(m["content"]) == {"done": True} for m in tool_msgs)

            # 4. Paused state: configure() updates in-place silently and NEVER wakes the paused conversation!
            tool_started.clear()
            tool_release.clear()
            step["n"] = 0
            child = await session.conversations.create(profile_id="agent", model="prov/fast")
            await child.submit("pause me")
            await asyncio.wait_for(tool_started.wait(), timeout=2.0)
            await child.interrupt()
            tool_release.set()
            await session.when_idle()
            assert child.record()["lifecycle"] == "paused"
            assert child.record()["pauseReason"] == "user_interrupt"
            before_paused_reqs = len(mock.requests)
            res_paused = await child.configure(model="prov/no-effort")
            assert res_paused["applied"] == "immediate"
            assert res_paused["model"] == "prov/no-effort"
            assert "effort" not in res_paused
            assert res_paused["conversation"]["lifecycle"] == "paused"
            assert res_paused["conversation"]["pauseReason"] == "user_interrupt"
            assert res_paused["conversation"]["activeBinding"]["model"] == "prov/no-effort"
            assert res_paused["conversation"]["activeBinding"]["effort"] is None
            await asyncio.sleep(0.05)
            assert len(mock.requests) == before_paused_reqs  # NEVER woke paused conversation!

            # 5. Closed state: configure() raises 409 conversation-closed
            await child.terminate()
            with pytest.raises(ServiceError) as exc:
                await child.configure(model="prov/fast")
            assert exc.value.code == "conversation-closed" and exc.value.status == 409
        finally:
            await stream.aclose()
            await session.close()
            await server.close()

    asyncio.run(run())


def test_p1_idle_pure_config_fold_and_followup_fifo(tmp_path: Path) -> None:
    """Idle with pure-config queued directives folds FIFO staying idle; idle with message followUp appends FIFO and drains."""
    async def run() -> None:
        mock = MockProtocol()
        profile = define_profile(
            id="agent",
            instructions="hi",
            models={
                "default": "prov/fast",
                "allowed": ["prov/fast", "prov/low-only", "prov/no-effort"],
                "defaultEffort": "high",
            },
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[profile],
            protocol=mock,
        )
        session = await server.create_session(profile_id="agent")
        try:
            main = session.conversations.get("main")
            session.commit_changes(
                [
                    pending_directive_change(
                        {
                            "requestId": "pd_pure_1",
                            "conversationId": "main",
                            "control": "followUp",
                            "status": "queued",
                            "behaviors": [{"type": "model", "model": "prov/low-only"}],
                            "createdAt": now(),
                        }
                    )
                ]
            )
            res = await main.configure(effort="low", max_output_tokens=2048)
            assert res["applied"] == "immediate"
            assert res["model"] == "prov/low-only"
            assert res["effort"] == "low"
            assert res["maxOutputTokens"] == 2048
            assert res["conversation"]["lifecycle"] == "idle"
            assert res["conversation"]["activeBinding"]["model"] == "prov/low-only"
            assert res["conversation"]["activeBinding"]["effort"] == "low"
            assert res["conversation"]["activeBinding"]["maxOutputTokens"] == 2048
            assert load_pending_directives(session._journal.records, "main") == []
            assert len(mock.requests) == 0  # NO ghost turn started!

            # Seed a message followUp while idle -> configure() appends pure-config followUp at tail and drains FIFO
            session.commit_changes(
                [
                    pending_directive_change(
                        {
                            "requestId": "pd_msg_1",
                            "conversationId": "main",
                            "control": "followUp",
                            "status": "queued",
                            "behaviors": [{"type": "message", "content": "queued hello"}],
                            "createdAt": now(),
                        }
                    )
                ]
            )
            await main.configure(model="prov/no-effort")
            await session.when_idle()
            # Message ran FIRST under prov/low-only (FIFO!), then tail pure-config applied prov/no-effort at idle!
            assert len(mock.requests) == 1
            assert mock.requests[0]["payload"]["model"] == "low-only"
            assert main.record()["activeBinding"]["model"] == "prov/no-effort"
            assert main.record()["activeBinding"]["effort"] is None
            assert main.record()["lifecycle"] == "idle"
        finally:
            await session.close()
            await server.close()

    asyncio.run(run())


# ==============================================================================
# Pillar 1C: conversation_spawn (effort + resolveSpawn + pending_spawn_models),
#            conversation_observe (model/effort + wait=True wake exclusion),
#            & conversation_configure built-in tool
# ==============================================================================


def test_p1_spawn_observe_and_conversation_configure_builtin(tmp_path: Path) -> None:
    async def run() -> None:
        observed_ctx: list[dict[str, Any]] = []
        spawn_gate = asyncio.Event()
        spawn_release = asyncio.Event()
        child_gate = asyncio.Event()
        child_release = asyncio.Event()

        async def child_block_tool(_args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            child_gate.set()
            await child_release.wait()
            return {"child": "done"}

        t_child_block = define_tool(
            name="child_block",
            description="block child",
            parameters={"type": "object"},
            execute=child_block_tool,
        )

        async def resolve_spawn(ctx: dict[str, Any]) -> SpawnResolution:
            observed_ctx.append(dict(ctx))
            cid_req = ctx.get("childConversationId")
            if cid_req == "c_hold_surface":
                spawn_gate.set()
                await spawn_release.wait()
                return SpawnResolution()
            if cid_req == "c_bad_null":
                return SpawnResolution(model=None)
            if cid_req == "c_override":
                return SpawnResolution(model="prov/low-only", effort="low", max_output_tokens=2048)
            return SpawnResolution()

        parent_step = {"n": 0}
        worker_step = {"n": 0}

        def script(req: dict[str, Any]) -> dict[str, Any]:
            sys_text = _sys_text(req)
            msgs = req["payload"]["messages"]
            if "PARENT_SYS" in sys_text:
                last_u = next((str(m.get("content", "")) for m in reversed(msgs) if m.get("role") == "user"), "")
                if last_u == "spawn hold":
                    has_sp_hold = any(m["role"] == "tool" and m.get("callId") == "sp_hold" for m in msgs)
                    if not has_sp_hold:
                        return {
                            "text": "",
                            "stop": "tools",
                            "toolCalls": [
                                {
                                    "id": "sp_hold",
                                    "name": "conversation_spawn",
                                    "arguments": json.dumps(
                                        {
                                            "profileId": "worker",
                                            "conversationId": "c_hold_surface",
                                            "model": "prov/low-only",
                                            "prompt": "hi",
                                        }
                                    ),
                                }
                            ],
                        }
                    return {"text": "parent hold done", "stop": "stop"}
                parent_step["n"] += 1
                n = parent_step["n"]
                if n == 1:
                    # Verify conversation_configure is mounted right after conversation_spawn in Segment 2
                    tool_names = [t["name"] for t in req["payload"]["tools"]]
                    assert "conversation_spawn" in tool_names
                    assert "conversation_configure" in tool_names
                    assert tool_names.index("conversation_configure") == tool_names.index("conversation_spawn") + 1
                    assert "conversation_configure" in sys_text
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [
                            {
                                "id": "sp1",
                                "name": "conversation_spawn",
                                "arguments": json.dumps(
                                    {
                                        "profileId": "worker",
                                        "conversationId": "c_override",
                                        "model": "prov/fast",
                                        "effort": "high",
                                        "prompt": "do work",
                                    }
                                ),
                            },
                            {
                                "id": "sp_bad_null",
                                "name": "conversation_spawn",
                                "arguments": json.dumps(
                                    {
                                        "profileId": "worker",
                                        "conversationId": "c_bad_null",
                                        "prompt": "x",
                                    }
                                ),
                            },
                        ],
                    }
                if n == 2:
                    for m in reversed(msgs):
                        if m["role"] == "tool" and m.get("callId") == "sp1":
                            data = json.loads(m["content"])
                            assert data["conversationId"] == "c_override"
                            assert data["model"] == "prov/low-only"
                            assert data["effort"] == "low"
                        if m["role"] == "tool" and m.get("callId") == "sp_bad_null":
                            err = json.loads(m["content"])["error"]
                            assert err["code"] == "invalid-spawn-resolution"
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [
                            {
                                "id": "obs1",
                                "name": "conversation_observe",
                                "arguments": json.dumps({"conversationIds": ["c_override"]}),
                            },
                            {
                                "id": "cfg_self",
                                "name": "conversation_configure",
                                "arguments": json.dumps({"targetId": "main", "model": "prov/no-effort"}),
                            },
                            {
                                "id": "cfg_child",
                                "name": "conversation_configure",
                                "arguments": json.dumps(
                                    {
                                        "targetId": "c_override",
                                        "model": "prov/no-effort",
                                        "effort": None,
                                    }
                                ),
                            },
                        ],
                    }
                if n == 3:
                    for m in reversed(msgs):
                        if m["role"] == "tool" and m.get("callId") == "obs1":
                            obs = json.loads(m["content"])
                            assert obs["conversations"][0]["model"] == "prov/low-only"
                            assert obs["conversations"][0]["effort"] == "low"
                        if m["role"] == "tool" and m.get("callId") == "cfg_self":
                            err = json.loads(m["content"])["error"]
                            assert err["code"] == "not-descendant"
                        if m["role"] == "tool" and m.get("callId") == "cfg_child":
                            cfg = json.loads(m["content"])
                            assert cfg["conversationId"] == "c_override"
                            assert cfg["model"] == "prov/no-effort"
                            assert "effort" not in cfg
                            assert cfg["applied"] in ("immediate", "queued")
                    return {"text": "parent done", "stop": "stop"}
                return {"text": "parent done", "stop": "stop"}
            if "OBS_WAIT_PARENT" in sys_text:
                has_obs = any(m["role"] == "tool" and m.get("callId") == "obs_wait" for m in msgs)
                if not has_obs:
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [
                            {
                                "id": "obs_wait",
                                "name": "conversation_observe",
                                "arguments": json.dumps(
                                    {"conversationIds": ["c_wait_child"], "wait": True, "timeoutMs": 5000}
                                ),
                            }
                        ],
                    }
                return {"text": "obs wait done", "stop": "stop"}
            if "WAIT_CHILD_SYS" in sys_text:
                worker_step["n"] += 1
                if worker_step["n"] == 1:
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "cb1", "name": "child_block", "arguments": "{}"}],
                    }
                return {"text": "child finished", "stop": "stop"}
            return {"text": "worker done", "stop": "stop"}

        mock = MockProtocol(script)
        parent_prof = define_profile(
            id="parent",
            instructions="PARENT_SYS",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/no-effort"], "defaultEffort": "high"},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 2, "maxOpenChildren": 4, "allowConfigure": True},
        )
        worker_prof = define_profile(
            id="worker",
            instructions="WORKER_SYS",
            models={
                "default": "prov/fast",
                "allowed": ["prov/fast", "prov/low-only", "prov/no-effort"],
                "defaultEffort": "medium",
            },
            delegation={"allowedProfiles": [], "maxDepth": 0, "maxOpenChildren": 0},
        )
        obs_parent_prof = define_profile(
            id="obs_parent",
            instructions="OBS_WAIT_PARENT",
            tools=["child_block"],
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/no-effort"]},
            delegation={"allowedProfiles": ["wait_child"], "maxDepth": 1, "maxOpenChildren": 2, "allowConfigure": True},
        )
        wait_child_prof = define_profile(
            id="wait_child",
            instructions="WAIT_CHILD_SYS",
            tools=["child_block"],
            models={"default": "prov/fast"},
        )
        no_cfg_prof = define_profile(
            id="parent_nocfg",
            instructions="NOCFG_SYS",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 2, "maxOpenChildren": 2},
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[parent_prof, worker_prof, obs_parent_prof, wait_child_prof, no_cfg_prof],
            registered_tools=[t_child_block],
            resolve_spawn=resolve_spawn,
            protocol=mock,
        )
        session = await server.create_session(profile_id="parent")
        try:
            await session.submit("go")
            await session.when_idle()
            ctx_override = next(c for c in observed_ctx if c.get("childConversationId") == "c_override")
            assert ctx_override["parentModel"] == "prov/fast"
            assert ctx_override["parentEffort"] == "high"
            assert ctx_override["requestedModel"] == "prov/fast"
            assert ctx_override["requestedEffort"] == "high"

            child_rec = session.conversations.get("c_override").record()
            assert child_rec["activeBinding"]["model"] == "prov/no-effort"
            assert child_rec["activeBinding"]["effort"] is None

            # Closed target returns 409 target-closed with {conversationId, retention, canAsk: True, closedAt?}
            await session.conversations.terminate("c_override")
            with pytest.raises(ServiceError) as exc:
                await session.configure_descendant(
                    "main",
                    {"targetId": "c_override", "model": "prov/fast"},
                )
            assert exc.value.code == "target-closed" and exc.value.status == 409
            assert exc.value.details["conversationId"] == "c_override"
            assert exc.value.details["canAsk"] is True
            assert "retention" in exc.value.details

            # Default allowConfigure=False hides conversation_configure tool
            c_nocfg = await session.conversations.create(profile_id="parent_nocfg")
            tool_names_nocfg = [t["name"] for t in c_nocfg.list_tools()]
            assert "conversation_spawn" in tool_names_nocfg
            assert "conversation_configure" not in tool_names_nocfg

            # conversation_observe(wait=True) MUST NOT wake on pure-config configure() / pure-config steer!
            obs_p = await session.conversations.create(profile_id="obs_parent", conversation_id="p_obs")
            c_wait = await session.conversations.create(
                profile_id="wait_child",
                parent_id="p_obs",
                conversation_id="c_wait_child",
            )
            await c_wait.submit("block")
            await asyncio.wait_for(child_gate.wait(), timeout=2.0)
            await obs_p.submit("wait for child")
            await asyncio.sleep(0.06)
            # Send pure-config configure() to p_obs while it is suspended in conversation_observe(wait=True)
            await obs_p.configure(model="prov/no-effort")
            await asyncio.sleep(0.08)
            # p_obs MUST still be active (waiting on child), NOT woken with external_boundary!
            assert obs_p.record()["lifecycle"] == "active"
            child_release.set()
            await session.when_idle()
            # Verify obs_wait woke with target_settled (not external_boundary) and p_obs switched model at boundary!
            obs_msgs = obs_p.messages()
            obs_receipt = next(m for m in obs_msgs if m["role"] == "tool" and m.get("callId") == "obs_wait")
            assert json.loads(obs_receipt["content"])["status"] == "target_settled"
            assert obs_p.record()["activeBinding"]["model"] == "prov/no-effort"

            # Phase 1 pending_spawn_models protects model from concurrent update_surface during async resolveSpawn!
            await session.conversations.get("main").submit("spawn hold")
            await asyncio.wait_for(spawn_gate.wait(), timeout=2.0)
            shrunk_prov = _rich_provider()
            shrunk_prov["models"] = [m for m in shrunk_prov["models"] if m["id"] != "low-only"]
            shrunk_worker = define_profile(
                id="worker",
                instructions="WORKER_SYS",
                models={"default": "prov/fast", "allowed": ["prov/fast", "prov/no-effort"]},
                delegation={"allowedProfiles": [], "maxDepth": 0, "maxOpenChildren": 0},
            )
            with pytest.raises(ServiceError) as exc:
                await server.update_surface(
                    providers=[shrunk_prov],
                    profiles=[parent_prof, shrunk_worker, obs_parent_prof, wait_child_prof, no_cfg_prof],
                )
            assert exc.value.code == "model-in-use" and exc.value.status == 409
            spawn_release.set()
            await session.when_idle()
        finally:
            await session.close()
            await server.close()

    asyncio.run(run())


# ==============================================================================
# Pillar 2: Cross-Protocol & Same-Key Gateway Hot-Switch Hardening
# ==============================================================================


def test_p2_wire_projection_same_origin_tool_ids_and_arg_sanitization() -> None:
    # 1. is_same_origin_model: strict modelKey + modelBindingHash match
    msg_a = {"role": "assistant", "model": "prov/fast", "modelBindingHash": "hash-A"}
    assert is_same_origin_model(msg_a, "prov/fast", "hash-A") is True
    assert is_same_origin_model(msg_a, "prov/fast", "hash-B") is False
    assert is_same_origin_model(msg_a, "prov/other", "hash-A") is False
    assert is_same_origin_model({"role": "assistant", "model": "prov/fast"}, "prov/fast", "hash-A") is True
    assert is_same_origin_model({"role": "assistant"}, "prov/fast", "hash-A") is False

    # 2. build_protocol_tool_id_map: ignores role="event" messages, fast path returns {}, slow path tc_<sha256_24>
    legal_msgs = [
        {
            "role": "event",
            "event": "conversation_inbox_delivery",
            "content": "x",
        },
        {
            "role": "assistant",
            "toolCalls": [{"id": "call_abc_123", "name": "echo", "arguments": "{}"}],
        },
        {"role": "tool", "callId": "call_abc_123", "content": "ok"},
    ]
    assert build_protocol_tool_id_map(legal_msgs, "anthropic-messages") == {}
    assert build_protocol_tool_id_map(legal_msgs, "chat-completions") == {}
    assert build_protocol_tool_id_map(legal_msgs, "openai-responses") == {}

    illegal_id_anth = "call|bad:chars/here"
    illegal_id_chat = "x" * 50  # > 40 chars
    illegal_id_resp = "y" * 70  # > 64 chars
    msgs_illegal = [
        {
            "role": "assistant",
            "toolCalls": [
                {"id": illegal_id_anth, "name": "t1", "arguments": "{}"},
                {"id": illegal_id_chat, "name": "t2", "arguments": "{}"},
                {"id": illegal_id_resp, "name": "t3", "arguments": "{}"},
            ],
        },
        {"role": "tool", "callId": illegal_id_anth, "content": "r1"},
        {"role": "tool", "callId": illegal_id_chat, "content": "r2"},
        {"role": "tool", "callId": illegal_id_resp, "content": "r3"},
    ]
    m_anth = build_protocol_tool_id_map(msgs_illegal, "anthropic-messages")
    assert illegal_id_anth in m_anth and m_anth[illegal_id_anth].startswith("tc_") and len(m_anth[illegal_id_anth]) == 27
    m_chat = build_protocol_tool_id_map(msgs_illegal, "chat-completions")
    assert illegal_id_chat in m_chat and len(m_chat[illegal_id_chat]) <= 40
    m_resp = build_protocol_tool_id_map(msgs_illegal, "openai-responses")
    assert illegal_id_resp in m_resp and len(m_resp[illegal_id_resp]) <= 64

    # 3. sanitize_wire_tool_arguments: preserves valid JSON object verbatim, wraps non-object & malformed/NaN
    verbatim = '{ "b": 1,  "a": [2, 3] }'
    assert sanitize_wire_tool_arguments(verbatim) == verbatim
    assert sanitize_wire_tool_arguments("   ") == "{}"
    assert json.loads(sanitize_wire_tool_arguments("[1, 2]")) == {"_value": [1, 2]}
    assert json.loads(sanitize_wire_tool_arguments("42")) == {"_value": 42}
    raw_bad = '{"truncated": ' + ("🔥" * 3000)
    sanitized_bad = sanitize_wire_tool_arguments(raw_bad)
    parsed_bad = json.loads(sanitized_bad)
    assert "_raw" in parsed_bad
    assert len(parsed_bad["_raw"].encode("utf-8")) <= 8192
    assert json.loads(sanitize_wire_tool_arguments('{"x": NaN}')) == {"_raw": '{"x": NaN}'}

    # 4. All 3 protocols apply same-origin stripping, empty-assistant skip, tool id remapping, and arg sanitization
    cross_msgs = [
        {"role": "user", "content": "hi"},
        # Pure reasoning step from DIFFERENT binding hash -> stripped -> empty assistant skipped!
        {
            "role": "assistant",
            "model": "prov/fast",
            "modelBindingHash": "old-hash",
            "content": "",
            "blocks": [
                {"type": "reasoning", "text": "secret thought", "signature": "sig1", "encryptedContent": "enc1"}
            ],
        },
        # Tool call with illegal ID + malformed args
        {
            "role": "assistant",
            "model": "prov/fast",
            "modelBindingHash": "new-hash",
            "content": "",
            "blocks": [{"type": "reasoning", "text": "keep me", "signature": "sig2"}],
            "toolCalls": [{"id": illegal_id_anth, "name": "echo", "arguments": '{"broken'}],
        },
        {"role": "tool", "callId": illegal_id_anth, "content": "tool-out"},
    ]

    # Chat Completions
    chat_wire = chat_wire_input(
        {"messages": cross_msgs, "activeModelKey": "prov/fast", "activeModelBindingHash": "new-hash"}
    )
    chat_assistants = [m for m in chat_wire["messages"] if m["role"] == "assistant"]
    assert len(chat_assistants) == 1  # Empty stripped assistant skipped!
    assert chat_assistants[0].get("reasoning_content") == "keep me"
    assert json.loads(chat_assistants[0]["tool_calls"][0]["function"]["arguments"]) == {"_raw": '{"broken'}

    # Anthropic Messages
    anth_body = anthropic_wire_input(
        {
            "maxOutputTokens": 1024,
            "messages": cross_msgs,
            "activeModelKey": "prov/fast",
            "activeModelBindingHash": "new-hash",
        }
    )
    anth_wire = anth_body["messages"]
    anth_assistants = [m for m in anth_wire if m["role"] == "assistant"]
    assert len(anth_assistants) == 1  # Empty stripped assistant skipped (NOT fabricated " ")!
    tu_block = next(b for b in anth_assistants[0]["content"] if b["type"] == "tool_use")
    assert tu_block["id"] == m_anth[illegal_id_anth]
    assert tu_block["input"] == {"_raw": '{"broken'}
    tr_user = [m for m in anth_wire if m["role"] == "user"][-1]
    tr_block = next(b for b in tr_user["content"] if b["type"] == "tool_result")
    assert tr_block["tool_use_id"] == m_anth[illegal_id_anth]

    # OpenAI Responses
    resp_body = responses_wire_input(
        {"messages": cross_msgs, "activeModelKey": "prov/fast", "activeModelBindingHash": "new-hash"}
    )
    resp_wire = resp_body["input"] if isinstance(resp_body, dict) else resp_body
    fc_item = next(i for i in resp_wire if i.get("type") == "function_call")
    assert json.loads(fc_item["arguments"]) == {"_raw": '{"broken'}
    assert not any(i.get("type") == "reasoning" and i.get("encrypted_content") == "enc1" for i in resp_wire)

    # estimate_input_tokens preserves same-origin reasoning_content when activeModelKey matches
    reasoning_msg = {
        "role": "assistant",
        "model": "prov/fast",
        "modelBindingHash": "h1",
        "content": "a",
        "blocks": [{"type": "reasoning", "text": "R" * 600}],
    }
    est_same = estimate_input_tokens(
        {"messages": [reasoning_msg], "activeModelKey": "prov/fast", "activeModelBindingHash": "h1"}
    )
    est_diff = estimate_input_tokens(
        {"messages": [reasoning_msg], "activeModelKey": "prov/fast", "activeModelBindingHash": "h2"}
    )
    assert est_same > est_diff + 150


def test_p2_route_handoff_on_mid_turn_route_switch_and_not_on_effort_only(tmp_path: Path) -> None:
    async def run() -> None:
        tool_started = asyncio.Event()
        tool_release = asyncio.Event()

        async def gate_tool(_args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            tool_started.set()
            await tool_release.wait()
            return {"ok": True}

        t_gate = define_tool(name="gate_tool", description="gate", parameters={"type": "object"}, execute=gate_tool)
        calls = {"n": 0}

        def script(_req: dict[str, Any]) -> dict[str, Any]:
            calls["n"] += 1
            if calls["n"] == 1:
                return {
                    "text": "",
                    "blocks": [{"type": "reasoning", "text": "step1 thought"}],
                    "stop": "tools",
                    "toolCalls": [{"id": "tc1", "name": "gate_tool", "arguments": "{}"}],
                }
            return {"text": "finished after handoff", "stop": "stop"}

        mock = MockProtocol(script)
        profile = define_profile(
            id="agent",
            instructions="hi",
            tools=["gate_tool"],
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/no-effort"], "defaultEffort": "high"},
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[profile],
            registered_tools=[t_gate],
            protocol=mock,
        )
        session = await server.create_session(profile_id="agent")
        try:
            main = session.conversations.get("main")
            await main.submit("start")
            await asyncio.wait_for(tool_started.wait(), timeout=2.0)

            # Switch actual route mid-turn via configure() -> pure-config steer -> BoundaryCommit appends ONE route_handoff!
            await main.configure(model="prov/no-effort")
            tool_release.set()
            await session.when_idle()

            assert len(mock.requests) == 2
            assert mock.requests[0]["payload"]["activeModelKey"] == "prov/fast"
            assert mock.requests[1]["payload"]["activeModelKey"] == "prov/no-effort"
            assert mock.requests[0]["payload"]["activeModelBindingHash"] != mock.requests[1]["payload"]["activeModelBindingHash"]

            msgs = main.messages()
            real_assistants = [m for m in msgs if m["role"] == "assistant" and not m.get("synthetic")]
            assert len(real_assistants) == 2
            assert real_assistants[0].get("modelBindingHash") == mock.requests[0]["payload"]["activeModelBindingHash"]
            assert real_assistants[1].get("modelBindingHash") == mock.requests[1]["payload"]["activeModelBindingHash"]

            # Exactly ONE route_handoff runtime event between tool result and step 2 assistant!
            def _is_route_handoff(m: dict[str, Any]) -> bool:
                return m.get("role") == "event" and m.get("event") == "route_handoff"

            handoffs = [m for m in msgs if _is_route_handoff(m)]
            assert len(handoffs) == 1
            assert handoffs[0]["meta"]["fromModel"] == "prov/fast"
            assert handoffs[0]["meta"]["toModel"] == "prov/no-effort"
            assert "Model route changed" in handoffs[0]["content"]

            # Effort-only switch mid-turn MUST NOT append route_handoff!
            tool_started.clear()
            tool_release.clear()
            calls["n"] = 0
            await main.configure(model="prov/fast", effort="high")
            await main.submit("second")
            await asyncio.wait_for(tool_started.wait(), timeout=2.0)
            await main.configure(effort="low")
            tool_release.set()
            await session.when_idle()

            msgs2 = main.messages()
            handoffs2 = [m for m in msgs2 if _is_route_handoff(m)]
            assert len(handoffs2) == 1  # Still only the first route_handoff!
        finally:
            await session.close()
            await server.close()

    asyncio.run(run())


# ==============================================================================
# Pillar 3: 1M Compaction Recovery Loop, is_context_overflow, & O(1) Calibration
# ==============================================================================


def test_p3_default_compaction_budget_and_is_context_overflow_prose_free() -> None:
    # 1. Default compaction output budget removes 4096 hard lock
    assert default_compaction_max_output_tokens({"contextTokens": 1_000_000, "maxOutputTokens": 65_536}) == 32_768
    assert default_compaction_max_output_tokens({"contextTokens": 128_000, "maxOutputTokens": 16_384}) == 16_384
    assert default_compaction_max_output_tokens({"contextTokens": 8_000, "maxOutputTokens": 4_000}) == 2_000
    assert default_compaction_max_output_tokens({"contextTokens": 2_000, "maxOutputTokens": 500}) == 500

    # 2. wire.py context-overflow classification + bounded upstream details
    e1 = _non_2xx_error(
        400,
        {
            "type": "invalid_request_error",
            "message": "prompt is too long: 210000 tokens > 200000 maximum",
        },
        None,
        0.0,
        None,
    )
    assert e1.code == "context-overflow" and e1.retryable is False
    assert e1.details == {
        "status": 400,
        "upstream": {
            "type": "invalid_request_error",
            "message": "prompt is too long: 210000 tokens > 200000 maximum",
        },
    }

    # HTTP 413 plain text "Request too large" -> context-overflow with bounded plain-text upstream.message
    e2 = _non_2xx_error(413, None, None, 0.0, None, raw_text="Request too large: payload 25MB")
    assert e2.code == "context-overflow" and e2.retryable is False
    assert e2.details == {"status": 413, "upstream": {"message": "Request too large: payload 25MB"}}

    # 2xx non-SSE error object with overflow message -> context-overflow with bounded upstream
    e3 = _from_error_object(
        200,
        {"type": "invalid_request_error", "message": "This model's maximum context length is 128000 tokens"},
        0.0,
        120,
    )
    assert e3.code == "context-overflow" and e3.retryable is False
    assert e3.details == {
        "upstream": {
            "type": "invalid_request_error",
            "message": "This model's maximum context length is 128000 tokens",
        },
    }

    # SSE stream error frame with " tokens >" + "limit" -> context-overflow with bounded upstream
    e4 = _stream_error({"type": "bad_request", "message": "input 150000 tokens > 128000 limit"}, 0.0, 90)
    assert e4.code == "context-overflow" and e4.retryable is False
    assert e4.details == {
        "upstream": {
            "type": "bad_request",
            "message": "input 150000 tokens > 128000 limit",
        },
    }

    # Exclusion guards: rate-limit / TPM / max_tokens MUST NOT be misclassified as context-overflow!
    e_tpm = _non_2xx_error(
        400,
        {"type": "invalid_request_error", "message": "Too many tokens per minute (TPM limit)"},
        None,
        0.0,
        None,
    )
    assert e_tpm.code != "context-overflow"

    e_maxtok = _non_2xx_error(
        400,
        {"type": "invalid_request_error", "message": "max_tokens too many tokens requested"},
        None,
        0.0,
        None,
    )
    assert e_maxtok.code != "context-overflow"

    e_rl = _non_2xx_error(
        429,
        {"code": "rate_limit_exceeded", "message": "request too large"},
        "rate_limit_exceeded",
        0.0,
        None,
    )
    assert e_rl.code == "rate-limit"


def test_p3_manual_compact_prevalidation_effort_decoupling_and_settled_status(tmp_path: Path) -> None:
    async def run() -> None:
        seen_compaction_reqs: list[dict[str, Any]] = []
        comp_behavior = {"mode": "ok"}

        def script(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            last_user = next((str(m.get("content", "")) for m in reversed(msgs) if m.get("role") == "user"), "")
            if "<context_units>" in last_user:
                seen_compaction_reqs.append(req)
                if comp_behavior["mode"] == "stop-length":
                    return {"text": '{"spans": [{"action": "compact"', "stop": "length"}
                if comp_behavior["mode"] == "bad-plan":
                    return {
                        "text": json.dumps(
                            {
                                "spans": [
                                    {"action": "compact", "startUnitId": "u999", "endUnitId": "u999", "summary": "bad", "preservedRefs": None}
                                ]
                            }
                        ),
                        "stop": "stop",
                    }
                return {
                    "text": json.dumps(
                        {
                            "spans": [
                                {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "brief", "preservedRefs": None}
                            ]
                        }
                    ),
                    "stop": "stop",
                }
            return {"text": "A" * 600, "stop": "stop"}

        mock = MockProtocol(script)
        profile = define_profile(
            id="agent",
            instructions="hi",
            models={
                "default": "prov/fast",
                "allowed": ["prov/fast", "prov/no-effort"],
                "defaultEffort": "high",
            },
            context={
                "compaction": {
                    "maxOutputTokens": 10_000,
                    "effort": "low",
                }
            },
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[profile],
            protocol=mock,
        )
        session = await server.create_session(profile_id="agent")
        stream = session.watch()
        try:
            await asyncio.wait_for(stream.__anext__(), timeout=2.0)  # snapshot
            main = session.conversations.get("main")

            # 1. Invalid compact() args rejected BEFORE emitting compaction_started!
            with pytest.raises(ServiceError) as exc:
                await main.compact(max_output_tokens=999_999)
            assert exc.value.code == "invalid-sampling" and exc.value.status == 400

            with pytest.raises(ServiceError) as exc:
                await main.compact(model="prov/no-effort", effort="high")
            assert exc.value.code == "effort-not-allowed" and exc.value.status == 400
            assert exc.value.details["supportedEfforts"] == []

            with pytest.raises(ServiceError) as exc:
                await main.compact(tools_mode="bogus")
            assert exc.value.code == "invalid-arguments" and exc.value.status == 400

            # 2. Empty conversation -> len(units) == 0 -> noop / no-units
            noop_res = await main.compact()
            assert noop_res is None
            ev1 = await asyncio.wait_for(stream.__anext__(), timeout=2.0)
            ev2 = await asyncio.wait_for(stream.__anext__(), timeout=2.0)
            assert ev1["type"] == "compaction_started"
            assert ev2["type"] == "compaction_settled"
            assert ev2["status"] == "noop" and ev2["reason"] == "no-units"

            # Generate a single large unit (len(units) == 1) so single-unit compaction works!
            await main.submit("U" * 800)
            await session.when_idle()

            async def _drain_until_settled() -> dict[str, Any]:
                while True:
                    ev = await asyncio.wait_for(stream.__anext__(), timeout=2.0)
                    if ev["type"] == "compaction_settled":
                        return ev

            # 3. stop == "length" truncated output -> raises invalid-output AND emits status="failed", reason="stop-length", stopReason="length"
            comp_behavior["mode"] = "stop-length"
            with pytest.raises(ServiceError) as exc_len:
                await main.compact()
            assert exc_len.value.code == "invalid-output"
            settled_len = await _drain_until_settled()
            assert settled_len["status"] == "failed"
            assert settled_len["reason"] == "stop-length"
            assert settled_len["stopReason"] == "length"
            assert seen_compaction_reqs[-1]["payload"].get("reasoningEffort") == "low"
            assert seen_compaction_reqs[-1]["payload"]["maxOutputTokens"] == 10_000

            # 4. Invalid compaction plan -> status="failed" (NEVER "noop"!)
            comp_behavior["mode"] = "bad-plan"
            res_bad = await main.compact()
            assert res_bad is None
            settled_bad = await _drain_until_settled()
            assert settled_bad["status"] == "failed"
            assert settled_bad["reason"] == "unknown-unit-id"

            # 5. Profile compaction.effort auto-degrades to None when active model switches to prov/no-effort
            comp_behavior["mode"] = "ok"
            await main.configure(model="prov/no-effort")
            res_ok = await main.compact(focus="keep facts", prompt="custom prompt", max_output_tokens=2_048)
            assert res_ok is not None
            settled_ok = await _drain_until_settled()
            assert settled_ok["status"] == "committed"
            assert "reasoningEffort" not in seen_compaction_reqs[-1]["payload"]
            assert seen_compaction_reqs[-1]["payload"]["maxOutputTokens"] == 2_048
            last_comp_user = next(
                str(m.get("content", ""))
                for m in reversed(seen_compaction_reqs[-1]["payload"]["messages"])
                if m.get("role") == "user"
            )
            assert "custom prompt" in last_comp_user and "keep facts" in last_comp_user
        finally:
            await stream.aclose()
            await session.close()
            await server.close()

    asyncio.run(run())


def test_p3_upstream_context_overflow_single_blocking_compact_retry_and_presend_guard(tmp_path: Path) -> None:
    """Upstream ModelError('context-overflow') triggers ONE BlockingCompact + fresh request retry without double-charging maxTurnSteps; post-compact still > availableInputTokens rejects 400 context-overflow."""
    async def run() -> None:
        main_calls = {"n": 0}
        comp_calls = {"n": 0}
        comp_cannot_shrink = {"flag": False}

        def script(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            last_user = next((str(m.get("content", "")) for m in reversed(msgs) if m.get("role") == "user"), "")
            if "<context_units>" in last_user:
                comp_calls["n"] += 1
                import re as _re
                uids = _re.findall(r"^- ([uc]_\d+)\b", last_user, flags=_re.MULTILINE)
                if comp_cannot_shrink["flag"]:
                    # Return keep-all so compaction produces no net reduction and message stays > availableInputTokens
                    return {
                        "text": json.dumps(
                            {
                                "spans": [
                                    {"action": "keep", "startUnitId": uids[0], "endUnitId": uids[-1], "summary": None, "preservedRefs": None}
                                ]
                            }
                        ),
                        "stop": "stop",
                    }
                return {
                    "text": json.dumps(
                        {
                            "spans": [
                                {
                                    "action": "compact",
                                    "startUnitId": uids[0],
                                    "endUnitId": uids[-1],
                                    "summary": "compact-summary",
                                    "preservedRefs": None,
                                }
                            ]
                        }
                    ),
                    "stop": "stop",
                }
            main_calls["n"] += 1
            if main_calls["n"] == 1:
                return {"text": "A" * 1200, "stop": "stop"}
            if main_calls["n"] == 2:
                raise ModelError("context-overflow", retryable=False, details={"httpStatus": 400})
            return {"text": "recovered after compact", "stop": "stop"}

        mock = MockProtocol(script)
        profile = define_profile(
            id="agent",
            instructions="hi",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/small-8k"]},
            limits={"maxTurnSteps": 1, "maxTurnModelCalls": 4},
            context={"compaction": {}},
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[profile],
            protocol=mock,
        )
        session = await server.create_session(profile_id="agent")
        try:
            main = session.conversations.get("main")
            await main.submit("U" * 1200)
            await session.when_idle()

            await main.submit("trigger overflow")
            await session.when_idle()

            assert comp_calls["n"] == 1
            assert main_calls["n"] == 3
            resp = main.response()
            assert resp is not None and resp["output"] == "recovered after compact"

            turns = main.turns()
            t2 = turns[-1]
            assert t2["status"] == "completed"
            t2_attempts = sorted(
                (
                    v
                    for k, v in session._journal.records.items()
                    if k.startswith("attempt:") and isinstance(v, dict) and v.get("turnId") == t2["turnId"]
                ),
                key=lambda a: (a.get("createdAt", ""), a.get("requestRef", "")),
            )
            assert len(t2_attempts) == 2
            failed_att = next(a for a in t2_attempts if a["status"] == "failed")
            ok_att = next(a for a in t2_attempts if a["status"] == "succeeded")
            assert failed_att["error"]["code"] == "context-overflow"
            assert failed_att["requestRef"] != ok_att["requestRef"]

            # Pre-send 400 context-overflow guard: switch to prov/small-8k (available=4000) and send 20_000-char single message
            # where BlockingCompact cannot shrink it below availableInputTokens -> fails cleanly BEFORE hitting network!
            comp_cannot_shrink["flag"] = True
            await main.configure(model="prov/small-8k")
            before_main_calls = main_calls["n"]
            await main.submit("Z" * 20_000)
            await session.when_idle()
            assert main_calls["n"] == before_main_calls  # Network NOT called!
            t3 = main.turns()[-1]
            assert t3["status"] == "failed"
            assert t3["error"]["code"] == "context-overflow"
        finally:
            await session.close()
            await server.close()

    asyncio.run(run())


def test_p3_o1_upward_calibration_no_recursive_amplification_and_resets(tmp_path: Path) -> None:
    """O(1) upward input-token calibration scales watermarks, preserves rawEst on disk, resets on compaction/route/rewind, and matches cold-reopen."""
    async def run() -> None:
        cal_provider = {
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://api.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "prov-key"},
            "models": [
                {"id": "cal-a", "contextTokens": 20_000, "maxOutputTokens": 2_000},
                {"id": "cal-b", "contextTokens": 20_000, "maxOutputTokens": 2_000},
            ],
        }
        turn_num = {"n": 0}

        def script(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            last_user = next((str(m.get("content", "")) for m in reversed(msgs) if m.get("role") == "user"), "")
            if "<context_units>" in last_user:
                import re as _re
                uids = _re.findall(r"^- ([uc]_\d+)\b", last_user, flags=_re.MULTILINE)
                return {
                    "text": json.dumps(
                        {"spans": [{"action": "compact", "startUnitId": uids[0], "endUnitId": uids[-1], "summary": "tiny", "preservedRefs": None}]}
                    ),
                    "stop": "stop",
                }
            turn_num["n"] += 1
            if turn_num["n"] == 1:
                return {"text": "ok1", "stop": "stop", "usage": {"input": 12_000, "output": 10}}
            return {"text": "ok2", "stop": "stop", "usage": {"input": 12_500, "output": 10}}

        mock = MockProtocol(script)
        profile = define_profile(
            id="agent",
            instructions="hi",
            models={"default": "prov/cal-a", "allowed": ["prov/cal-a", "prov/cal-b"]},
            context={"compaction": {"backgroundTriggerRatio": 0.90, "blockingLimitRatio": 0.96}},
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[cal_provider],
            profiles=[profile],
            protocol=mock,
        )
        session = await server.create_session(profile_id="agent")
        try:
            main = session.conversations.get("main")
            # Turn 1 with ~16_200 ASCII chars => rawEst ~ 5_400 (>= 4096)
            await main.submit("X" * 16_200)
            await session.when_idle()

            budget_calibrated = main.context_budget()
            assert budget_calibrated["estimatedInputTokens"] > 10_000
            assert budget_calibrated["estimatedInputTokens"] <= 15_000

            # Verify request:<ref> persisted raw uncalibrated estimatedInputTokens & modelBindingHash
            t1 = main.turns()[-1]
            t1_att = next(
                v
                for k, v in session._journal.records.items()
                if k.startswith("attempt:") and isinstance(v, dict) and v.get("turnId") == t1["turnId"]
            )
            req1 = session._journal.records.get(request_key(t1_att["requestRef"]))
            assert req1 is not None
            assert req1["estimatedInputTokens"] < 7_000  # rawEst, NOT calibrated!
            assert isinstance(req1.get("modelBindingHash"), str) and req1["modelBindingHash"]

            # Turn 2 also writes rawEst (NO recursive amplification!)
            await main.submit("short follow up")
            await session.when_idle()
            t2 = main.turns()[-1]
            t2_att = next(
                v
                for k, v in session._journal.records.items()
                if k.startswith("attempt:") and isinstance(v, dict) and v.get("turnId") == t2["turnId"]
            )
            req2 = session._journal.records.get(request_key(t2_att["requestRef"]))
            assert req2 is not None
            assert req2["estimatedInputTokens"] < 7_500

            # Cold reopen (deleting sidecar index/) produces identical calibrated context_budget()!
            sid = session.session_id
            warm_budget = main.context_budget()
            await session.close()

            idx_dir = tmp_path / "sessions" / sid / "index"
            if idx_dir.exists():
                shutil.rmtree(idx_dir)
            session = await server.open_session(sid)
            main = session.conversations.get("main")
            cold_budget = main.context_budget()
            assert cold_budget["estimatedInputTokens"] == warm_budget["estimatedInputTokens"]

            # Route switch resets calibration ratio to 1.0
            await main.configure(model="prov/cal-b")
            assert main.context_budget()["estimatedInputTokens"] < 7_500

            # Switch back to prov/cal-a -> calibration restored until compaction
            await main.configure(model="prov/cal-a")
            assert main.context_budget()["estimatedInputTokens"] > 10_000

            # Compaction resets calibration ratio to 1.0 (compactionViewCommitSeq >= attemptCommitSeq)
            await main.compact()
            assert main.context_budget()["estimatedInputTokens"] < 3_000
        finally:
            await session.close()
            await server.close()

    asyncio.run(run())


# ==============================================================================
# Pillar 4: update_surface Narrowing & rewind() Gate
# ==============================================================================


def test_p4_update_surface_narrowing_and_rewind_compatibility_gate(tmp_path: Path) -> None:
    async def run() -> None:
        mock = MockProtocol()
        prof_v1 = define_profile(
            id="agent",
            instructions="hi",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/low-only"]},
        )
        prof_extra = define_profile(
            id="extra",
            instructions="extra",
            models={"default": "prov/low-only"},
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[prof_v1, prof_extra],
            protocol=mock,
        )
        session = await server.create_session(profile_id="agent")
        try:
            await session.submit("turn 1")
            await session.when_idle()
            sp1 = session.safe_points()[-1]["pointId"]

            c_extra = await session.conversations.create(profile_id="extra")
            await c_extra.submit("extra turn")
            await session.when_idle()
            sp2 = session.safe_points()[-1]["pointId"]

            # Active branch still references prof_extra & prov/low-only -> update_surface rejects!
            shrunk_prov = _rich_provider()
            shrunk_prov["models"] = [m for m in shrunk_prov["models"] if m["id"] != "low-only"]
            prof_v2 = define_profile(
                id="agent",
                instructions="hi",
                models={"default": "prov/fast", "allowed": ["prov/fast"]},
            )
            with pytest.raises(ServiceError) as exc:
                await server.update_surface(providers=[shrunk_prov], profiles=[prof_v2])
            assert exc.value.code in ("surface-in-use", "model-in-use") and exc.value.status == 409

            # Rewind back to sp1 -> c_extra now lives ONLY on the frozen branch!
            await session.rewind(point_id=sp1)

            # Narrowed update_surface now SUCCEEDS in retiring prof_extra & prov/low-only!
            upd = await server.update_surface(providers=[shrunk_prov], profiles=[prof_v2])
            assert upd["changed"] is True

            # Rewind forward to frozen branch sp2 MUST be rejected with 409 implementation-incompatible!
            with pytest.raises(ServiceError) as exc:
                await session.rewind(point_id=sp2)
            assert exc.value.code == "implementation-incompatible" and exc.value.status == 409
        finally:
            await session.close()
            await server.close()

    asyncio.run(run())


# ==============================================================================
# Additional Adversarial Edge Cases & Races (Pillars 1–4)
# ==============================================================================


def test_p1_configure_monotonic_sticky_mount_with_zero_depth_descendant(tmp_path: Path) -> None:
    async def run() -> None:
        mock = MockProtocol()
        # Start with allowConfigure=True, maxDepth=1, allowedProfiles=["worker"], then after spawning child
        # hot-update allowedProfiles=[] so can_spawn becomes False while eff_has_descendants stays True!
        parent_spawn = define_profile(
            id="parent_cfg",
            instructions="PARENT",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 1, "maxOpenChildren": 1, "allowConfigure": True},
        )
        parent_no_spawn = define_profile(
            id="parent_cfg",
            instructions="PARENT",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": [], "maxDepth": 1, "maxOpenChildren": 1, "allowConfigure": True},
        )
        worker = define_profile(
            id="worker",
            instructions="W",
            models={"default": "prov/fast"},
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[parent_spawn, worker],
            protocol=mock,
        )
        session = await server.create_session(profile_id="parent_cfg")
        try:
            main = session.conversations.get("main")
            child = await session.conversations.create(profile_id="worker", parent_id="main")
            # Remove spawn permission via update_surface -> can_spawn is now False,
            # but main still has a descendant so conversation_configure MUST remain mounted!
            await server.update_surface(profiles=[parent_no_spawn, worker])
            tools_with_child = [t["name"] for t in main.list_tools()]
            assert "conversation_spawn" not in tools_with_child
            assert "conversation_configure" in tools_with_child

            # Close child -> conversation_configure STILL stays monotonically mounted (KV prefix stable)
            await child.terminate()
            assert "conversation_configure" in [t["name"] for t in main.list_tools()]

            # Fresh sibling with parent_no_spawn and ZERO descendants -> conversation_configure hidden!
            fresh = await session.conversations.create(profile_id="parent_cfg")
            assert "conversation_configure" not in [t["name"] for t in fresh.list_tools()]
        finally:
            await session.close()
            await server.close()

    asyncio.run(run())


def test_p2_same_key_gateway_hotswap_triggers_route_handoff_and_strips_reasoning(tmp_path: Path) -> None:
    async def run() -> None:
        tool_started = asyncio.Event()
        tool_release = asyncio.Event()

        async def pause_tool(_args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            tool_started.set()
            await tool_release.wait()
            return {"ok": True}

        t_pause = define_tool(name="pause_tool", description="p", parameters={"type": "object"}, execute=pause_tool)
        calls = {"n": 0}

        def script(_req: dict[str, Any]) -> dict[str, Any]:
            calls["n"] += 1
            if calls["n"] == 1:
                return {
                    "text": "",
                    "blocks": [{"type": "reasoning", "text": "gw1-secret-thought"}],
                    "stop": "tools",
                    "toolCalls": [{"id": "tc_gw", "name": "pause_tool", "arguments": "{}"}],
                }
            return {"text": "gw2-done", "stop": "stop"}

        mock = MockProtocol(script)
        profile = define_profile(
            id="agent",
            instructions="hi",
            tools=["pause_tool"],
            models={"default": "prov/fast"},
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider(wire_fast="fast-v1")],
            profiles=[profile],
            registered_tools=[t_pause],
            protocol=mock,
        )
        session = await server.create_session(profile_id="agent")
        try:
            main = session.conversations.get("main")
            await main.submit("go")
            await asyncio.wait_for(tool_started.wait(), timeout=2.0)

            # Pause turn at tool boundary, hot-swap gateway wireModelId under SAME catalog key prov/fast, then resume!
            await main.interrupt()
            tool_release.set()
            await session.when_idle()
            assert main.record()["lifecycle"] == "paused"

            await server.update_surface(providers=[_rich_provider(wire_fast="fast-v2")])
            await main.resume()
            await session.when_idle()

            assert len(mock.requests) == 2
            h1 = mock.requests[0]["payload"]["activeModelBindingHash"]
            h2 = mock.requests[1]["payload"]["activeModelBindingHash"]
            assert h1 != h2

            # Verify route_handoff appended even though model key stayed prov/fast!
            msgs = main.messages()
            handoff_tools = [m for m in msgs if m.get("role") == "event" and m.get("event") == "route_handoff"]
            assert len(handoff_tools) == 1

            # Verify chat_wire_input for step 2 payload strips step 1's gw1-secret-thought!
            wire_step2 = chat_wire_input(mock.requests[1]["payload"])
            assert "gw1-secret-thought" not in json.dumps(wire_step2)
        finally:
            await session.close()
            await server.close()

    asyncio.run(run())


def test_p3_manual_compact_preemption_order_and_invalid_args_zero_preemption(tmp_path: Path) -> None:
    async def run() -> None:
        bg_entered = asyncio.Event()
        bg_release = asyncio.Event()
        comp_reqs: list[dict[str, Any]] = []

        async def script(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            last_user = next((str(m.get("content", "")) for m in reversed(msgs) if m.get("role") == "user"), "")
            if "<context_units>" in last_user:
                comp_reqs.append(req)
                import re as _re
                uids = _re.findall(r"^- ([uc]_\d+)\b", last_user, flags=_re.MULTILINE)
                if len(comp_reqs) == 1:
                    bg_entered.set()
                    await bg_release.wait()
                return {
                    "text": json.dumps(
                        {"spans": [{"action": "compact", "startUnitId": uids[0], "endUnitId": uids[-1], "summary": "s", "preservedRefs": None}]}
                    ),
                    "stop": "stop",
                }
            return {"text": "R" * 100, "stop": "stop"}

        mock = MockProtocol(script)
        # Small context (prov/small-8k: 8000 ctx, 4000 maxOut -> 4000 available) with low bg trigger 0.25 -> 1000 tok
        profile = define_profile(
            id="agent",
            instructions="hi",
            models={"default": "prov/small-8k"},
            context={"compaction": {"backgroundTriggerRatio": 0.25, "blockingLimitRatio": 0.90}},
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[profile],
            protocol=mock,
        )
        session = await server.create_session(profile_id="agent")
        try:
            main = session.conversations.get("main")
            # Turn 1 creates ~4000 chars (~1350 tokens > 1000 bg trigger) -> launches in-flight background compaction!
            await main.submit("A" * 4000)
            await asyncio.wait_for(bg_entered.wait(), timeout=2.0)

            # Invalid manual compact() args MUST reject BEFORE preempting the running background task!
            with pytest.raises(ServiceError) as exc:
                await main.compact(max_output_tokens=99_999)
            assert exc.value.code == "invalid-sampling" and exc.value.status == 400
            assert "main" in session.compactor._in_flight
            assert not session.compactor._in_flight["main"].task.done()

            # Valid differing override (max_output_tokens=1500 != default 2000) preempts background & runs with 1500!
            res = await main.compact(max_output_tokens=1500)
            assert res is not None
            assert len(comp_reqs) == 2
            assert comp_reqs[1]["payload"]["maxOutputTokens"] == 1500
        finally:
            bg_release.set()
            await session.close()
            await server.close()

    asyncio.run(run())


def test_p3_upstream_overflow_preserves_original_error_when_budget_exhausted(tmp_path: Path) -> None:
    async def run() -> None:
        calls = {"n": 0}

        def script(_req: dict[str, Any]) -> dict[str, Any]:
            calls["n"] += 1
            if calls["n"] == 1:
                return {"text": "A" * 1000, "stop": "stop"}
            raise ModelError("context-overflow", retryable=False, details={"httpStatus": 400})

        mock = MockProtocol(script)
        # maxTurnModelCalls = 1 -> zero budget left for retry after upstream context-overflow!
        profile = define_profile(
            id="agent",
            instructions="hi",
            models={"default": "prov/fast"},
            limits={"maxTurnSteps": 2, "maxTurnModelCalls": 1},
            context={"compaction": {}},
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[profile],
            protocol=mock,
        )
        session = await server.create_session(profile_id="agent")
        try:
            main = session.conversations.get("main")
            await main.submit("U" * 1000)
            await session.when_idle()

            await main.submit("overflow without budget")
            await session.when_idle()
            t2 = main.turns()[-1]
            assert t2["status"] == "failed"
            assert t2["error"]["code"] == "context-overflow"
            assert calls["n"] == 2  # Did NOT retry!
        finally:
            await session.close()
            await server.close()

    asyncio.run(run())


def test_p3_calibration_ignores_rewound_frozen_branch_attempts(tmp_path: Path) -> None:
    async def run() -> None:
        cal_provider = {
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://api.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "prov-key"},
            "models": [{"id": "cal-a", "contextTokens": 20_000, "maxOutputTokens": 2_000}],
        }
        # Turn 1: rawEst ~ 5_400 (>= 4096), usage.input = 5_000 <= rawEst -> ratio 1.0 -> sp1.
        # Turn 2: usage.input = 13_000 -> ratio ~ 2.4x -> calibrated estimatedInputTokens > 10_000!
        mock = MockProtocol(
            [
                {"text": "ok-base", "stop": "stop", "usage": {"input": 5_000, "output": 10}},
                {"text": "ok-high", "stop": "stop", "usage": {"input": 13_000, "output": 10}},
            ]
        )
        profile = define_profile(id="agent", instructions="hi", models={"default": "prov/cal-a"})
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[cal_provider],
            profiles=[profile],
            protocol=mock,
        )
        session = await server.create_session(profile_id="agent")
        try:
            main = session.conversations.get("main")
            # Turn 1 establishes sp1 with rawEst >= 4096 and uncalibrated ratio 1.0
            await main.submit("X" * 16_200)
            await session.when_idle()
            sp1 = session.safe_points()[-1]["pointId"]
            raw_budget_sp1 = main.context_budget()["estimatedInputTokens"]
            assert 4_096 <= raw_budget_sp1 < 7_000

            # Turn 2 pushes calibration ratio > 1.8 on active branch
            await main.submit("small trigger")
            await session.when_idle()
            bhash = model_binding_hash("prov/cal-a", cal_provider, cal_provider["models"][0])
            ratio_before = resolve_input_token_calibration_ratio(
                session._journal, "main", "prov/cal-a", bhash, None
            )
            assert ratio_before > 1.8
            assert main.context_budget()["estimatedInputTokens"] > int(raw_budget_sp1 * 1.8)

            # Rewind back to sp1 (where rawEst >= 4096 STILL holds!) -> Turn 2 is now on a frozen branch!
            # Calibration ratio MUST reset to 1.0 and estimatedInputTokens MUST match raw_budget_sp1 exactly!
            await session.rewind(point_id=sp1)
            ratio_after = resolve_input_token_calibration_ratio(
                session._journal, "main", "prov/cal-a", bhash, None
            )
            assert ratio_after == 1.0
            assert main.context_budget()["estimatedInputTokens"] == raw_budget_sp1
        finally:
            await session.close()
            await server.close()

    asyncio.run(run())


def test_p3_presend_context_overflow_without_compaction(tmp_path: Path) -> None:
    """P1-1: With compaction=None, oversized input is rejected BEFORE hitting protocol with 400 context-overflow."""
    async def run() -> None:
        mock = MockProtocol([{"text": "should-never-run", "stop": "stop"}])
        # prov/small-8k: contextTokens=8_000, maxOutputTokens=4_000 -> availableInputTokens <= 4_000; compaction=None!
        profile = define_profile(id="no_comp", instructions="hi", models={"default": "prov/small-8k"})
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[profile],
            protocol=mock,
        )
        session = await server.create_session(profile_id="no_comp")
        try:
            main = session.conversations.get("main")
            await main.submit("Q" * 18_000)
            await session.when_idle()

            assert len(mock.requests) == 0  # Protocol received ZERO requests!
            t = main.turns()[-1]
            assert t["status"] == "failed"
            assert t["error"]["code"] == "context-overflow"
            det = t["error"]["details"]
            assert det["estimatedInputTokens"] > det["availableInputTokens"]
            # Confirm ServiceError("context-overflow") resolves to HTTP 400 via ERROR_STATUS
            assert ServiceError("context-overflow").status == 400
        finally:
            await session.close()
            await server.close()

    asyncio.run(run())


def test_p1_configure_during_driver_finally_window_paused_and_idle_fifo(tmp_path: Path) -> None:
    """P1-2: When drv.is_running is still True during _runner finally:, paused updates in-place & idle stays FIFO."""
    async def run() -> None:
        tool_started = asyncio.Event()
        tool_release = asyncio.Event()

        async def gate_tool(_args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            tool_started.set()
            await tool_release.wait()
            return {"ok": True}

        t_gate = define_tool(name="gate_tool", description="g", parameters={"type": "object"}, execute=gate_tool)
        calls = {"n": 0}

        def script(_req: dict[str, Any]) -> dict[str, Any]:
            calls["n"] += 1
            if calls["n"] == 1:
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "g1", "name": "gate_tool", "arguments": "{}"}],
                }
            return {"text": "done", "stop": "stop"}

        mock = MockProtocol(script)
        profile = define_profile(
            id="agent",
            instructions="hi",
            tools=["gate_tool"],
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/low-only", "prov/no-effort"]},
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[profile],
            registered_tools=[t_gate],
            protocol=mock,
        )
        session = await server.create_session(profile_id="agent")
        try:
            # Case A: conv.lifecycle == "paused" while drv.is_running == True (simulated _runner finally window)
            c_paused = await session.conversations.create(profile_id="agent", conversation_id="c_p")
            await c_paused.submit("pause me")
            await asyncio.wait_for(tool_started.wait(), timeout=2.0)
            await c_paused.interrupt()
            tool_release.set()
            await session.when_idle()
            assert c_paused.record()["lifecycle"] == "paused"

            drv_p = session._driver_for("c_p")
            blocker_p = asyncio.create_task(asyncio.sleep(10.0))
            drv_p._turn_task = blocker_p
            try:
                assert drv_p.is_running is True
                res_p = await c_paused.configure(model="prov/no-effort")
                assert res_p["applied"] == "immediate"
                assert res_p["conversation"]["lifecycle"] == "paused"
                assert res_p["conversation"]["activeBinding"]["model"] == "prov/no-effort"
                assert load_pending_directives(session._journal.records, "c_p", only_queued=True) == []
                assert drv_p._steer_queue == []
            finally:
                drv_p._turn_task = None
                blocker_p.cancel()
                await asyncio.gather(blocker_p, return_exceptions=True)

            # Case B: conv.lifecycle == "idle" with queued message followUp while drv.is_running == True
            c_idle = await session.conversations.create(profile_id="agent", conversation_id="c_i")
            session.commit_changes(
                [
                    pending_directive_change(
                        {
                            "requestId": "pd_fifo_msg",
                            "conversationId": "c_i",
                            "control": "followUp",
                            "status": "queued",
                            "sequence": 1,
                            "behaviors": [{"type": "message", "content": "first message"}],
                            "createdAt": now(),
                        }
                    )
                ]
            )
            drv_i = session._driver_for("c_i")
            blocker_i = asyncio.create_task(asyncio.sleep(10.0))
            drv_i._turn_task = blocker_i
            try:
                assert drv_i.is_running is True
                await c_idle.configure(model="prov/low-only")
                # MUST NOT have written to drv._steer_queue!
                assert drv_i._steer_queue == []
                queued = load_pending_directives(session._journal.records, "c_i", only_queued=True)
                assert [d["control"] for d in queued] == ["followUp", "followUp"]
                assert queued[0]["requestId"] == "pd_fifo_msg"
                assert queued[1]["behaviors"] == [{"type": "model", "model": "prov/low-only"}]
            finally:
                drv_i._turn_task = None
                blocker_i.cancel()
                await asyncio.gather(blocker_i, return_exceptions=True)
        finally:
            await session.close()
            await server.close()

    asyncio.run(run())


def test_p3_compaction_settled_non_overflow_service_error_closed_reason(tmp_path: Path) -> None:
    """P2-1: Non-overflow ServiceError during compaction maps compaction_settled.reason to closed 'model-error'."""
    async def run() -> None:
        fail_cred = {"flag": False}

        def resolve_cred(_ref: str) -> str:
            if fail_cred["flag"]:
                raise ServiceError("invalid-credential", 503)
            return "ok-key"

        mock = MockProtocol([{"text": "A" * 600, "stop": "stop"}])
        profile = define_profile(
            id="agent",
            instructions="hi",
            models={"default": "prov/fast"},
            context={"compaction": {}},
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[profile],
            resolve_credential=resolve_cred,
            protocol=mock,
        )
        session = await server.create_session(profile_id="agent")
        stream = session.watch()
        try:
            await asyncio.wait_for(stream.__anext__(), timeout=2.0)  # snapshot
            main = session.conversations.get("main")
            await main.submit("U" * 600)
            await session.when_idle()

            fail_cred["flag"] = True
            with pytest.raises(ServiceError) as exc:
                await main.compact()
            assert exc.value.code == "invalid-credential"

            settled = None
            for _ in range(15):
                ev = await asyncio.wait_for(stream.__anext__(), timeout=2.0)
                if ev["type"] == "compaction_settled":
                    settled = ev
                    break
            assert settled is not None
            assert settled["status"] == "failed"
            assert settled["reason"] == "model-error"
        finally:
            await stream.aclose()
            await session.close()
            await server.close()

    asyncio.run(run())


def test_p1_no_default_effort_fallback_after_update_surface_adds_default_effort(tmp_path: Path) -> None:
    """Adding defaultEffort/maxOutputTokens via update_surface MUST NOT retroactively apply to existing activeBinding omitting those keys."""
    async def run() -> None:
        observed_spawn_ctx: list[dict[str, Any]] = []

        async def resolve_spawn(ctx: dict[str, Any]) -> SpawnResolution:
            observed_spawn_ctx.append(dict(ctx))
            return SpawnResolution()

        spawn_fired = {"done": False}

        def script(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            last_u = next((str(m.get("content", "")) for m in reversed(msgs) if m.get("role") == "user"), "")
            if last_u == "spawn-child-now" and not spawn_fired["done"]:
                spawn_fired["done"] = True
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {
                            "id": "sp_noeff",
                            "name": "conversation_spawn",
                            "arguments": json.dumps(
                                {"profileId": "agent", "conversationId": "c_sub", "prompt": "hi"}
                            ),
                        }
                    ],
                }
            return {"text": "ok", "stop": "stop"}

        mock = MockProtocol(script)
        prof_initial = define_profile(
            id="agent",
            instructions="hi",
            models={
                "default": "prov/fast",
                "allowed": ["prov/fast", "prov/no-effort"],
            },
            delegation={"allowedProfiles": ["agent"], "maxDepth": 2, "maxOpenChildren": 4},
        )
        server = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[prof_initial],
            resolve_spawn=resolve_spawn,
            protocol=mock,
        )
        session = await server.create_session(profile_id="agent")
        try:
            c = await session.conversations.create(profile_id="agent", conversation_id="c_fast", model="prov/no-effort")
            ab_birth = c.record()["activeBinding"]
            assert ab_birth["model"] == "prov/no-effort"
            assert "effort" not in ab_birth
            assert "maxOutputTokens" not in ab_birth

            # Soft update_surface adds defaultEffort="high" and maxOutputTokens=16_000!
            prof_updated = define_profile(
                id="agent",
                instructions="hi",
                models={
                    "default": "prov/fast",
                    "allowed": ["prov/fast", "prov/no-effort"],
                    "defaultEffort": "high",
                    "maxOutputTokens": 16_000,
                },
                delegation={"allowedProfiles": ["agent"], "maxDepth": 2, "maxOpenChildren": 4},
            )
            upd = await server.update_surface(profiles=[prof_updated])
            assert upd["changed"] is True

            # 1. activity(), context(), snapshot, conversation_observe MUST NOT leak "high"
            act = c.activity()
            assert act["conversationId"] == "c_fast" and act["lifecycle"] == "idle"
            ctx_view = c.context()
            assert ctx_view["budget"]["reservedOutputTokens"] == 4_096

            obs_item = session.snapshot_observe_item("c_fast")
            assert obs_item is not None
            assert obs_item["model"] == "prov/no-effort"
            assert "effort" not in obs_item

            stream = session.watch()
            try:
                snap = await asyncio.wait_for(stream.__anext__(), timeout=2.0)
                c_snap = next(it for it in snap["conversations"] if it["conversationId"] == "c_fast")
                assert c_snap["model"] == "prov/no-effort"
                assert "effort" not in c_snap

                # 2. configure(max_output_tokens=2_048) MUST succeed and emit conversation_binding WITHOUT "effort"!
                cfg_rec = await c.configure(max_output_tokens=2_048)
                assert cfg_rec["applied"] == "immediate"
                assert cfg_rec["maxOutputTokens"] == 2_048
                assert "effort" not in cfg_rec
                assert cfg_rec["conversation"]["activeBinding"]["maxOutputTokens"] == 2_048
                assert "effort" not in cfg_rec["conversation"]["activeBinding"]
                ev_b = None
                for _ in range(5):
                    cand = await asyncio.wait_for(stream.__anext__(), timeout=2.0)
                    if cand["type"] == "conversation_binding" and cand["conversationId"] == "c_fast":
                        ev_b = cand
                        break
                assert ev_b is not None
                assert ev_b["changedFields"] == ["maxOutputTokens"]
                assert ev_b["model"] == "prov/no-effort"
                assert ev_b["maxOutputTokens"] == 2_048
                assert "effort" not in ev_b
            finally:
                await stream.aclose()

            # 3. submit(), directive(), probe(), and resolve_spawn parentEffort MUST ALL succeed with effort=None!
            await c.submit("spawn-child-now")
            await session.when_idle()
            assert observed_spawn_ctx
            assert observed_spawn_ctx[-1]["parentModel"] == "prov/no-effort"
            assert observed_spawn_ctx[-1]["parentEffort"] is None

            await c.directive("followUp", [{"type": "message", "content": "dir-ok"}])
            await session.when_idle()

            probe_res = await c.probe(prompt="inspect state")
            assert probe_res["text"] == "ok"

            # Verify every request sent for prov/no-effort had NO reasoningEffort
            no_eff_reqs = [r for r in mock.requests if r["payload"]["model"] == "no-effort"]
            assert len(no_eff_reqs) >= 3
            for r in no_eff_reqs:
                assert "reasoningEffort" not in r["payload"]
        finally:
            await session.close()
            await server.close()

    asyncio.run(run())


def test_p1_cold_open_legacy_v017_volume_without_effort_key_under_default_effort_profile(tmp_path: Path) -> None:
    """Cold-opening a v0.17.0 volume whose activeBinding omits 'effort' MUST NOT crash when Profile declares defaultEffort."""
    async def run() -> None:
        mock1 = MockProtocol()
        prof_v17 = define_profile(
            id="agent",
            instructions="hi",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/no-effort"]},
        )
        srv1 = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[prof_v17],
            protocol=mock1,
        )
        s1 = await srv1.create_session(session_id="S_LEGACY_V17", profile_id="agent", model="prov/no-effort")
        try:
            # Verify persisted activeBinding omits "effort" & "maxOutputTokens" just like v0.17.0 volumes
            ab = s1.conversations.get("main").record()["activeBinding"]
            assert ab["model"] == "prov/no-effort"
            assert "effort" not in ab
            assert "maxOutputTokens" not in ab
        finally:
            await s1.close()
            await srv1.close()

        # Reopen cold with a new AgentServer whose Profile adds defaultEffort="high" and maxOutputTokens=16_000
        mock2 = MockProtocol()
        prof_v18 = define_profile(
            id="agent",
            instructions="hi",
            models={
                "default": "prov/fast",
                "allowed": ["prov/fast", "prov/no-effort"],
                "defaultEffort": "high",
                "maxOutputTokens": 16_000,
            },
        )
        srv2 = create_agent_server(
            data_dir=tmp_path,
            providers=[_rich_provider()],
            profiles=[prof_v18],
            protocol=mock2,
        )
        s2 = await srv2.open_session("S_LEGACY_V17")
        try:
            main = s2.conversations.get("main")
            obs = s2.snapshot_observe_item("main")
            assert obs is not None and obs["model"] == "prov/no-effort" and "effort" not in obs

            await main.configure(max_output_tokens=2_048)
            await main.submit("cold open ok")
            await s2.when_idle()
            probe_res = await main.probe(prompt="probe cold open")
            assert probe_res["text"] == "ok"
            assert len(mock2.requests) == 2
            for req in mock2.requests:
                assert req["payload"]["model"] == "no-effort"
                assert "reasoningEffort" not in req["payload"]
        finally:
            await s2.close()
            await srv2.close()

    asyncio.run(run())
