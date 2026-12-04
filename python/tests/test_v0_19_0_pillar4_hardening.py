"""Adversarial test suite for v0.19.0 Pillar 4 hardening.

Covers:
1. Live ``server.model_defaults()`` (zero secrets, 3-tier ``fallbackEffort``, live updates)
   and ``create_agent_server`` ``binding_fallback`` config validation.
2. Open ``binding_fallback`` policy (``"strict"``, default ``"fallback"``, custom sync callback) across
   ``update_surface``, ``open_session``, ``rebind``, ``rewind``, write boundaries (``conversation_binding``
   ``fallbackReason`` + ``route_handoff``), read/aux consumers, closed-conversation immutability,
   in-flight ``pending_spawn`` unconditional protection, and ``rewind`` ``reintroducesEntity`` guard.
3. Compact cancel tombstones, ``> 512 KiB`` resumable batched close (all 3 atomicity invariants),
   ``recover()`` sweep on already-``closed`` conversations, ``reparent`` full-subtree closing barrier
   (``409 conversation-closed``), and ``ephemeral`` root guard.
4. OpenAI ``strict: true`` ``COMPACTION_PLAN_SCHEMA``, compaction prefix budget fitting (``[u_1..u_k]``
   and ``[u_1]`` too large -> zero model call ``compaction-input-too-large``).
5. Strict O(1) confirmed input calibration (``finalFields`` gate, late pre-compaction anti-poisoning,
   same-view drop back to ``1.0``, warm/cold/rewind parity) and omitting ``Profile.context.compaction``
   disabling all auto-compaction.
6. Tightened ``is_context_overflow``, ``recall_context`` pre-send budget check (zero model call fallback),
   and ``sideband`` ``on_complete`` exception safety preserving committed ``attempt(succeeded)`` & ``point_ready()``.
"""

from __future__ import annotations

import asyncio
import json
import re
import shutil
from pathlib import Path
from typing import Any

import pytest

from solaris_agent import (
    ModelError,
    ServiceError,
    create_agent_server,
    define_profile,
    define_tool,
)
from solaris_agent.definitions.provider import model_binding_hash
from solaris_agent.llm.wire import _message_indicates_context_overflow, _non_2xx_error
from solaris_agent.records.attempt import attempt_change, request_change
from solaris_agent.records.closure import point_ready
from solaris_agent.records.conversation import (
    conversation_change,
    inbox_change,
    inbox_key,
    message_change,
    pending_directive_change,
    pending_directive_key,
    turn_change,
)
from solaris_agent.records.delegation import delegation_change
from solaris_agent.records.interaction import interaction_change
from solaris_agent.runtime.context.compaction_plan import (
    COMPACTION_PLAN_SCHEMA,
    validate_and_materialize_compaction_plan,
)
from solaris_agent.runtime.context.selection import resolve_input_token_calibration_ratio
from solaris_agent.runtime.tools.records import call_change
from solaris_agent.runtime.tools.schema import argument_violation
from solaris_agent.surface.binding_fallback import resolve_fallback_effort
from solaris_agent.util.time import now

from .helpers import MockProtocol


def _multi_provider(
    *,
    include_pro: bool = True,
    pro_efforts: list[str] | None = None,
    fast_efforts: list[str] | None = None,
    fast_max_out: int = 4_096,
    pro_max_out: int = 8_192,
    extra_models: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    models: list[dict[str, Any]] = [
        {
            "id": "fast",
            "contextTokens": 32_000,
            "maxOutputTokens": fast_max_out,
            **({"reasoningEfforts": list(fast_efforts)} if fast_efforts is not None else {}),
        },
        {
            "id": "alt",
            "contextTokens": 32_000,
            "maxOutputTokens": 4_096,
            "reasoningEfforts": ["low"],
        },
        {
            "id": "no-eff",
            "contextTokens": 32_000,
            "maxOutputTokens": 2_048,
        },
    ]
    if include_pro:
        models.append({
            "id": "pro",
            "contextTokens": 64_000,
            "maxOutputTokens": pro_max_out,
            "reasoningEfforts": list(pro_efforts) if pro_efforts is not None else ["low", "medium", "high"],
        })
    if extra_models:
        models.extend(extra_models)
    return {
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "super-secret-cred-ref"},
        "endpoint": {"headers": {"X-Internal-Secret": "never-leak-this"}},
        "models": models,
    }


# ---------------------------------------------------------------------------
# 1. model_defaults() & create_agent_server binding_fallback validation
# ---------------------------------------------------------------------------


def test_model_defaults_live_snapshot_zero_secrets_and_three_tier_effort(tmp_path: Path) -> None:
    async def run() -> None:
        p_t1 = define_profile(
            id="t1",
            instructions="tier1",
            models={"default": "prov/pro", "allowed": ["prov/pro", "prov/fast"], "defaultEffort": "high", "maxOutputTokens": 2048},
        )
        p_t2 = define_profile(
            id="t2",
            instructions="tier2",
            models={"default": "prov/alt", "allowed": ["prov/alt"]},
        )
        p_t3_multi = define_profile(
            id="t3m",
            instructions="tier3-multi",
            models={"default": "prov/pro", "allowed": ["prov/pro"]},
        )
        p_t3_zero = define_profile(
            id="t3z",
            instructions="tier3-zero",
            models={"default": "prov/no-eff", "allowed": ["prov/no-eff"]},
        )

        # Invalid binding_fallback values rejected at construction time
        with pytest.raises(ServiceError) as exc_bad:
            create_agent_server(
                data_dir=tmp_path / "bad1",
                providers=[_multi_provider()],
                profiles=[p_t1],
                protocol=MockProtocol(),
                binding_fallback="invalid-mode",  # type: ignore[arg-type]
            )
        assert exc_bad.value.code == "invalid-server-config" and exc_bad.value.status == 400

        with pytest.raises(ServiceError) as exc_dup:
            create_agent_server(
                data_dir=tmp_path / "bad2",
                providers=[_multi_provider()],
                profiles=[p_t1],
                protocol=MockProtocol(),
                binding_fallback="strict",
                bindingFallback="fallback",
            )
        assert exc_dup.value.code == "invalid-server-config" and exc_dup.value.status == 400

        srv = create_agent_server(
            data_dir=tmp_path / "srv",
            providers=[_multi_provider()],
            profiles=[p_t1, p_t2, p_t3_multi, p_t3_zero],
            protocol=MockProtocol(),
        )
        try:
            snap = srv.model_defaults()
            assert snap["generation"] == 1
            assert snap["defaultProfileId"] == "t1"
            assert snap["profiles"]["t1"]["defaultEffort"] == "high"
            assert snap["profiles"]["t1"]["fallbackEffort"] == "high"
            assert "effectiveDefaultEffort" not in snap["profiles"]["t1"]
            assert snap["profiles"]["t1"]["defaultMaxOutputTokens"] == 2048
            assert snap["profiles"]["t1"]["allowedModels"] == ["prov/pro", "prov/fast"]

            # Tier 2: no defaultEffort + single supported effort -> fallbackEffort is that single effort ("low")
            assert snap["profiles"]["t2"]["defaultEffort"] is None
            assert snap["profiles"]["t2"]["fallbackEffort"] == "low"

            # Tier 3: multi efforts without defaultEffort -> None; 0 efforts -> None
            assert snap["profiles"]["t3m"]["fallbackEffort"] is None
            assert snap["profiles"]["t3z"]["fallbackEffort"] is None

            # Model summary fields & zero secret leakage
            serialized = json.dumps(snap)
            assert "super-secret-cred-ref" not in serialized
            assert "never-leak-this" not in serialized
            assert "baseUrl" not in serialized
            pro_sum = snap["models"]["prov/pro"]
            assert pro_sum == {
                "model": "prov/pro",
                "providerId": "prov",
                "protocol": "chat-completions",
                "contextTokens": 64_000,
                "maxOutputTokens": 8_192,
                "reasoningEfforts": ["low", "medium", "high"],
                "inputModalities": ["text"],
            }

            # Direct unit check of 3-tier helper
            assert resolve_fallback_effort(p_t1, {"reasoningEfforts": ["low", "high"]}) == "high"
            assert resolve_fallback_effort(p_t1, {"reasoningEfforts": ["low"]}) == "low"
            assert resolve_fallback_effort(p_t1, {"reasoningEfforts": ["low", "medium"]}) is None
            assert resolve_fallback_effort(p_t1, {"reasoningEfforts": []}) is None

            # update_surface refreshes live model_defaults immediately
            p_t1_updated = define_profile(
                id="t1",
                instructions="tier1",
                models={"default": "prov/pro", "allowed": ["prov/pro", "prov/fast"], "maxOutputTokens": 2048},
            )
            await srv.update_surface(
                providers=[_multi_provider(pro_efforts=["medium"])],
                profiles=[p_t1_updated, p_t2, p_t3_multi, p_t3_zero],
            )
            snap2 = srv.model_defaults()
            assert snap2["generation"] == 2
            assert snap2["models"]["prov/pro"]["reasoningEfforts"] == ["medium"]
            assert snap2["profiles"]["t1"]["defaultEffort"] is None
            assert snap2["profiles"]["t1"]["fallbackEffort"] == "medium"
            assert snap2["profiles"]["t3m"]["fallbackEffort"] == "medium"

            # Birth-time contract: Profile with defaultEffort=None & single-effort model ->
            # model_defaults reports fallbackEffort="medium", yet newly created conversation omits effort on the wire!
            proto_birth = MockProtocol([{"text": "birth-ok"}])
            srv_birth = create_agent_server(
                data_dir=tmp_path / "srv-birth-single-effort",
                providers=[_multi_provider(pro_efforts=["medium"])],
                profiles=[p_t1_updated],
                protocol=proto_birth,
            )
            try:
                sb = await srv_birth.create_session(session_id="s-birth", profile_id="t1")
                try:
                    md_birth = srv_birth.model_defaults()
                    assert md_birth["profiles"]["t1"]["defaultEffort"] is None
                    assert md_birth["profiles"]["t1"]["fallbackEffort"] == "medium"
                    assert sb.get_conversation("main")["activeBinding"].get("effort") is None
                    await sb.submit("hello birth")
                    await sb.when_idle(timeout_s=5.0)
                    assert proto_birth.requests[-1]["payload"].get("reasoningEffort") is None
                finally:
                    await sb.close()
            finally:
                await srv_birth.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 2. binding_fallback: strict vs fallback, write boundaries, read/aux, closed immutability
# ---------------------------------------------------------------------------


def test_binding_fallback_strict_effort_and_model_rejection(tmp_path: Path) -> None:
    async def run() -> None:
        prof = define_profile(
            id="main",
            instructions="strict test",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/pro"]},
        )
        srv = create_agent_server(
            data_dir=tmp_path,
            providers=[_multi_provider()],
            profiles=[prof],
            protocol=MockProtocol([{"text": "ok", "stop": "stop"}]),
            binding_fallback="strict",
        )
        try:
            sess = await srv.create_session(profile_id="main", model="prov/pro", effort="high")
            await sess.submit("hello")
            await sess.when_idle()

            # Narrowing reasoningEfforts removing "high" -> 409 effort-in-use with exact details
            with pytest.raises(ServiceError) as exc_eff:
                await srv.update_surface(providers=[_multi_provider(pro_efforts=["low", "medium"])])
            assert exc_eff.value.code == "effort-in-use" and exc_eff.value.status == 409
            assert exc_eff.value.details == {
                "sessionId": sess.session_id,
                "conversationId": "main",
                "profileId": "main",
                "model": "prov/pro",
                "effort": "high",
                "supportedEfforts": ["low", "medium"],
            }

            # Removing model "prov/pro" -> 409 model-in-use
            prof_no_pro = define_profile(
                id="main",
                instructions="strict test",
                models={"default": "prov/fast", "allowed": ["prov/fast"]},
            )
            with pytest.raises(ServiceError) as exc_mod:
                await srv.update_surface(providers=[_multi_provider(include_pro=False)], profiles=[prof_no_pro])
            assert exc_mod.value.code == "model-in-use" and exc_mod.value.status == 409
            sid = sess.session_id
            await sess.close()
        finally:
            await srv.close()

        # Reopen with strict server where "high" was removed -> compatible == False, rebind -> 400 effort-not-allowed
        srv2 = create_agent_server(
            data_dir=tmp_path,
            providers=[_multi_provider(pro_efforts=["low", "medium"])],
            profiles=[prof],
            protocol=MockProtocol(),
            binding_fallback="strict",
        )
        try:
            sess2 = await srv2.open_session(sid)
            assert sess2.implementation_info()["compatible"] is False
            with pytest.raises(ServiceError) as exc_rb:
                await sess2.rebind()
            assert exc_rb.value.code == "effort-not-allowed" and exc_rb.value.status == 400
            await sess2.close()
        finally:
            await srv2.close()

    asyncio.run(run())


def test_binding_fallback_default_effort_narrowing_model_retirement_write_boundaries_and_read_aux(tmp_path: Path) -> None:
    async def run() -> None:
        echo_tool = define_tool(
            name="echo",
            description="echo",
            parameters={"type": "object", "properties": {"v": {"type": "string"}}, "required": ["v"]},
            execute=lambda args, _ctx: {"echo": args["v"]},
        )
        prof = define_profile(
            id="main",
            instructions="fallback test",
            tools=["echo"],
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/pro"]},
            context={"compaction": {}},
        )
        tool_gate = asyncio.Event()
        tool_entered = asyncio.Event()

        async def _blocking_tool(args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            tool_entered.set()
            await tool_gate.wait()
            return {"ok": args["v"]}

        slow_tool = define_tool(
            name="slow_echo",
            description="slow",
            parameters={"type": "object", "properties": {"v": {"type": "string"}}, "required": ["v"]},
            execute=_blocking_tool,
        )
        prof = define_profile(
            id="main",
            instructions="fallback test",
            tools=["echo", "slow_echo"],
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/pro"]},
            context={"compaction": {}},
        )

        def script(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            last_user = next((str(m.get("content", "")) for m in reversed(msgs) if m.get("role") == "user"), "")
            if "<context_units>" in last_user:
                uids = re.findall(r"^- ([uc]_\d+)\b", last_user, flags=re.MULTILINE)
                return {
                    "text": json.dumps({
                        "spans": [
                            {"action": "compact", "startUnitId": uids[0], "endUnitId": uids[-1], "summary": "S", "preservedRefs": None}
                        ]
                    }),
                    "stop": "stop",
                }
            if "run-slow" in last_user and not any(m.get("role") == "tool" for m in msgs):
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "tc1", "name": "slow_echo", "arguments": json.dumps({"v": "go"})}],
                }
            return {"text": "R" * 400, "stop": "stop"}

        proto = MockProtocol(script)
        srv = create_agent_server(
            data_dir=tmp_path,
            providers=[_multi_provider(fast_efforts=["low", "medium"], fast_max_out=4_096, pro_max_out=8_192)],
            profiles=[prof],
            registered_tools=[echo_tool, slow_tool],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="main", model="prov/pro", effort="high", max_output_tokens=6_000)
            sid = sess.session_id
            # Create a closed child that holds the soon-to-be-retired binding to verify closed immutability
            closed_child = await sess.conversations.create(
                profile_id="main",
                parent_id="main",
                conversation_id="archived_child",
                model="prov/pro",
                effort="high",
                max_output_tokens=6_000,
            )
            await closed_child.terminate()

            await sess.submit("hello initial " + ("Z" * 400))
            await sess.when_idle()

            # 1) Narrow pro reasoningEfforts -> ["low", "medium"] (multi, no defaultEffort -> None)
            await srv.update_surface(
                providers=[_multi_provider(pro_efforts=["low", "medium"], fast_efforts=["low", "medium"])]
            )
            assert sess.implementation_info()["compatible"] is True

            # Read/aux consumers resolve in memory with ZERO disk write to activeBinding
            assert sess.get_conversation("main")["activeBinding"]["effort"] == "high"
            pre_seq = sess._journal.seq
            _ = sess.conversations.get("main").context_budget()
            _ = sess.conversations.get("main").context()
            probe_res = await sess.conversations.get("main").probe(prompt="quick check")
            assert probe_res["text"]
            assert "reasoningEffort" not in proto.requests[-1]["payload"]
            # activeBinding on disk was NOT mutated by read/aux!
            assert sess.get_conversation("main")["activeBinding"]["effort"] == "high"
            assert sess._journal.seq >= pre_seq  # probe recorded accounting only

            # Narrow pro reasoningEfforts -> ["low"] (single -> Tier 2 fallback "low"!)
            await srv.update_surface(
                providers=[_multi_provider(pro_efforts=["low"], fast_efforts=["low", "medium"])]
            )
            await sess.conversations.get("main").probe(prompt="check single effort")
            assert proto.requests[-1]["payload"].get("reasoningEffort") == "low"

            # Explicit invalid caller args NEVER fall back (still strict 400)
            with pytest.raises(ServiceError) as exc_cfg_bad:
                await sess.conversations.configure("main", effort="high")
            assert exc_cfg_bad.value.code == "effort-not-allowed" and exc_cfg_bad.value.status == 400

            # Write boundary (configure) materializes fallback & emits conversation_binding with fallbackReason
            watch = sess.watch()
            await asyncio.wait_for(watch.__anext__(), timeout=2.0)  # snapshot
            await sess.conversations.configure("main", max_output_tokens=5_000)
            events: list[dict[str, Any]] = []
            for _ in range(4):
                try:
                    events.append(await asyncio.wait_for(watch.__anext__(), timeout=0.2))
                except asyncio.TimeoutError:
                    break
            bind_evs = [e for e in events if e["type"] == "conversation_binding"]
            assert len(bind_evs) == 1
            assert bind_evs[0]["effort"] == "low"
            assert bind_evs[0]["fallbackReason"] == "effort-unsupported"

            # Normal configure without fallback MUST omit fallbackReason
            await sess.conversations.configure("main", max_output_tokens=4_500)
            ev_norm = await asyncio.wait_for(watch.__anext__(), timeout=2.0)
            assert ev_norm["type"] == "conversation_binding"
            assert "fallbackReason" not in ev_norm

            # 2) Start a turn with slow_echo, pause it after tool receipt via interrupt([]),
            #    retire prov/pro while paused, then resume() -> BoundaryCommit falls back to prov/fast
            #    (clamping maxOutputTokens 4500 -> 4096) AND injects route_handoff after tool receipt!
            await sess.submit("run-slow")
            await asyncio.wait_for(tool_entered.wait(), timeout=2.0)
            await sess.directive("interrupt", [])
            tool_gate.set()
            # Wait until conversation settles in paused state after tool receipt
            for _ in range(50):
                if sess.get_conversation("main")["lifecycle"] == "paused":
                    break
                await asyncio.sleep(0.02)
            assert sess.get_conversation("main")["lifecycle"] == "paused"

            prof_fast_only = define_profile(
                id="main",
                instructions="fallback test",
                tools=["echo", "slow_echo"],
                models={"default": "prov/fast", "allowed": ["prov/fast"]},
                context={"compaction": {}},
            )
            await srv.update_surface(
                providers=[_multi_provider(include_pro=False, fast_efforts=["low"], fast_max_out=4_096)],
                profiles=[prof_fast_only],
            )
            await sess.conversations.get("main").resume()
            await sess.when_idle()

            main_rec = sess.get_conversation("main")
            assert main_rec["activeBinding"]["model"] == "prov/fast"
            assert main_rec["activeBinding"]["effort"] == "low"
            assert main_rec["activeBinding"]["maxOutputTokens"] == 4_096
            # Verify route_handoff was injected after tool receipt due to mid-turn model fallback!
            msgs = sess.messages("main")
            assert any(m.get("role") == "event" and m.get("event") == "route_handoff" for m in msgs)
            # Verify closed child kept its original historical activeBinding untouched!
            assert sess.get_conversation("archived_child")["activeBinding"]["model"] == "prov/pro"
            assert sess.get_conversation("archived_child")["activeBinding"]["effort"] == "high"

            # Manual compact inheriting main model works seamlessly
            cv = await sess.compact("main")
            assert cv is not None

            await watch.aclose()
            await sess.close()

            # 3) Cold reopen after retirement is 100% compatible & idempotent!
            sess_reopened = await srv.open_session(sid)
            assert sess_reopened.implementation_info()["compatible"] is True
            assert sess_reopened.get_conversation("archived_child")["activeBinding"]["model"] == "prov/pro"
            await sess_reopened.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_binding_fallback_custom_callback_candidate_defaults_reject_and_fail_closed(tmp_path: Path) -> None:
    async def run() -> None:
        observed_ctxs: list[dict[str, Any]] = []
        mode = {"behavior": "redirect"}

        def policy(ctx: dict[str, Any]) -> dict[str, Any]:
            observed_ctxs.append(ctx)
            b = mode["behavior"]
            if b == "redirect":
                # Redirect retired model to prov/alt with explicit effort=None
                return {"action": "fallback", "model": "prov/alt", "effort": None, "maxOutputTokens": 2_000}
            if b == "reject":
                return {"action": "reject"}
            if b == "illegal_model":
                return {"action": "fallback", "model": "prov/nonexistent"}
            if b == "illegal_shape":
                return {"action": "magic"}
            raise RuntimeError("callback boom")

        prof = define_profile(
            id="main",
            instructions="cb test",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/alt", "prov/pro"]},
        )
        proto = MockProtocol([{"text": "ok", "stop": "stop"}, {"text": "after-cb", "stop": "stop"}])
        srv = create_agent_server(
            data_dir=tmp_path,
            providers=[_multi_provider()],
            profiles=[prof],
            protocol=proto,
            binding_fallback=policy,
        )
        try:
            sess = await srv.create_session(profile_id="main", model="prov/pro", effort="high")
            sid = sess.session_id
            await sess.submit("hello")
            await sess.when_idle()

            prof_no_pro = define_profile(
                id="main",
                instructions="cb test",
                models={"default": "prov/fast", "allowed": ["prov/fast", "prov/alt"]},
            )

            # 1) Callback returns reject -> 409 model-in-use on update_surface
            mode["behavior"] = "reject"
            with pytest.raises(ServiceError) as exc_rej:
                await srv.update_surface(providers=[_multi_provider(include_pro=False)], profiles=[prof_no_pro])
            assert exc_rej.value.code == "model-in-use" and exc_rej.value.status == 409
            # Verify ctx.liveDefaults saw the CANDIDATE surface (generation 2, without prov/pro)
            assert observed_ctxs[-1]["phase"] == "surface_update"
            assert observed_ctxs[-1]["liveDefaults"]["generation"] == srv.model_defaults()["generation"] + 1
            assert "prov/pro" not in observed_ctxs[-1]["liveDefaults"]["models"]

            # 2) Illegal return shape / unauthorized model / exception -> 400 invalid-fallback-binding
            for bad_mode in ("illegal_model", "illegal_shape", "throw"):
                mode["behavior"] = bad_mode
                with pytest.raises(ServiceError) as exc_bad:
                    await srv.update_surface(providers=[_multi_provider(include_pro=False)], profiles=[prof_no_pro])
                assert exc_bad.value.code == "invalid-fallback-binding" and exc_bad.value.status == 400

            # 3) Valid redirect succeeds & explicit effort=None clears effort on wire
            mode["behavior"] = "redirect"
            await srv.update_surface(providers=[_multi_provider(include_pro=False)], profiles=[prof_no_pro])
            assert sess.implementation_info()["compatible"] is True
            await sess.submit("next")
            await sess.when_idle()
            assert proto.requests[-1]["payload"]["model"] == "alt"
            assert "reasoningEffort" not in proto.requests[-1]["payload"]
            assert proto.requests[-1]["payload"]["maxOutputTokens"] == 2_000
            assert sess.get_conversation("main")["activeBinding"]["model"] == "prov/alt"
            assert sess.get_conversation("main")["activeBinding"]["effort"] is None
            await sess.close()
        finally:
            await srv.close()

        # 4) In read-only open_session, a throwing callback marks compatible=False instead of crashing open!
        prof_only_fast = define_profile(
            id="main",
            instructions="cb test",
            models={"default": "prov/fast", "allowed": ["prov/fast"]},
        )
        srv_broken_cb = create_agent_server(
            data_dir=tmp_path,
            providers=[{
                "id": "prov",
                "type": "chat-completions",
                "baseUrl": "https://api.example.invalid/v1",
                "auth": {"scheme": "bearer", "credentialRef": "k"},
                "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}],
            }],
            profiles=[prof_only_fast],
            protocol=MockProtocol(),
            binding_fallback=lambda _ctx: (_ for _ in ()).throw(RuntimeError("open boom")),
        )
        try:
            sess_ro = await srv_broken_cb.open_session(sid)
            assert sess_ro.implementation_info()["compatible"] is False
            # Read-only inspection and cancel remain accessible
            assert len(sess_ro.messages("main")) >= 2
            await sess_ro.conversations.get("main").cancel()
            with pytest.raises(ServiceError) as exc_rb:
                await sess_ro.rebind()
            assert exc_rb.value.code == "invalid-fallback-binding" and exc_rb.value.status == 400
            await sess_ro.close()
        finally:
            await srv_broken_cb.close()

    asyncio.run(run())


def test_binding_fallback_inflight_pending_spawn_and_rewind_reintroduces_entity(tmp_path: Path) -> None:
    async def run() -> None:
        spawn_entered = asyncio.Event()
        spawn_gate = asyncio.Event()

        async def _slow_spawn(_ctx: dict[str, Any]) -> dict[str, Any]:
            spawn_entered.set()
            await spawn_gate.wait()
            return {"metadata": {"ok": True}}

        p_main = define_profile(
            id="main",
            instructions="main",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/pro", "prov/alt"]},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 2, "maxOpenChildren": 2},
        )
        p_worker = define_profile(
            id="worker",
            instructions="worker",
            models={"default": "prov/pro", "allowed": ["prov/pro", "prov/fast"], "defaultEffort": "high"},
        )
        proto = MockProtocol([
            {"text": "t1", "stop": "stop"},
            {
                "text": "",
                "stop": "tools",
                "toolCalls": [{
                    "id": "sp1",
                    "name": "conversation_spawn",
                    "arguments": json.dumps({"profileId": "worker", "conversationId": "w1"}),
                }],
            },
            {"text": "spawn-done", "stop": "stop"},
        ])

        # Default binding_fallback="fallback" MUST STILL reject shrinking an in-flight pending_spawn!
        srv = create_agent_server(
            data_dir=tmp_path / "s1",
            providers=[_multi_provider()],
            profiles=[p_main, p_worker],
            protocol=proto,
            resolve_spawn=_slow_spawn,
        )
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("hello")
            await sess.when_idle()

            await sess.submit("spawn now")
            await asyncio.wait_for(spawn_entered.wait(), timeout=2.0)

            # Removing worker's in-flight effort "high" -> 409 effort-in-use even under "fallback"
            p_worker_low = define_profile(
                id="worker",
                instructions="worker",
                models={"default": "prov/pro", "allowed": ["prov/pro", "prov/fast"], "defaultEffort": "low"},
            )
            with pytest.raises(ServiceError) as exc_eff:
                await srv.update_surface(
                    providers=[_multi_provider(pro_efforts=["low"])],
                    profiles=[p_main, p_worker_low],
                )
            assert exc_eff.value.code == "effort-in-use" and exc_eff.value.status == 409

            # Removing worker's in-flight model "prov/pro" -> 409 model-in-use even under "fallback"
            p_main_no_pro = define_profile(
                id="main",
                instructions="main",
                models={"default": "prov/fast", "allowed": ["prov/fast", "prov/alt"]},
                delegation={"allowedProfiles": ["worker"], "maxDepth": 2, "maxOpenChildren": 2},
            )
            p_worker_fast = define_profile(
                id="worker",
                instructions="worker",
                models={"default": "prov/fast", "allowed": ["prov/fast"]},
            )
            with pytest.raises(ServiceError) as exc_mod:
                await srv.update_surface(
                    providers=[_multi_provider(include_pro=False)],
                    profiles=[p_main_no_pro, p_worker_fast],
                )
            assert exc_mod.value.code == "model-in-use" and exc_mod.value.status == 409

            spawn_gate.set()
            await sess.when_idle()
            await sess.close()
        finally:
            await srv.close()

        # Rewind reintroducesEntity check:
        # Target point had prov/pro; current branch has prov/fast.
        # Case A (default fallback to prov/fast): effective target entity {prov/fast} is subset -> rewind succeeds!
        # Case B (custom callback redirects prov/pro -> prov/alt which is NOT on current branch): -> 409 implementation-incompatible!
        cb_target = {"model": "prov/fast"}

        def rewind_policy(ctx: dict[str, Any]) -> dict[str, Any]:
            return {"action": "fallback", "model": cb_target["model"], "effort": None}

        p_rw = define_profile(
            id="main",
            instructions="rw",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/pro", "prov/alt"]},
        )
        srv2 = create_agent_server(
            data_dir=tmp_path / "s2",
            providers=[_multi_provider()],
            profiles=[p_rw],
            protocol=MockProtocol([{"text": "a", "stop": "stop"}, {"text": "b", "stop": "stop"}]),
            binding_fallback=rewind_policy,
        )
        try:
            sess2 = await srv2.create_session(profile_id="main", model="prov/pro")
            await sess2.submit("on pro")
            await sess2.when_idle()
            sp_pro = sess2.safe_points()[-1]["pointId"]

            await sess2.conversations.configure("main", model="prov/fast")
            await sess2.submit("on fast")
            await sess2.when_idle()

            # Retire prov/pro while active branch uses prov/fast
            p_rw_no_pro = define_profile(
                id="main",
                instructions="rw",
                models={"default": "prov/fast", "allowed": ["prov/fast", "prov/alt"]},
            )
            await srv2.update_surface(
                providers=[_multi_provider(include_pro=False)],
                profiles=[p_rw_no_pro],
            )

            # Case B: callback maps retired prov/pro -> prov/alt (NOT in current active branch!) -> 409 implementation-incompatible
            cb_target["model"] = "prov/alt"
            with pytest.raises(ServiceError) as exc_reintro:
                await sess2.rewind(point_id=sp_pro)
            assert exc_reintro.value.code == "implementation-incompatible" and exc_reintro.value.status == 409

            # Case A: callback maps retired prov/pro -> prov/fast (subset of current active branch!) -> rewind succeeds
            cb_target["model"] = "prov/fast"
            await sess2.rewind(point_id=sp_pro)
            assert sess2.get_conversation("main")["activeBinding"]["model"] == "prov/fast"
            await sess2.close()
        finally:
            await srv2.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 3. Compact tombstones, >512 KiB resumable batched close, recover() closed sweep,
#    reparent full-subtree closing barrier, ephemeral root guard
# ---------------------------------------------------------------------------


def test_compact_tombstones_batched_close_crash_recovery_reparent_and_root_guard(tmp_path: Path) -> None:
    async def run() -> None:
        prof = define_profile(id="main", instructions="close test", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=tmp_path,
            providers=[_multi_provider()],
            profiles=[prof],
            protocol=MockProtocol(),
        )
        try:
            sess = await srv.create_session(profile_id="main", session_id="batched")
            c_root = await sess.conversations.create(profile_id="main", parent_id="main", conversation_id="sub_root")
            await sess.conversations.set_foreground("sub_root")
            assert sess.conversations.foreground().id == "sub_root"

            # Pause sub_root so we can stage a large pending-directive and many bulky inbox events (> 512 KiB if not stripped/batched)
            stamp = now()
            sub_rec = dict(sess.get_conversation("sub_root"))
            sub_rec["lifecycle"] = "paused"
            sub_rec["pauseReason"] = "host-pause"
            sub_rec["activeTurnId"] = "turn_big"
            sub_rec["messageCount"] = 1
            big_changes: list[dict[str, Any]] = [
                conversation_change(sub_rec),
                turn_change({
                    "turnId": "turn_big",
                    "conversationId": "sub_root",
                    "requestId": "req_turn_big",
                    "status": "running",
                    "createdAt": stamp,
                }),
                message_change("sub_root", {
                    "index": 0,
                    "role": "assistant",
                    "content": "",
                    "toolCalls": [{"id": "c_unp", "callRef": "cref_unp", "name": "echo", "arguments": "{}"}],
                    "turnId": "turn_big",
                    "requestId": "req_turn_big",
                    "createdAt": stamp,
                }),
                call_change({
                    "callRef": "cref_unp",
                    "callId": "c_unp",
                    "conversationId": "sub_root",
                    "turnId": "turn_big",
                    "name": "echo",
                    "status": "running",
                    "dispatchStarted": False,
                    "createdAt": stamp,
                }),
            ]
            sess.commit_changes(big_changes)

            # Queue 1 pending-directive with requestId + bulky message (directly persisted while paused so c_unp stays unpaired!)
            sess.commit_changes([
                pending_directive_change({
                    "requestId": "req_pd_compact_1",
                    "conversationId": "sub_root",
                    "control": "followUp",
                    "behaviors": [{"type": "message", "content": "HUGE_DIRECTIVE_" + ("D" * 16_000)}],
                    "message": "HUGE_DIRECTIVE_" + ("D" * 16_000),
                    "fingerprint": "fp_pd_1",
                    "status": "queued",
                    "createdAt": stamp,
                })
            ])
            # Queue enough inbox items that even compact tombstones exceed 512 KiB (> 3_000 compact items ~ 600 KiB)!
            # Commit in chunks of 300 so initial setup stays well under 1 MiB per row.
            total_inboxes = 3_100
            for base in range(0, total_inboxes, 300):
                chunk = [
                    inbox_change(
                        "sub_root",
                        {
                            "messageId": f"im_{i:04d}",
                            "toConversationId": "sub_root",
                            "fromConversationId": "main",
                            "source": "monitor",
                            "content": "PAYLOAD_" + ("X" * 200),
                            "data": {"blob": "Y" * 100},
                            "wake": "never",
                            "status": "queued",
                            "createdAt": stamp,
                        },
                    )
                    for i in range(base, min(base + 300, total_inboxes))
                ]
                sess.commit_changes(chunk)

            seq_before_close = sess._journal.seq
            closed_rec = await c_root.terminate()
            assert closed_rec["lifecycle"] == "closed"
            assert sess.conversations.foreground().id == "main"
            assert point_ready(sess._journal.records, journal=sess._journal) is True

            # Verify multi-batch close wrote > 1 journal rows and satisfied all 3 atomicity invariants!
            journal_path = Path(sess._journal.path)
            all_rows = [json.loads(line) for line in journal_path.read_text(encoding="utf-8").splitlines() if line.strip()]
            close_rows = [r for r in all_rows if r["seq"] > seq_before_close]
            assert len(close_rows) >= 2

            # Invariant 1: Batch #1 closes target root AND resets foreground to main
            first_ids = {ch["id"]: ch["value"] for ch in close_rows[0]["changes"]}
            assert first_ids["conversation:sub_root"]["lifecycle"] == "closed"
            assert first_ids["session:meta"]["foregroundConversationId"] == "main"

            # Invariant 2: Unpaired tool receipt conv:sub_root:msg:1 committed in SAME row as messageCount == 2
            msg_rows = [
                r for r in close_rows
                if any(ch["id"] == "conv:sub_root:msg:1" for ch in r["changes"])
            ]
            assert len(msg_rows) == 1
            msg_row_map = {ch["id"]: ch["value"] for ch in msg_rows[0]["changes"]}
            assert msg_row_map["conversation:sub_root"]["messageCount"] == 2

            # Invariant 3: safePoint (point:*) appears ONLY in final batch
            for r in close_rows[:-1]:
                assert not any(ch["id"].startswith("point:") for ch in r["changes"])
            assert any(ch["id"].startswith("point:") for ch in close_rows[-1]["changes"])

            # Verify compact tombstones stripped bulky payloads while preserving identity keys
            pd_tomb = sess._journal.records[pending_directive_key("sub_root", "req_pd_compact_1")]
            assert pd_tomb["status"] == "cancelled"
            assert "behaviors" not in pd_tomb and "message" not in pd_tomb
            assert pd_tomb["requestId"] == "req_pd_compact_1"
            im_tomb = sess._journal.records[inbox_key("sub_root", "im_0000")]
            assert im_tomb["status"] == "cancelled"
            assert "content" not in im_tomb and "data" not in im_tomb
            assert im_tomb["messageId"] == "im_0000" and im_tomb["source"] == "monitor"

            # --- Reparent full-subtree closing barrier: root -> A -> B -> C while C is closing ---
            await sess.conversations.create(profile_id="main", parent_id="main", conversation_id="A")
            await sess.conversations.create(profile_id="main", parent_id="A", conversation_id="B")
            await sess.conversations.create(profile_id="main", parent_id="B", conversation_id="C")
            await sess.conversations.create(profile_id="main", parent_id="main", conversation_id="OTHER")
            sess._closing_conversations["C"] = 1
            try:
                with pytest.raises(ServiceError) as exc_rep_sub:
                    await sess.conversations.reparent("A", "OTHER")
                assert exc_rep_sub.value.code == "conversation-closed" and exc_rep_sub.value.status == 409
            finally:
                sess._closing_conversations.pop("C", None)
            # Reparenting closed sub_root still yields 409 invalid-reparent
            with pytest.raises(ServiceError) as exc_rep_closed:
                await sess.conversations.reparent("sub_root", "OTHER")
            assert exc_rep_closed.value.code == "invalid-reparent" and exc_rep_closed.value.status == 409

            # --- Simulated mid-close crash recovery sweep on already-'closed' conversation ---
            await sess.conversations.create(profile_id="main", parent_id="main", conversation_id="half_closed")
            hc = dict(sess.get_conversation("half_closed"))
            hc["lifecycle"] = "closed"
            hc["closedAt"] = stamp
            hc["activeTurnId"] = "t_hc"
            hc["stagedEvents"] = [{"event": "route_handoff", "content": "dirty"}]
            hc["messageCount"] = 1
            sm = dict(sess._journal.records["session:meta"])
            sm["foregroundConversationId"] = "half_closed"
            # Also test ephemeral root guard: corrupt root retention to ephemeral + active turn
            root_c = dict(sess.get_conversation("main"))
            root_c["retention"] = "ephemeral"
            root_c["lifecycle"] = "active"
            root_c["activeTurnId"] = "t_root_crash"
            sess.commit_changes([
                {"id": "session:meta", "value": sm},
                conversation_change(hc),
                conversation_change(root_c),
                turn_change({
                    "turnId": "t_root_crash",
                    "conversationId": "main",
                    "requestId": "r_root_crash",
                    "status": "running",
                    "createdAt": stamp,
                }),
                turn_change({
                    "turnId": "t_hc",
                    "conversationId": "half_closed",
                    "requestId": "r_hc",
                    "status": "running",
                    "createdAt": stamp,
                }),
                message_change("half_closed", {
                    "index": 0,
                    "role": "assistant",
                    "content": "",
                    "toolCalls": [{"id": "hc_tc", "callRef": "hc_cref", "name": "echo", "arguments": "{}"}],
                    "turnId": "t_hc",
                    "requestId": "r_hc",
                    "createdAt": stamp,
                }),
                call_change({
                    "callRef": "hc_cref",
                    "callId": "hc_tc",
                    "conversationId": "half_closed",
                    "turnId": "t_hc",
                    "name": "echo",
                    "status": "running",
                    "dispatchStarted": False,
                    "interactionId": "hc_int",
                    "createdAt": stamp,
                }),
                interaction_change({
                    "interactionId": "hc_int",
                    "sessionId": "batched",
                    "kind": "tool_approval",
                    "conversationId": "half_closed",
                    "turnId": "t_hc",
                    "callRef": "hc_cref",
                    "payload": {"toolName": "echo"},
                    "status": "pending",
                    "createdAt": stamp,
                    "expiresAt": "2099-01-01T00:00:00Z",
                }),
                attempt_change({
                    "requestRef": "hc_req",
                    "number": 1,
                    "status": "pending",
                    "conversationId": "half_closed",
                    "purpose": "turn",
                    "model": "prov/fast",
                    "createdAt": stamp,
                }),
                pending_directive_change({
                    "requestId": "hc_pd",
                    "conversationId": "half_closed",
                    "control": "followUp",
                    "behaviors": [{"type": "message", "content": "BIG_BODY"}],
                    "status": "queued",
                    "createdAt": stamp,
                }),
                inbox_change("half_closed", {
                    "messageId": "hc_im",
                    "toConversationId": "half_closed",
                    "source": "test",
                    "content": "BIG_INBOX",
                    "wake": "never",
                    "status": "queued",
                    "createdAt": stamp,
                }),
                delegation_change({
                    "delegationRef": "hc_del",
                    "delegatorConversationId": "main",
                    "delegatorTurnId": "t_root_crash",
                    "targetConversationId": "half_closed",
                    "targetTurnId": "t_hc",
                    "kind": "delegate",
                    "status": "running",
                    "createdAt": stamp,
                }),
            ])
            assert point_ready(sess._journal.records, journal=sess._journal) is False
            await sess.close()

            sess_rec = await srv.open_session("batched")
            rec_res = await sess_rec.recover()
            assert "half_closed" in rec_res["recoveredConversations"]
            assert point_ready(sess_rec._journal.records, journal=sess_rec._journal) is True
            # Root conversation MUST NEVER auto-close even if marked ephemeral!
            assert sess_rec.get_conversation("main")["lifecycle"] == "idle"
            # Foreground reset to main
            assert sess_rec.conversations.foreground().id == "main"
            # Closed conversation fully swept
            hc_after = sess_rec.get_conversation("half_closed")
            assert hc_after["lifecycle"] == "closed"
            assert hc_after["stagedEvents"] == []
            assert "activeTurnId" not in hc_after
            assert hc_after["messageCount"] == 2
            assert sess_rec._journal.records["interaction:hc_int"]["status"] == "cancelled"
            assert sess_rec._journal.records["delegation:hc_del"]["status"] == "closed"
            assert sess_rec._journal.records[pending_directive_key("half_closed", "hc_pd")]["status"] == "cancelled"
            assert "behaviors" not in sess_rec._journal.records[pending_directive_key("half_closed", "hc_pd")]
            assert sess_rec._journal.records[inbox_key("half_closed", "hc_im")]["status"] == "cancelled"
            assert "content" not in sess_rec._journal.records[inbox_key("half_closed", "hc_im")]
            await sess_rec.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 4. Strict OpenAI COMPACTION_PLAN_SCHEMA & Compaction Prefix Budget Fitting
# ---------------------------------------------------------------------------


def test_strict_compaction_schema_and_prefix_budget_fitting(tmp_path: Path) -> None:
    # 1) Schema structure & validator unit checks
    assert COMPACTION_PLAN_SCHEMA["additionalProperties"] is False
    assert COMPACTION_PLAN_SCHEMA["required"] == ["spans"]
    span_schema = COMPACTION_PLAN_SCHEMA["properties"]["spans"]["items"]
    assert span_schema["additionalProperties"] is False
    assert span_schema["required"] == ["action", "startUnitId", "endUnitId", "summary", "preservedRefs"]
    assert span_schema["properties"]["summary"] == {"type": ["string", "null"]}
    assert span_schema["properties"]["preservedRefs"] == {
        "anyOf": [{"type": "array", "items": {"type": "string"}}, {"type": "null"}]
    }

    valid_plan = {
        "spans": [
            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_1", "summary": "S", "preservedRefs": None},
            {"action": "keep", "startUnitId": "u_2", "endUnitId": "u_2", "summary": None, "preservedRefs": []},
        ]
    }
    assert argument_violation(COMPACTION_PLAN_SCHEMA, valid_plan) is None
    # Missing required key or extra property rejected
    assert argument_violation(COMPACTION_PLAN_SCHEMA, {
        "spans": [{"action": "keep", "startUnitId": "u_1", "endUnitId": "u_1"}]
    }) is not None
    assert argument_violation(COMPACTION_PLAN_SCHEMA, {
        "spans": [{"action": "keep", "startUnitId": "u_1", "endUnitId": "u_1", "summary": None, "preservedRefs": None, "extra": 1}]
    }) is not None

    # validate_and_materialize_compaction_plan accepts preservedRefs: None & [] on both keep and compact,
    # rejects whitespace summary on compact
    sample_msgs = [
        {"index": 0, "role": "user", "content": "A" * 600},
        {"index": 1, "role": "assistant", "content": "B" * 600},
    ]
    v_ok, err_ok = validate_and_materialize_compaction_plan(
        plan=valid_plan, messages=sample_msgs, existing_view=None, snapshot_seq=5, created_at=now()
    )
    assert v_ok is not None and err_ok is None
    v_bad, err_bad = validate_and_materialize_compaction_plan(
        plan={"spans": [{"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "   ", "preservedRefs": []}]},
        messages=sample_msgs,
        existing_view=None,
        snapshot_seq=5,
        created_at=now(),
    )
    assert v_bad is None and err_bad == "empty-compact-summary"

    # 2) Compaction prefix budget fitting ([u_1..u_k] compacted, tail kept) AND [u_1] too large -> zero model call
    async def run() -> None:
        comp_reqs: list[dict[str, Any]] = []

        def script(req: dict[str, Any]) -> dict[str, Any]:
            last = str(req["payload"]["messages"][-1]["content"])
            if "<context_units>" in last:
                comp_reqs.append(req)
                uids = re.findall(r"^- ([uc]_\d+)\b", last, flags=re.MULTILINE)
                return {
                    "text": json.dumps({
                        "spans": [
                            {"action": "compact", "startUnitId": uids[0], "endUnitId": uids[-1], "summary": "prefix-sum", "preservedRefs": None}
                        ]
                    }),
                    "stop": "stop",
                }
            return {"text": "R" * 1_200, "stop": "stop"}

        # Main model has large 64k window; compaction model has tiny 3_000 context / 500 maxOutput -> ~2_500 availableInputTokens
        prov = _multi_provider(extra_models=[
            {"id": "tiny-comp", "contextTokens": 3_000, "maxOutputTokens": 500},
            {"id": "micro-comp", "contextTokens": 600, "maxOutputTokens": 200},
        ])
        prof = define_profile(
            id="main",
            instructions="prefix fit",
            models={"default": "prov/fast", "allowed": ["prov/fast"]},
            context={"compaction": {"model": "prov/tiny-comp", "maxOutputTokens": 500}},
        )
        proto = MockProtocol(script)
        srv = create_agent_server(data_dir=tmp_path, providers=[prov], profiles=[prof], protocol=proto)
        try:
            sess = await srv.create_session(profile_id="main")
            # Build 4 bulky turns (8 messages = ~8 units, total >> 2500 tokens, while u_1..u_k fits <= 2500!)
            for i in range(4):
                await sess.submit(f"TURN_{i}_" + ("M" * 2_400))
                await sess.when_idle()

            # Case A: Partial prefix [u_1..u_k] fits in prov/tiny-comp (1 <= k < 8)
            cv = await sess.compact("main")
            assert cv is not None
            assert len(comp_reqs) == 1
            assert cv["coveredThroughMsgIndex"] < len(sess.messages("main")) - 1
            # Tail messages after coveredThroughMsgIndex remain verbatim in active window
            from solaris_agent.runtime.context.units import project_effective_messages
            eff_msgs = project_effective_messages(sess.messages("main"), cv)
            assert any("TURN_3_" in str(m.get("content", "")) for m in eff_msgs)

            # Case B: Even [u_1] alone exceeds micro-comp (available ~400 tokens) -> ZERO model call!
            watch = sess.watch()
            await asyncio.wait_for(watch.__anext__(), timeout=2.0)  # snapshot
            prof_micro = define_profile(
                id="main",
                instructions="prefix fit",
                models={"default": "prov/fast", "allowed": ["prov/fast"]},
                context={"compaction": {"model": "prov/micro-comp", "maxOutputTokens": 200}},
            )
            await srv.update_surface(profiles=[prof_micro])
            # Add a huge fresh conversation with a single giant u_1 (> 2000 tokens)
            h_big = await sess.conversations.create(profile_id="main", parent_id="main", conversation_id="giant_u1")
            await h_big.submit("G" * 9_000)
            await sess.when_idle()
            before_comp_calls = len(comp_reqs)
            cv_fail = await h_big.compact()
            assert cv_fail is None
            assert len(comp_reqs) == before_comp_calls  # ZERO model call!
            settled_ev = None
            for _ in range(15):
                ev = await asyncio.wait_for(watch.__anext__(), timeout=1.0)
                if ev["type"] == "compaction_settled" and ev.get("conversationId") == "giant_u1":
                    settled_ev = ev
                    break
            assert settled_ev is not None
            assert settled_ev["status"] == "failed"
            assert settled_ev["reason"] == "compaction-input-too-large"
            assert settled_ev["compacted"] is False

            await watch.aclose()
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 5. Strict O(1) Confirmed Calibration + Omitting Profile.context.compaction
# ---------------------------------------------------------------------------


def test_o1_confirmed_calibration_anti_poisoning_warm_cold_rewind_and_no_compaction(tmp_path: Path) -> None:
    async def run() -> None:
        prov = {
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://api.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "cal", "contextTokens": 40_000, "maxOutputTokens": 2_000}],
        }
        bhash = model_binding_hash("prov/cal", prov, prov["models"][0])

        class CustomCalProtocol:
            def __init__(self) -> None:
                self.step = 0
                self.requests: list[dict[str, Any]] = []

            async def stream(self, req: dict[str, Any]):
                self.requests.append(req)
                self.step += 1
                last = str(req["payload"]["messages"][-1]["content"])
                if "<context_units>" in last:
                    uids = re.findall(r"^- ([uc]_\d+)\b", last, flags=re.MULTILINE)
                    plan = json.dumps({
                        "spans": [
                            {"action": "compact", "startUnitId": uids[0], "endUnitId": uids[-1], "summary": "S", "preservedRefs": None}
                        ]
                    })
                    yield {"type": "usage", "usage": {"input": 100, "output": 20}, "finalFields": ["input", "output"]}
                    yield {"type": "result", "text": plan, "blocks": [{"type": "text", "text": plan}], "stop": "stop", "usage": {"input": 100, "output": 20}}
                    return

                if self.step == 1:
                    # Unconfirmed input (finalFields only ["output"]) -> MUST be ignored (ratio stays 1.0)!
                    yield {"type": "usage", "usage": {"input": 18_000, "output": 20}, "finalFields": ["output"]}
                    yield {"type": "result", "text": "s1", "blocks": [{"type": "text", "text": "s1"}], "stop": "stop", "usage": {"input": 18_000, "output": 20}, "finalFields": ["output"]}
                elif self.step == 2:
                    # Confirmed input (finalFields includes "input") -> ratio > 1.5!
                    yield {"type": "usage", "usage": {"input": 15_000, "output": 20}, "finalFields": ["input", "output"]}
                    yield {"type": "result", "text": "s2", "blocks": [{"type": "text", "text": "s2"}], "stop": "stop", "usage": {"input": 15_000, "output": 20}, "finalFields": ["input", "output"]}
                else:
                    # Same-view confirmed actualInput <= rawEst -> ratio MUST drop back to 1.0!
                    yield {"type": "usage", "usage": {"input": 4_500, "output": 20}, "finalFields": ["input", "output"]}
                    yield {"type": "result", "text": "s3", "blocks": [{"type": "text", "text": "s3"}], "stop": "stop", "usage": {"input": 4_500, "output": 20}, "finalFields": ["input", "output"]}

        # Omitting Profile.context.compaction disables ALL auto-compaction
        prof = define_profile(id="agent", instructions="cal", models={"default": "prov/cal"})
        proto = CustomCalProtocol()
        srv = create_agent_server(data_dir=tmp_path, providers=[prov], profiles=[prof], protocol=proto)
        try:
            sess = await srv.create_session(profile_id="agent", session_id="cal_sess")
            main = sess.conversations.get("main")

            # Turn 1: rawEst >= 4096, unconfirmed input -> ratio MUST stay 1.0
            await main.submit("U" * 16_000)
            await sess.when_idle()
            assert resolve_input_token_calibration_ratio(sess._journal, "main", "prov/cal", bhash, None) == 1.0

            # Turn 2: confirmed input 15_000 > rawEst (~5_500) -> ratio == 2.5 (clamped)
            await main.submit("step 2")
            await sess.when_idle()
            r_high = resolve_input_token_calibration_ratio(sess._journal, "main", "prov/cal", bhash, None)
            assert r_high > 1.8
            sp_high = sess.safe_points()[-1]["pointId"]

            # Turn 3: same view, newer confirmed input 4_500 <= rawEst -> ratio drops back to 1.0!
            await main.submit("step 3")
            await sess.when_idle()
            assert resolve_input_token_calibration_ratio(sess._journal, "main", "prov/cal", bhash, None) == 1.0

            # Rewind back to sp_high -> O(1) slot restored to r_high!
            await sess.rewind(point_id=sp_high)
            r_rewound = resolve_input_token_calibration_ratio(sess._journal, "main", "prov/cal", bhash, None)
            assert r_rewound == pytest.approx(r_high)

            # Simulate late pre-compaction request finishing AFTER explicit manual compact()!
            stamp = now()
            pre_comp_req_ref = "req_old_pre_comp"
            sess.commit_accounting_changes([
                request_change({
                    "requestRef": pre_comp_req_ref,
                    "purpose": "turn",
                    "owner": {"conversationId": "main", "turnId": "t_old"},
                    "model": "prov/cal",
                    "provider": "prov",
                    "estimatedInputTokens": 6_000,
                    "modelBindingHash": bhash,
                    "budget": {"availableInputTokens": 38_000},
                    "createdAt": stamp,
                })
            ])
            # Explicit manual compact() STILL works even when Profile.context.compaction is omitted!
            cv = await main.compact()
            assert cv is not None
            assert resolve_input_token_calibration_ratio(sess._journal, "main", "prov/cal", bhash, cv) == 1.0

            # Now late attempt for pre_comp_req_ref commits AFTER compaction!
            sess.commit_accounting_changes([
                attempt_change({
                    "requestRef": pre_comp_req_ref,
                    "number": 1,
                    "status": "succeeded",
                    "conversationId": "main",
                    "turnId": "t_old",
                    "purpose": "turn",
                    "model": "prov/cal",
                    "usage": {"input": 15_000, "output": 10},
                    "finalFields": ["input", "output"],
                    "createdAt": stamp,
                    "finishedAt": stamp,
                })
            ])
            # Because pre_comp_req_ref was frozen BEFORE compaction, calibration ratio MUST stay 1.0!
            assert resolve_input_token_calibration_ratio(sess._journal, "main", "prov/cal", bhash, cv) == 1.0

            # Warm open vs Cold open (delete index/) parity check!
            journal_idx_dir = Path(sess._journal.path).parent / "index"
            await sess.close()

            sess_warm = await srv.open_session("cal_sess")
            warm_ratio = resolve_input_token_calibration_ratio(
                sess_warm._journal, "main", "prov/cal", bhash, sess_warm._journal.records.get("conv:main:compaction")
            )
            await sess_warm.close()

            if journal_idx_dir.exists():
                shutil.rmtree(journal_idx_dir)
            sess_cold = await srv.open_session("cal_sess")
            cold_ratio = resolve_input_token_calibration_ratio(
                sess_cold._journal, "main", "prov/cal", bhash, sess_cold._journal.records.get("conv:main:compaction")
            )
            assert warm_ratio == cold_ratio == 1.0
            await sess_cold.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 6. Tightened is_context_overflow, recall_context pre-send budget check,
#    and sideband on_complete exception safety
# ---------------------------------------------------------------------------


def test_tightened_context_overflow_classifier() -> None:
    # Global exclusions override even high-confidence phrases
    assert _message_indicates_context_overflow("maximum context length per minute exceeded") is False
    assert _message_indicates_context_overflow("prompt is too long: max_output_tokens limit") is False
    assert _message_indicates_context_overflow("context length exceeded (tpm quota)") is False
    assert _message_indicates_context_overflow("request too large: rpm exceeded") is False

    # Size phrases require token / context / prompt evidence
    assert _message_indicates_context_overflow("Request size exceeds 10MB body limit") is False
    assert _message_indicates_context_overflow("Request exceeds the maximum size of 4 MiB") is False
    assert _message_indicates_context_overflow("Request size exceeds prompt token limit") is True
    assert _message_indicates_context_overflow("Request exceeds the maximum size for context window") is True

    # Real context overflow & structured error codes still match
    assert _message_indicates_context_overflow("maximum context length is 8192 tokens") is True
    err_struct = _non_2xx_error(
        400,
        {"code": "context_length_exceeded", "message": "per minute"},
        None,
        0.0,
        None,
    )
    assert err_struct.code == "context-overflow"


def test_recall_presend_budget_fallback_and_sideband_on_complete_throw(tmp_path: Path) -> None:
    async def run() -> None:
        recall_calls = {"n": 0}

        def script(req: dict[str, Any]) -> dict[str, Any]:
            last = str(req["payload"]["messages"][-1]["content"])
            if "<context_units>" in last:
                uids = re.findall(r"^- ([uc]_\d+)\b", last, flags=re.MULTILINE)
                return {
                    "text": json.dumps({
                        "spans": [
                            {"action": "compact", "startUnitId": uids[0], "endUnitId": uids[1], "summary": "Short", "preservedRefs": None},
                            {"action": "keep", "startUnitId": uids[2], "endUnitId": uids[-1], "summary": None, "preservedRefs": None},
                        ]
                    }),
                    "stop": "stop",
                }
            if "Recall synthesis request" in last:
                recall_calls["n"] += 1
                return {"text": "SHOULD_NOT_BE_CALLED", "stop": "stop"}
            if "trigger-recall" in last and not any(m.get("role") == "tool" for m in req["payload"]["messages"]):
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{
                        "id": "rc_1",
                        "name": "recall_context",
                        "arguments": json.dumps({"startUnitId": "u_1", "endUnitId": "u_2", "question": "Summarize?"}),
                    }],
                }
            return {"text": "done", "stop": "stop"}

        # Small model (availableInputTokens = 3_000) so > 12_000 char verbatim recall (~4_000+ tokens) exceeds budget!
        prov = {
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://api.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [
                {"id": "big", "contextTokens": 64_000, "maxOutputTokens": 4_096},
                {"id": "small", "contextTokens": 4_000, "maxOutputTokens": 1_000},
            ],
        }
        prof = define_profile(
            id="main",
            instructions="recall",
            models={"default": "prov/big", "allowed": ["prov/big", "prov/small"]},
            context={"compaction": {}, "recall": {"synthesis": True}},
        )
        proto = MockProtocol(script)
        srv = create_agent_server(data_dir=tmp_path, providers=[prov], profiles=[prof], protocol=proto)
        try:
            sess = await srv.create_session(profile_id="main")
            # Turn 1 creates > 14_000 chars (> INLINE_RECALL_MAX_CHARS)
            await sess.submit("ARCHIVE_" + ("A" * 15_000))
            await sess.when_idle()
            await sess.submit("second turn")
            await sess.when_idle()
            cv = await sess.compact("main")
            assert cv is not None

            # Switch to prov/small so recall synthesis payload (> 5000 tokens) exceeds availableInputTokens (~3000)
            await sess.conversations.configure("main", model="prov/small")
            await sess.submit("trigger-recall")
            await sess.when_idle()

            # Zero recall LLM requests were sent; tool receipt fell back smoothly to verbatim / p1.!
            assert recall_calls["n"] == 0
            tool_msgs = [m for m in sess.messages("main") if m.get("role") == "tool" and m.get("name") == "recall_context"]
            assert len(tool_msgs) == 1
            parsed_rc = json.loads(tool_msgs[0]["content"])
            assert parsed_rc["mode"] == "verbatim"

            # Sideband on_complete throwing exception MUST preserve committed request.result + attempt(succeeded)
            # AND keep point_ready() == True!
            def _boom(_res: dict[str, Any], _commit: Any) -> None:
                raise RuntimeError("on_complete crashed")

            before_attempts = {k for k in sess._journal.records if k.startswith("attempt:")}
            with pytest.raises(RuntimeError, match="on_complete crashed"):
                await sess.conversations.get("main").sideband(directive_prompt="ping", on_complete=_boom)

            new_attempts = [sess._journal.records[k] for k in sess._journal.records if k.startswith("attempt:") and k not in before_attempts]
            assert len(new_attempts) == 1
            assert new_attempts[0]["status"] == "succeeded"
            req_ref = new_attempts[0]["requestRef"]
            assert isinstance(sess._journal.records[f"request:{req_ref}"].get("result"), dict)
            assert point_ready(sess._journal.records, journal=sess._journal) is True
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_pillar4_extra_edges_queued_pd_drain_fallback_idempotency_and_failed_confirmed_cal(tmp_path: Path) -> None:
    async def run() -> None:
        # 1) Queued followUp with soon-to-be-retired model drains cleanly via binding_fallback instead of deadlocking,
        #    AND compact cancel tombstones preserve directive/post_event requestId idempotency & conflict detection.
        turn1_entered = asyncio.Event()
        turn1_gate = asyncio.Event()

        async def _slow_step(_args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            turn1_entered.set()
            await turn1_gate.wait()
            return {"ok": True}

        slow_t = define_tool(
            name="slow_t",
            description="slow",
            parameters={"type": "object", "properties": {}},
            execute=_slow_step,
        )
        prof = define_profile(
            id="main",
            instructions="edge",
            tools=["slow_t"],
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/pro"]},
        )

        def script(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            last = str(msgs[-1].get("content", ""))
            if "start-slow" in last and not any(m.get("role") == "tool" for m in msgs):
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "s1", "name": "slow_t", "arguments": "{}"}],
                }
            return {"text": f"ok-on-{req['payload']['model']}", "stop": "stop"}

        proto = MockProtocol(script)
        srv = create_agent_server(
            data_dir=tmp_path / "drain",
            providers=[_multi_provider(fast_efforts=["low"])],
            profiles=[prof],
            registered_tools=[slow_t],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("start-slow")
            await asyncio.wait_for(turn1_entered.wait(), timeout=2.0)

            # Queue followUp targeting prov/pro + effort high while Turn 1 is active
            await sess.directive(
                "followUp",
                [
                    {"type": "model", "model": "prov/pro"},
                    {"type": "effort", "effort": "high"},
                    {"type": "message", "content": "queued-after-retire"},
                ],
                request_id="req_q_retire",
            )
            # Retire prov/pro before Turn 1 finishes!
            prof_fast_only = define_profile(
                id="main",
                instructions="edge",
                tools=["slow_t"],
                models={"default": "prov/fast", "allowed": ["prov/fast"]},
            )
            await srv.update_surface(
                providers=[_multi_provider(include_pro=False, fast_efforts=["low"])],
                profiles=[prof_fast_only],
            )
            turn1_gate.set()
            await sess.when_idle(timeout_s=5.0)
            # Turn 2 drained smoothly onto prov/fast with Tier 2 effort "low"!
            assert sess.turns("main")[-1]["output"] == "ok-on-fast"
            assert sess.get_conversation("main")["activeBinding"]["model"] == "prov/fast"
            assert sess.get_conversation("main")["activeBinding"]["effort"] == "low"

            # Verify compact cancel tombstones preserve requestId idempotency & conflict on post_event
            child = await sess.conversations.create(profile_id="main", parent_id="main", conversation_id="c_idem")
            pe1 = await sess.post_to_inbox(
                source="timer",
                content="HUGE_EVENT_" + ("E" * 8_000),
                conversation_id="c_idem",
                wake="never",
                request_id="pe_req_1",
            )
            assert pe1["replayed"] is False
            await child.terminate()
            # Compact tombstone stripped content
            tomb = sess._journal.records[inbox_key("c_idem", pe1["messageId"])]
            assert tomb["status"] == "cancelled" and "content" not in tomb
            # Closed target rejects new post_event with 409 target-closed
            with pytest.raises(ServiceError) as exc_tc:
                await sess.post_to_inbox(
                    source="timer",
                    content="HUGE_EVENT_" + ("E" * 8_000),
                    conversation_id="c_idem",
                    wake="never",
                    request_id="pe_req_new",
                )
            assert exc_tc.value.code == "target-closed" and exc_tc.value.status == 409
            await sess.close()
        finally:
            await srv.close()

        # 2) Failed attempt WITH finalized "input" still enters O(1) calibration slot,
        #    and omitting Profile.context.compaction produces ZERO auto-compaction on >= 0.75 & upstream overflow.
        prov_nc = {
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://api.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "cal", "contextTokens": 20_000, "maxOutputTokens": 2_000}],
        }
        bhash_nc = model_binding_hash("prov/cal", prov_nc, prov_nc["models"][0])
        comp_seen = {"n": 0}

        class FailConfirmedProto:
            def __init__(self) -> None:
                self.n = 0

            async def stream(self, req: dict[str, Any]):
                last = str(req["payload"]["messages"][-1]["content"])
                if "<context_units>" in last:
                    comp_seen["n"] += 1
                self.n += 1
                if self.n == 1:
                    # Confirmed input before mid-stream failure!
                    yield {"type": "usage", "usage": {"input": 10_000}, "finalFields": ["input"]}
                    raise ModelError("invalid-request", retryable=False)
                if self.n == 2:
                    yield {"type": "usage", "usage": {"input": 10_000, "output": 20}, "finalFields": ["input", "output"]}
                    yield {"type": "result", "text": "ok", "blocks": [{"type": "text", "text": "ok"}], "stop": "stop", "usage": {"input": 10_000, "output": 20}, "finalFields": ["input", "output"]}
                    return
                raise ModelError("context-overflow", retryable=False)

        prof_nc = define_profile(id="nc", instructions="no comp", models={"default": "prov/cal"})
        srv_nc = create_agent_server(
            data_dir=tmp_path / "nc",
            providers=[prov_nc],
            profiles=[prof_nc],
            protocol=FailConfirmedProto(),
        )
        try:
            s_nc = await srv_nc.create_session(profile_id="nc")
            await s_nc.submit("X" * 16_000)
            await s_nc.when_idle()
            assert s_nc.turns("main")[-1]["status"] == "failed"
            # Failed attempt with finalized "input" WAS accepted into O(1) calibration slot!
            ratio_after_fail = resolve_input_token_calibration_ratio(s_nc._journal, "main", "prov/cal", bhash_nc, None)
            assert ratio_after_fail > 1.5

            # Crossing 0.75 watermark + receiving upstream context-overflow trigger ZERO auto-compaction when compaction=None!
            await s_nc.submit("Y" * 10_000)
            await s_nc.when_idle()
            await s_nc.submit("trigger overflow")
            await s_nc.when_idle()
            assert s_nc.turns("main")[-1]["status"] == "failed"
            assert s_nc.turns("main")[-1]["error"]["code"] == "context-overflow"
            assert comp_seen["n"] == 0
            await s_nc.close()
        finally:
            await srv_nc.close()

    asyncio.run(run())

