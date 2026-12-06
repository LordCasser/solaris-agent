"""Targeted adversarial regression suite for v0.19.0 independent review findings (11 items + cross-language checks).

Covers:
- P0-1: ``rebind()`` timeline commit preserves materialized ``activeBinding`` across head ``fork_session()`` and ``rewind()``.
- P0-2: ``paused(implementation-drift)`` with pending HITL (unexpired & offline-expired) under ``resume()`` and ``recover()`` + ``server.close()``.
- P1-1: ``delegation_settled`` flat JSON contract (``targetTurnId``, unpacked ``summary``/``output``/``error``/``pauseReason``, no ``outcome``/``kind``) and ``meta``.
- P1-2: Double ``rewind()`` preserves restored compaction calibration without phantom ``rewind_seq`` barrier.
- P1-3: ``sideband(model=...)`` omitting ``effort`` inherits only when supported by target model and skips fallback on unused original model.
- P1-4 + Cross-check #2: ``update_surface`` cold-drifted guard, sequential double shrink with custom fallback -> reject, and queued PD ``candidate.providers``.
- P1-5: Plain-text model preserves non-empty ``role: "event"`` ``content`` when ``parts`` has image-only blocks.
- P1-6: Multi-batch ``cancel(request_id=...)`` records exact final-batch ``commitSeq`` (matching idempotent replay) and keeps every physical JSONL row ``<= 524,288`` B.
- P2-1: ``is_reserved_tool_name`` reserves entire ``conversation_*`` namespace across tools, profiles, deferred/serial tools, tool groups, overrides, and toolPool.
- P2-2 + Cross-check #5: Drift recovery PD dedup, ``recover()`` preserving ``paused`` delegator's ``queued`` delegations, and ``conversation_delegate`` ``artifactRefs`` validation order.
- Cross-check #1 + #3: ``wait_graph`` drops outbound edges on pause and restores them on resume; ``interrupt(reclaim_queued_inputs=True)`` clears in-memory steer queue.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
import json
from pathlib import Path
from typing import Any

import pytest

from solaris_agent import (
    ServiceError,
    ToolDefinition,
    ToolGroupUpdate,
    create_agent_server,
    define_profile,
    define_tool,
    is_reserved_tool_name,
    use_clock,
)
from solaris_agent.definitions.provider import model_binding_hash
from solaris_agent.records.conversation import (
    conversation_change,
    load_compaction_view,
    message_change,
    pending_directive_change,
    turn_change,
)
from solaris_agent.records.delegation import (
    build_cancelled_delegation_outcome,
    build_completed_delegation_outcome,
    build_delegation_record,
    build_failed_delegation_outcome,
    build_paused_delegation_outcome,
    delegation_change,
    load_all_delegations,
    settle_delegation_record,
)
from solaris_agent.records.runtime_event import build_delegation_settled_event
from solaris_agent.runtime.execution.commit_batches import CLOSE_BATCH_CAP_BYTES
from solaris_agent.runtime.context.messages import provider_tool_receipt_messages
from solaris_agent.runtime.context.selection import resolve_input_token_calibration_ratio
from solaris_agent.runtime.tools.records import call_change
from solaris_agent.util.time import SystemClock, now

from .helpers import MockProtocol


def _provider(models: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://mock.local/v1",
        "auth": {"scheme": "bearer", "credentialRef": "test-key"},
        "models": models,
    }


def _sys_text(req: dict[str, Any]) -> str:
    for m in req["payload"]["messages"]:
        if m.get("role") == "system":
            return str(m.get("content", ""))
    return ""


# ---------------------------------------------------------------------------
# P0-1: rebind() timeline commit preserves materialized activeBinding
# ---------------------------------------------------------------------------


def test_p0_1_rebind_materialization_survives_head_fork_and_rewind(tmp_path: Path) -> None:
    async def run() -> None:
        prov_both = _provider([
            {"id": "m1", "contextTokens": 32_000, "maxOutputTokens": 4_096},
            {"id": "m2", "contextTokens": 32_000, "maxOutputTokens": 4_096},
        ])
        prov_m2_only = _provider([
            {"id": "m2", "contextTokens": 32_000, "maxOutputTokens": 4_096},
        ])

        # 1. Create session with main + child both bound to prov/m1
        srv1 = create_agent_server(
            data_dir=tmp_path / "data",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/m1", "allowed": ["prov/m1", "prov/m2"]},
                    delegation={"allowedProfiles": ["child"], "maxDepth": 2, "maxOpenChildren": 4},
                ),
                define_profile(
                    id="child",
                    instructions="CHILD",
                    models={"default": "prov/m1", "allowed": ["prov/m1", "prov/m2"]},
                ),
            ],
            providers=[prov_both],
            protocol=MockProtocol([{"text": "turn1"}, {"text": "turn2"}]),
        )
        try:
            sess1 = await srv1.create_session(session_id="s-p01", profile_id="root")
            await sess1.create_conversation(profile_id="child", parent_id="main", conversation_id="sub")
            await sess1.submit("hello")
            await sess1.when_idle(timeout_s=5.0)
            assert sess1.get_conversation("main")["activeBinding"]["model"] == "prov/m1"
            assert sess1.get_conversation("sub")["activeBinding"]["model"] == "prov/m1"
            await sess1.close()
        finally:
            await srv1.close()

        # 2. Reopen on surface with only prov/m2; rebind() materializes both conversations onto branch timeline.
        srv2 = create_agent_server(
            data_dir=tmp_path / "data",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/m2", "allowed": ["prov/m2"]},
                    delegation={"allowedProfiles": ["child"], "maxDepth": 2, "maxOpenChildren": 4},
                ),
                define_profile(
                    id="child",
                    instructions="CHILD",
                    models={"default": "prov/m2", "allowed": ["prov/m2"]},
                ),
            ],
            providers=[prov_m2_only],
            binding_fallback="fallback",
            protocol=MockProtocol([{"text": "post-rebind-1"}, {"text": "post-rebind-2"}]),
        )
        try:
            sess2 = await srv2.open_session("s-p01")
            await sess2.rebind()
            assert sess2.get_conversation("main")["activeBinding"]["model"] == "prov/m2"
            assert sess2.get_conversation("sub")["activeBinding"]["model"] == "prov/m2"

            # Path A: immediate head fork_session() MUST preserve materialized prov/m2!
            forked = await srv2.fork_session(source_session_id="s-p01", new_session_id="s-p01-fork")
            assert forked.get_conversation("main")["activeBinding"]["model"] == "prov/m2"
            assert forked.get_conversation("sub")["activeBinding"]["model"] == "prov/m2"
            await forked.close()

            # Path B: advance ONLY main (leaving sub untouched since rebind), then rewind to post-rebind point.
            await sess2.submit("advance 1")
            await sess2.when_idle(timeout_s=5.0)
            sp_after_1 = sess2.safe_points()[-1]["pointId"]

            await sess2.submit("advance 2")
            await sess2.when_idle(timeout_s=5.0)

            await sess2.rewind(point_id=sp_after_1)
            assert sess2.get_conversation("main")["activeBinding"]["model"] == "prov/m2"
            assert sess2.get_conversation("sub")["activeBinding"]["model"] == "prov/m2"
            await sess2.close()
        finally:
            await srv2.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# P0-2: paused(implementation-drift) + pending HITL under resume() & recover()+close()
# ---------------------------------------------------------------------------


def test_p0_2_drifted_paused_pending_hitl_resume_and_recover_close(tmp_path: Path) -> None:
    async def run() -> None:
        prov = _provider([{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}])

        def _make_tool(desc_param: str = "x") -> ToolDefinition:
            return define_tool(
                name="ping",
                description="ping",
                parameters={"type": "object", "properties": {desc_param: {"type": "string"}}},
                execute=lambda _a, _c: "pong",
            )

        def _make_profile() -> Any:
            return define_profile(
                id="root",
                instructions="ROOT",
                models={"default": "prov/fast"},
                tools=["ping"],
                human_interaction={"allowAskUser": True, "askTimeoutMs": 60_000},
            )

        async def _create_drifted_paused_session(data_dir: Path, sid: str) -> str:
            """Create a session that becomes paused(implementation-drift) with an unexpired pending ask_user."""
            ask_emitted = asyncio.Event()

            def _h1(req: dict[str, Any]) -> dict[str, Any]:
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {
                            "id": "call_ask_1",
                            "name": "ask_user",
                            "arguments": json.dumps({"question": "Confirm?"}),
                        }
                    ],
                }

            s1 = create_agent_server(
                data_dir=data_dir,
                profiles=[_make_profile()],
                providers=[prov],
                registered_tools=[_make_tool("x")],
                protocol=MockProtocol(_h1),
            )
            try:
                sess = await s1.create_session(session_id=sid, profile_id="root")
                await sess.submit("need confirm")
                for _ in range(200):
                    pend = sess.interactions.list_pending()
                    if pend:
                        ask_emitted.set()
                        break
                    await asyncio.sleep(0.01)
                assert ask_emitted.is_set()
                iid = sess.interactions.list_pending()[0]["interactionId"]
                # Close abruptly (leaving running turn + pending interaction + unpaired assistant toolCall on disk)
                await sess.close()
            finally:
                await s1.close()

            # Reopen on incompatible surface (changed tool parameter schema -> structural drift) and recover()
            s2 = create_agent_server(
                data_dir=data_dir,
                profiles=[_make_profile()],
                providers=[prov],
                registered_tools=[_make_tool("y")],
                protocol=MockProtocol([]),
            )
            try:
                sess_d = await s2.open_session(sid)
                assert sess_d.implementation_info()["compatible"] is False
                await sess_d.recover()
                rec = sess_d.get_conversation("main")
                assert rec["lifecycle"] == "paused"
                assert rec.get("pauseReason") == "implementation-drift"
                await sess_d.close()
            finally:
                await s2.close()
            return iid

        # Path 1: Reopen on compatible surface -> session.resume("main") MUST NOT call Sampling before HITL settles!
        iid1 = await _create_drifted_paused_session(tmp_path / "p02_resume", "s-res")
        sampled_msgs_path1: list[list[dict[str, Any]]] = []

        def _h_resume(req: dict[str, Any]) -> dict[str, Any]:
            sampled_msgs_path1.append(list(req["payload"]["messages"]))
            return {"text": "resumed-after-hitl", "stop": "stop"}

        s3 = create_agent_server(
            data_dir=tmp_path / "p02_resume",
            profiles=[_make_profile()],
            providers=[prov],
            registered_tools=[_make_tool("x")],
            protocol=MockProtocol(_h_resume),
        )
        try:
            sess_r = await s3.open_session("s-res")
            assert sess_r.implementation_info()["compatible"] is True
            assert sess_r.get_conversation("main")["lifecycle"] == "paused"
            await sess_r.resume(conversation_id="main")
            rec_mid = sess_r.get_conversation("main")
            assert rec_mid["lifecycle"] == "active"
            assert "pauseReason" not in rec_mid
            # Give loop a tick: Sampling MUST NOT fire while ask_user is still pending!
            await asyncio.sleep(0.05)
            assert len(sampled_msgs_path1) == 0
            # Now resolve ask_user -> Sampling fires with properly paired role:"tool" receipt!
            await sess_r.interactions.resolve(iid1, {"answer": "yes-go"})
            await sess_r.when_idle(timeout_s=5.0)
            assert len(sampled_msgs_path1) == 1
            assert any(m.get("role") == "tool" and "yes-go" in str(m.get("content", "")) for m in sampled_msgs_path1[0])
            await sess_r.close()
        finally:
            await s3.close()

        # Path 1b: Reopen on compatible surface after HITL expires offline -> resume() settles expired & pairs BEFORE Sampling!
        await _create_drifted_paused_session(tmp_path / "p02_exp", "s-exp")
        sampled_msgs_exp: list[list[dict[str, Any]]] = []

        def _h_exp(req: dict[str, Any]) -> dict[str, Any]:
            sampled_msgs_exp.append(list(req["payload"]["messages"]))
            return {"text": "continued-after-expiry", "stop": "stop"}

        class _FutureClock(SystemClock):
            def now(self) -> datetime:
                return super().now() + timedelta(seconds=120)

        s3b = create_agent_server(
            data_dir=tmp_path / "p02_exp",
            profiles=[_make_profile()],
            providers=[prov],
            registered_tools=[_make_tool("x")],
            protocol=MockProtocol(_h_exp),
        )
        try:
            use_clock(_FutureClock())
            sess_e = await s3b.open_session("s-exp")
            await sess_e.resume(conversation_id="main")
            await sess_e.when_idle(timeout_s=5.0)
            assert len(sampled_msgs_exp) == 1
            assert any(m.get("role") == "tool" for m in sampled_msgs_exp[0])
            await sess_e.close()
        finally:
            use_clock(SystemClock())
            await s3b.close()

        # Path 2: Reopen on compatible surface -> session.recover() transitions paused -> active & clears pauseReason;
        # immediate server.close() MUST NOT leak unhandled ServiceError('session-closed') task exceptions!
        await _create_drifted_paused_session(tmp_path / "p02_recover", "s-rec")
        unhandled: list[dict[str, Any]] = []
        loop = asyncio.get_running_loop()
        orig_handler = loop.get_exception_handler()
        loop.set_exception_handler(lambda _l, ctx: unhandled.append(ctx))
        s4 = create_agent_server(
            data_dir=tmp_path / "p02_recover",
            profiles=[_make_profile()],
            providers=[prov],
            registered_tools=[_make_tool("x")],
            protocol=MockProtocol([{"text": "should-not-run"}]),
        )
        try:
            sess_rec = await s4.open_session("s-rec")
            await sess_rec.recover()
            rec_after = sess_rec.get_conversation("main")
            assert rec_after["lifecycle"] == "active"
            assert "pauseReason" not in rec_after
            assert "pauseNote" not in rec_after
            await asyncio.sleep(0.02)
            await s4.close()
            await asyncio.sleep(0.05)
            assert unhandled == [], f"Unexpected unhandled task exceptions on close: {unhandled}"
        finally:
            loop.set_exception_handler(orig_handler)
            await s4.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# P1-1: delegation_settled flat JSON contract + meta
# ---------------------------------------------------------------------------


def test_p1_1_delegation_settled_flat_json_and_meta() -> None:
    stamp = now()
    base = build_delegation_record(
        delegation_ref="dref_1",
        delegator_conversation_id="main",
        delegator_turn_id="turn_p",
        target_conversation_id="child",
        kind="delegate",
        status="running",
        target_turn_id="turn_c",
        created_at=stamp,
    )

    # Completed plain-text
    d_ok = settle_delegation_record(
        base,
        status="completed",
        outcome=build_completed_delegation_outcome(output="hello summary", is_structured_submit=False),
        settled_at=stamp,
    )
    ev_ok = build_delegation_settled_event(delegation=d_ok, created_at=stamp)
    p_ok = json.loads(ev_ok["content"])
    assert p_ok == {
        "delegationRef": "dref_1",
        "targetConversationId": "child",
        "targetTurnId": "turn_c",
        "status": "completed",
        "summary": "hello summary",
    }
    assert "outcome" not in p_ok and "kind" not in p_ok
    assert ev_ok["meta"] == {
        "delegationRef": "dref_1",
        "targetConversationId": "child",
        "targetTurnId": "turn_c",
        "status": "completed",
    }

    # Completed structured output (falsy 0 preserved!)
    d_struct = settle_delegation_record(
        base,
        status="completed",
        outcome=build_completed_delegation_outcome(output=0, is_structured_submit=True, summary_text="zero"),
        settled_at=stamp,
    )
    p_struct = json.loads(build_delegation_settled_event(delegation=d_struct, created_at=stamp)["content"])
    assert p_struct["output"] == 0
    assert p_struct["summary"] == "zero"
    assert "outcome" not in p_struct and "kind" not in p_struct

    # Paused queued delegation (targetTurnId=None, pauseReason present in content & meta)
    d_queued = build_delegation_record(
        delegation_ref="dref_2",
        delegator_conversation_id="main",
        delegator_turn_id="turn_p",
        target_conversation_id="child",
        kind="delegate",
        status="queued",
        target_turn_id=None,
        created_at=stamp,
    )
    d_paused = settle_delegation_record(
        d_queued,
        status="paused",
        pause_reason="user_interrupt",
        outcome=build_paused_delegation_outcome("user_interrupt"),
        settled_at=stamp,
    )
    ev_paused = build_delegation_settled_event(delegation=d_paused, created_at=stamp)
    p_paused = json.loads(ev_paused["content"])
    assert p_paused == {
        "delegationRef": "dref_2",
        "targetConversationId": "child",
        "targetTurnId": None,
        "status": "paused",
        "pauseReason": "user_interrupt",
    }
    assert ev_paused["meta"]["targetTurnId"] is None
    assert ev_paused["meta"]["pauseReason"] == "user_interrupt"

    # Failed
    d_fail = settle_delegation_record(
        base,
        status="failed",
        outcome=build_failed_delegation_outcome("model-error", "boom"),
        settled_at=stamp,
    )
    p_fail = json.loads(build_delegation_settled_event(delegation=d_fail, created_at=stamp)["content"])
    assert p_fail["error"] == {"code": "model-error", "message": "boom"}
    assert "outcome" not in p_fail and "kind" not in p_fail


# ---------------------------------------------------------------------------
# P1-2: Double rewind preserves compaction calibration without phantom barrier
# ---------------------------------------------------------------------------


def test_p1_2_double_rewind_preserves_compaction_calibration_without_phantom_barrier(tmp_path: Path) -> None:
    async def run() -> None:
        prov = _provider([{"id": "fast", "contextTokens": 128_000, "maxOutputTokens": 4_096}])
        large_text = "x" * 20_000  # ~5,000+ estimated tokens (>= 4,096 min rawEst threshold)

        def _handler(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            last_user = next((str(m.get("content", "")) for m in reversed(msgs) if m.get("role") == "user"), "")
            if "<context_units>" in last_user:
                import re
                uids = re.findall(r"^- ([uc]_\d+)\b", last_user, flags=re.MULTILINE)
                spans = [
                    {
                        "action": "compact",
                        "startUnitId": uids[0],
                        "endUnitId": uids[0],
                        "summary": f"compacted-{len(uids)}",
                        "preservedRefs": None,
                    }
                ]
                if len(uids) > 1:
                    spans.append(
                        {
                            "action": "keep",
                            "startUnitId": uids[1],
                            "endUnitId": uids[-1],
                            "summary": None,
                            "preservedRefs": None,
                        }
                    )
                return {
                    "text": json.dumps({"spans": spans}),
                    "stop": "stop",
                    "usage": {"input": 500, "output": 50},
                }
            # Turn call: report confirmed actual input = 15,000 (> rawEst ~5,000 -> ratio > 1.0)
            return {
                "text": "ok-reply",
                "stop": "stop",
                "usage": {"input": 15_000, "output": 100},
            }

        srv = create_agent_server(
            data_dir=tmp_path / "p12",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/fast"},
                    context={"compaction": {"backgroundTriggerRatio": 0.85, "blockingLimitRatio": 0.95}},
                )
            ],
            providers=[prov],
            protocol=MockProtocol(_handler),
        )
        try:
            sess = await srv.create_session(session_id="s-p12", profile_id="root")
            # Turn 1 -> manual compact (view D1 at seq_c1)
            await sess.submit(large_text)
            await sess.when_idle(timeout_s=5.0)
            await sess.compact("main")

            # Turn 2 -> calibration sample after D1 (ratio > 1.0) -> save P_mid
            await sess.submit(large_text)
            await sess.when_idle(timeout_s=5.0)
            p_mid = sess.safe_points()[-1]["pointId"]

            def _cal_ratio() -> float:
                mkey = sess.get_conversation("main")["activeBinding"]["model"]
                bhash = model_binding_hash(mkey, prov, prov["models"][0])
                return resolve_input_token_calibration_ratio(
                    sess._journal,
                    "main",
                    mkey,
                    bhash,
                    load_compaction_view(sess._journal.records, "main"),
                )

            # Measure calibration ratio at P_mid
            ratio_mid = _cal_ratio()
            assert ratio_mid > 1.0

            # Turn 3 -> second manual compact (view D2 at seq_c2)
            await sess.submit("another turn before second compaction")
            await sess.when_idle(timeout_s=5.0)
            await sess.compact("main")

            # First rewind back to P_mid (restores D1 matched to seq_c1)
            await sess.rewind(point_id=p_mid)
            ratio_after_rw1 = _cal_ratio()
            assert ratio_after_rw1 == pytest.approx(ratio_mid, rel=1e-6)

            # Advance slightly (pure binding configure -> new safe point, NO new compaction) and rewind AGAIN!
            await sess.conversations.configure("main", max_output_tokens=2_048)
            p_cfg = sess.safe_points()[-1]["pointId"]
            await sess.conversations.configure("main", max_output_tokens=1_024)

            # Second rewind -> MUST NOT see a phantom rewind_seq barrier wiping out the P_mid calibration sample!
            await sess.rewind(point_id=p_cfg)
            ratio_after_rw2 = _cal_ratio()
            assert ratio_after_rw2 == pytest.approx(ratio_mid, rel=1e-6)
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# P1-3: sideband(model=...) omitting effort compatibility & retired original model
# ---------------------------------------------------------------------------


def test_p1_3_sideband_explicit_model_omitting_effort_and_retired_original(tmp_path: Path) -> None:
    async def run() -> None:
        prov_all = _provider([
            {"id": "reason", "contextTokens": 32_000, "maxOutputTokens": 4_096, "reasoningEfforts": ["low", "high"]},
            {"id": "plain", "contextTokens": 32_000, "maxOutputTokens": 4_096},
        ])
        prov_plain_only = _provider([
            {"id": "plain", "contextTokens": 32_000, "maxOutputTokens": 4_096},
        ])
        proto = MockProtocol([{"text": "sb-ok-1"}, {"text": "sb-ok-2"}])

        srv1 = create_agent_server(
            data_dir=tmp_path / "p13",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/reason", "defaultEffort": "high", "allowed": ["prov/reason", "prov/plain"]},
                )
            ],
            providers=[prov_all],
            protocol=proto,
        )
        try:
            sess = await srv1.create_session(session_id="s-p13", profile_id="root")
            assert sess.get_conversation("main")["activeBinding"]["effort"] == "high"

            # Part A: explicit model="prov/plain" omitting effort -> inherits None (no 400 effort-not-allowed!)
            h_main = sess.conversations.get("main")
            res_a = await h_main.sideband(directive_prompt="check plain", model="prov/plain")
            assert res_a["text"] == "sb-ok-1"
            assert proto.requests[-1]["payload"].get("reasoningEffort") is None

            # Part B: explicit invalid effort="high" alongside model="prov/plain" -> STILL 400 effort-not-allowed!
            with pytest.raises(ServiceError) as exc_b:
                await h_main.sideband(directive_prompt="bad effort", model="prov/plain", effort="high")
            assert exc_b.value.code == "effort-not-allowed" and exc_b.value.status == 400
            await sess.close()
        finally:
            await srv1.close()

        # Part C: Original model prov/reason retired via fallback (persisted activeBinding still prov/reason);
        # sideband(model="prov/plain") omitting effort MUST succeed WITHOUT invoking binding_fallback on unused prov/reason!
        fb_calls_on_sideband: list[str] = []

        def _track_fb(ctx: dict[str, Any]) -> dict[str, Any]:
            fb_calls_on_sideband.append(ctx["phase"])
            return {"action": "fallback", "model": "prov/plain", "effort": None}

        proto2 = MockProtocol([{"text": "sb-retired-orig-ok"}])
        srv2 = create_agent_server(
            data_dir=tmp_path / "p13",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/plain", "allowed": ["prov/plain"]},
                )
            ],
            providers=[prov_plain_only],
            binding_fallback=_track_fb,
            protocol=proto2,
        )
        try:
            sess2 = await srv2.open_session("s-p13")
            await sess2.rebind()  # compatible; now force persisted binding back to retired prov/reason via update_surface
            await sess2.close()
        finally:
            await srv2.close()

        # Re-test directly on a fresh session where update_surface retires prov/reason while session stays compatible:
        fb_exec_calls: list[str] = []

        def _track_fb2(ctx: dict[str, Any]) -> dict[str, Any]:
            fb_exec_calls.append(ctx["phase"])
            return {"action": "fallback", "model": "prov/plain", "effort": None}

        proto3 = MockProtocol([{"text": "sb-no-fallback-on-unused"}])
        srv3 = create_agent_server(
            data_dir=tmp_path / "p13_c",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/reason", "defaultEffort": "high", "allowed": ["prov/reason", "prov/plain"]},
                )
            ],
            providers=[prov_all],
            binding_fallback=_track_fb2,
            protocol=proto3,
        )
        try:
            sess3 = await srv3.create_session(session_id="s-p13-c", profile_id="root")
            # Retire prov/reason via update_surface -> session stays compatible, persisted activeBinding is STILL prov/reason!
            await srv3.update_surface(
                profiles=[define_profile(id="root", instructions="ROOT", models={"default": "prov/plain", "allowed": ["prov/plain"]})],
                providers=[prov_plain_only],
            )
            assert sess3.get_conversation("main")["activeBinding"]["model"] == "prov/reason"
            fb_exec_calls.clear()
            sess3.ensure_compatible()
            baseline_impl_calls = len(fb_exec_calls)
            assert baseline_impl_calls > 0 and all(p == "execution" for p in fb_exec_calls)

            fb_exec_calls.clear()
            res_c = await sess3.conversations.get("main").sideband(directive_prompt="explicit valid target", model="prov/plain")
            assert res_c["text"] == "sb-no-fallback-on-unused"
            # sideband MUST NOT invoke execution fallback on the unused retired original model
            # beyond the entry ensure_compatible() check!
            assert len(fb_exec_calls) == baseline_impl_calls
            assert proto3.requests[-1]["payload"].get("reasoningEffort") is None
            await sess3.close()
        finally:
            await srv3.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# P1-4 + Cross-check #2: update_surface cold-drift guard, double shrink, PD candidate.providers
# ---------------------------------------------------------------------------


def test_p1_4_and_crosscheck2_surface_update_cold_drift_double_shrink_and_pd_providers(tmp_path: Path) -> None:
    async def run() -> None:
        # Part A: Cold-drifted session under strict MUST NOT block unrelated update_surface!
        prov_init = _provider([
            {"id": "m1", "contextTokens": 32_000, "maxOutputTokens": 4_096},
            {"id": "m2", "contextTokens": 32_000, "maxOutputTokens": 4_096},
            {"id": "m3", "contextTokens": 32_000, "maxOutputTokens": 4_096},
        ])
        s_create = create_agent_server(
            data_dir=tmp_path / "p14_a",
            profiles=[define_profile(id="root", instructions="ROOT", models={"default": "prov/m1", "allowed": ["prov/m1", "prov/m2", "prov/m3"]})],
            providers=[prov_init],
            protocol=MockProtocol([]),
        )
        try:
            sess_init = await s_create.create_session(session_id="s-cold", profile_id="root")
            await sess_init.close()
        finally:
            await s_create.close()

        # Reopen with only m2 & m3 under strict (s-cold is already cold-drifted on m1)
        s_cold = create_agent_server(
            data_dir=tmp_path / "p14_a",
            profiles=[define_profile(id="root", instructions="ROOT", models={"default": "prov/m2", "allowed": ["prov/m2", "prov/m3"]})],
            providers=[
                _provider([
                    {"id": "m2", "contextTokens": 32_000, "maxOutputTokens": 4_096},
                    {"id": "m3", "contextTokens": 32_000, "maxOutputTokens": 4_096},
                ])
            ],
            binding_fallback="strict",
            protocol=MockProtocol([]),
        )
        try:
            sess_c = await s_cold.open_session("s-cold")
            assert sess_c.implementation_info()["compatible"] is False
            # Removing unrelated m3 MUST succeed despite cold-drifted s-cold!
            await s_cold.update_surface(
                profiles=[define_profile(id="root", instructions="ROOT", models={"default": "prov/m2", "allowed": ["prov/m2"]})],
                providers=[_provider([{"id": "m2", "contextTokens": 32_000, "maxOutputTokens": 4_096}])],
            )
            await sess_c.close()
        finally:
            await s_cold.close()

        # Part B (Cross-check #2): Sequential double shrink with custom fallback (m1 -> m3, else reject)
        def _custom_fb(ctx: dict[str, Any]) -> dict[str, Any]:
            if ctx["currentBinding"]["model"] == "prov/m1" and "prov/m3" in ctx["liveDefaults"]["models"]:
                return {"action": "fallback", "model": "prov/m3", "effort": None}
            return {"action": "reject"}

        s_dbl = create_agent_server(
            data_dir=tmp_path / "p14_b",
            profiles=[define_profile(id="root", instructions="ROOT", models={"default": "prov/m1", "allowed": ["prov/m1", "prov/m2", "prov/m3"]})],
            providers=[prov_init],
            binding_fallback=_custom_fb,
            protocol=MockProtocol([]),
        )
        try:
            sess_d = await s_dbl.open_session((await s_dbl.create_session(session_id="s-dbl", profile_id="root")).session_id)
            # 1st shrink: remove m1 -> custom fallback resolves m1 -> m3 -> MUST SUCCEED!
            await s_dbl.update_surface(
                profiles=[define_profile(id="root", instructions="ROOT", models={"default": "prov/m2", "allowed": ["prov/m2", "prov/m3"]})],
                providers=[
                    _provider([
                        {"id": "m2", "contextTokens": 32_000, "maxOutputTokens": 4_096},
                        {"id": "m3", "contextTokens": 32_000, "maxOutputTokens": 4_096},
                    ])
                ],
            )
            # 2nd shrink: remove m3 -> m1 was resolvable via fallback on old surface, now rejected -> MUST FAIL 409!
            with pytest.raises(ServiceError) as exc_2:
                await s_dbl.update_surface(
                    profiles=[define_profile(id="root", instructions="ROOT", models={"default": "prov/m2", "allowed": ["prov/m2"]})],
                    providers=[_provider([{"id": "m2", "contextTokens": 32_000, "maxOutputTokens": 4_096}])],
                )
            assert exc_2.value.code == "model-in-use" and exc_2.value.status == 409
            await sess_d.close()
        finally:
            await s_dbl.close()

        # Part C: Queued PD delta uses candidate.providers (when switching model clears effort not in candidate's m2)
        gate = asyncio.Event()
        started = asyncio.Event()

        async def _slow_h(req: dict[str, Any]) -> dict[str, Any]:
            started.set()
            await gate.wait()
            return {"text": "done", "stop": "stop"}

        s_pd = create_agent_server(
            data_dir=tmp_path / "p14_c",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/m1", "defaultEffort": "high", "allowed": ["prov/m1", "prov/m2"]},
                )
            ],
            providers=[
                _provider([
                    {"id": "m1", "contextTokens": 32_000, "maxOutputTokens": 4_096, "reasoningEfforts": ["high"]},
                    {"id": "m2", "contextTokens": 32_000, "maxOutputTokens": 4_096, "reasoningEfforts": ["low", "high"]},
                ])
            ],
            binding_fallback="strict",
            protocol=MockProtocol(_slow_h),
        )
        try:
            sess_p = await s_pd.create_session(session_id="s-pd", profile_id="root")
            await sess_p.submit("turn 1")
            await asyncio.wait_for(started.wait(), timeout=5.0)
            # Queue a followUp switching model -> prov/m2 (omitting effort)
            await sess_p.directive("followUp", [{"type": "model", "model": "prov/m2"}, {"type": "message", "content": "next"}], conversation_id="main")
            # Shrink prov/m2 efforts from ["low", "high"] -> ["low"] ONLY!
            # Under candidate.providers, switching to prov/m2 automatically clears incompatible "high" effort -> MUST SUCCEED!
            await s_pd.update_surface(
                providers=[
                    _provider([
                        {"id": "m1", "contextTokens": 32_000, "maxOutputTokens": 4_096, "reasoningEfforts": ["high"]},
                        {"id": "m2", "contextTokens": 32_000, "maxOutputTokens": 4_096, "reasoningEfforts": ["low"]},
                    ])
                ]
            )
            gate.set()
            await sess_p.when_idle(timeout_s=5.0)
            await sess_p.close()
        finally:
            gate.set()
            await s_pd.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# P1-5: Plain-text model preserves event content when parts are image-only
# ---------------------------------------------------------------------------


def test_p1_5_event_message_image_only_parts_preserves_content_on_text_only_model() -> None:
    img_part = {"type": "image", "mediaType": "image/png", "bytes": 42, "data": "iVBORw0KGgo="}
    msgs = [
        {
            "role": "event",
            "event": "tool_scheduling_results",
            "content": "TOOL_SCHEDULING_BODY_PRESERVED",
            "parts": [img_part],
        },
        {
            "role": "event",
            "event": "tool_scheduling_results",
            "content": "MIXED_ORIG",
            "parts": [{"type": "text", "text": "EXPLICIT_TEXT_PART"}, img_part],
        },
    ]
    wire = provider_tool_receipt_messages(msgs, supports_image=False)
    assert len(wire) == 2
    assert wire[0]["content"].startswith("TOOL_SCHEDULING_BODY_PRESERVED\n[Image omitted:")
    assert "parts" not in wire[0]
    assert wire[1]["content"].startswith("MIXED_ORIG\nEXPLICIT_TEXT_PART\n[Image omitted:")
    assert "parts" not in wire[1]

    wire_img = provider_tool_receipt_messages(msgs, supports_image=True)
    assert len(wire_img) == 2
    assert wire_img[0]["content"] == "TOOL_SCHEDULING_BODY_PRESERVED"
    assert len(wire_img[0]["parts"]) == 1 and wire_img[0]["parts"][0]["type"] == "image"
    assert wire_img[1]["content"] == "MIXED_ORIG\nEXPLICIT_TEXT_PART"
    assert len(wire_img[1]["parts"]) == 1 and wire_img[1]["parts"][0]["type"] == "image"


# ---------------------------------------------------------------------------
# P1-6: Multi-batch cancel exact final commitSeq & physical JSONL row <= 524,288 B
# ---------------------------------------------------------------------------


def test_p1_6_multibatch_cancel_exact_final_commit_seq_and_row_cap(tmp_path: Path) -> None:
    async def run() -> None:
        prov = _provider([{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}])
        srv = create_agent_server(
            data_dir=tmp_path / "p16",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/fast"},
                    delegation={"allowedProfiles": ["child"], "maxDepth": 2, "maxOpenChildren": 100},
                ),
                define_profile(
                    id="child",
                    instructions="CHILD",
                    models={"default": "prov/fast"},
                ),
            ],
            providers=[prov],
            protocol=MockProtocol([]),
        )
        try:
            sess = await srv.create_session(session_id="s-p16", profile_id="root")
            # Seed a single running turn with many unpaired tool calls whose receiptContent is large (~40 KiB each)
            # so cancelling main writes > 512 KiB of role:"tool" receipts, forcing >= 2 bounded batches!
            stamp = now()
            big_receipt = "R" * 40_000
            tool_calls = []
            call_changes = []
            for i in range(18):  # 18 * 40 KiB = ~720 KiB > 512 KiB!
                cref = f"cref_big_{i}"
                cid_call = f"call_big_{i}"
                tool_calls.append({"id": cid_call, "callRef": cref, "name": "work", "arguments": "{}"})
                call_changes.append(
                    call_change({
                        "callRef": cref,
                        "callId": cid_call,
                        "conversationId": "main",
                        "turnId": "turn_big",
                        "requestId": "req_big_turn",
                        "name": "work",
                        "status": "succeeded",
                        "dispatchStarted": True,
                        "receiptContent": big_receipt,
                        "receiptIsError": False,
                        "createdAt": stamp,
                        "finishedAt": stamp,
                    })
                )
            main_conv = dict(sess.get_conversation("main"))
            main_conv["lifecycle"] = "active"
            main_conv["activeTurnId"] = "turn_big"
            main_conv["messageCount"] = 1
            main_conv["updatedAt"] = stamp
            sess.commit_changes([
                conversation_change(main_conv),
                turn_change({
                    "turnId": "turn_big",
                    "conversationId": "main",
                    "requestId": "req_big_turn",
                    "status": "running",
                    "createdAt": stamp,
                }),
                message_change("main", {
                    "index": 0,
                    "role": "assistant",
                    "content": "",
                    "toolCalls": tool_calls,
                    "turnId": "turn_big",
                    "requestId": "req_big_turn",
                    "createdAt": stamp,
                }),
            ])
            # Commit calls in small groups so setup itself stays well under 512 KiB per row
            for i in range(0, len(call_changes), 4):
                sess.commit_changes(call_changes[i : i + 4])

            seq_before = sess._journal.seq
            first = await sess.directive("cancel", [], conversation_id="main", request_id="req-cancel-big")
            seq_after = sess._journal.seq
            # Must have spanned multiple batches!
            assert seq_after - seq_before >= 2
            assert first["commitSeq"] == seq_after

            # Idempotent replay MUST return the EXACT same final-batch commitSeq!
            replay = await sess.directive("cancel", [], conversation_id="main", request_id="req-cancel-big")
            assert replay.get("replayed") is True
            assert replay["commitSeq"] == first["commitSeq"] == seq_after

            # Every physical JSONL row on disk (including timeline node/branch/current/point) MUST be <= 524,288 B!
            journal_path = tmp_path / "p16" / "sessions" / "s-p16" / "journal.jsonl"
            for line_no, raw_line in enumerate(journal_path.read_bytes().splitlines(keepends=True), 1):
                assert len(raw_line) <= CLOSE_BATCH_CAP_BYTES, (
                    f"Line {line_no} exceeded 512 KiB cap: {len(raw_line)} bytes"
                )
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# P2-1: Reserve entire conversation_* namespace
# ---------------------------------------------------------------------------


def test_p2_1_reserved_conversation_prefix_namespace(tmp_path: Path) -> None:
    assert is_reserved_tool_name("conversation_custom") is True
    assert is_reserved_tool_name("conversation_foo_bar") is True
    assert is_reserved_tool_name("conversation_delegate") is True
    assert is_reserved_tool_name("submit_turn_output") is True
    assert is_reserved_tool_name("my_conversation") is False
    assert is_reserved_tool_name("custom_tool") is False

    # define_tool rejects conversation_*
    with pytest.raises(ServiceError) as exc_tool:
        define_tool(
            name="conversation_custom",
            description="custom",
            parameters={"type": "object", "properties": {}},
            execute=lambda _a, _c: "x",
        )
    assert exc_tool.value.code == "reserved-tool-name" and exc_tool.value.status == 400

    # Profile.tools, deferred_tools, tool_scheduling.serialTools reject conversation_*
    for kwargs in (
        {"tools": ["conversation_custom"]},
        {"deferred_tools": ["conversation_custom"]},
        {"tool_scheduling": {"serialTools": ["conversation_custom"]}},
    ):
        with pytest.raises(ServiceError) as exc_prof:
            define_profile(
                id="p",
                instructions="P",
                models={"default": "prov/fast"},
                **kwargs,
            )
        assert exc_prof.value.code == "invalid-profile" and exc_prof.value.status == 400

    # Bypass-constructed ToolDefinition in registered_tools & tool_groups rejected with 400 reserved-tool-name
    fake_tdef = ToolDefinition(
        name="conversation_custom",
        description="bypass",
        parameters={"type": "object", "properties": {}},
        execute=lambda _a, _c: "x",
    )
    prov = _provider([{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}])
    prof = define_profile(id="root", instructions="R", models={"default": "prov/fast"})

    with pytest.raises(ServiceError) as exc_reg:
        create_agent_server(
            data_dir=tmp_path / "p21_a",
            profiles=[prof],
            providers=[prov],
            registered_tools=[fake_tdef],
            protocol=MockProtocol([]),
        )
    assert exc_reg.value.code == "reserved-tool-name" and exc_reg.value.status == 400

    with pytest.raises(ServiceError) as exc_grp:
        create_agent_server(
            data_dir=tmp_path / "p21_b",
            profiles=[prof],
            providers=[prov],
            tool_groups={"dyn": ToolGroupUpdate(tools=[fake_tdef])},
            protocol=MockProtocol([]),
        )
    assert exc_grp.value.code == "reserved-tool-name" and exc_grp.value.status == 400

    # Session overrides reject conversation_*
    async def _check_overrides() -> None:
        srv = create_agent_server(
            data_dir=tmp_path / "p21_c",
            profiles=[prof],
            providers=[prov],
            protocol=MockProtocol([]),
        )
        try:
            sess = await srv.create_session(session_id="s-ov", profile_id="root")
            with pytest.raises(ServiceError) as exc_ov:
                await sess.set_overrides({"tools": {"conversation_custom": "disabled"}})
            assert exc_ov.value.code == "invalid-override" and exc_ov.value.status == 400
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(_check_overrides())


# ---------------------------------------------------------------------------
# P2-2 + Cross-check #5: recover() paused delegator queued delegation & delegate validation order
# ---------------------------------------------------------------------------


def test_p2_2_and_crosscheck5_paused_delegator_recover_and_delegate_validation_order(tmp_path: Path) -> None:
    async def run() -> None:
        prov = _provider([{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}])

        # Part A (Cross-check #5a): recover() preserves queued delegation whose delegator is paused mid-turn
        srv1 = create_agent_server(
            data_dir=tmp_path / "cc5_a",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/fast"},
                    delegation={"allowedProfiles": ["w"], "maxDepth": 2, "maxOpenChildren": 4, "allowCommunication": True},
                ),
                define_profile(id="w", instructions="W", models={"default": "prov/fast"}),
            ],
            providers=[prov],
            protocol=MockProtocol([]),
        )
        try:
            sess = await srv1.create_session(session_id="s-cc5", profile_id="root")
            await sess.create_conversation(profile_id="w", parent_id="main", conversation_id="worker")
            stamp = now()
            # Main is paused(user_interrupt) with non-terminal running turn "turn_main"
            main_c = dict(sess.get_conversation("main"))
            main_c["lifecycle"] = "paused"
            main_c["activeTurnId"] = "turn_main"
            main_c["pauseReason"] = "user_interrupt"
            # Worker is active (simulating crash on worker) with a queued delegation from (main, turn_main)
            worker_c = dict(sess.get_conversation("worker"))
            worker_c["lifecycle"] = "active"
            worker_c["activeTurnId"] = "turn_worker_crash"
            sess.commit_changes([
                conversation_change(main_c),
                turn_change({"turnId": "turn_main", "conversationId": "main", "requestId": "req_m", "status": "running", "createdAt": stamp}),
                conversation_change(worker_c),
                turn_change({"turnId": "turn_worker_crash", "conversationId": "worker", "requestId": "req_w", "status": "running", "createdAt": stamp}),
                delegation_change(
                    build_delegation_record(
                        delegation_ref="del_keep_me",
                        delegator_conversation_id="main",
                        delegator_turn_id="turn_main",
                        target_conversation_id="worker",
                        kind="delegate",
                        status="queued",
                        created_at=stamp,
                    )
                ),
                pending_directive_change({
                    "conversationId": "worker",
                    "requestId": "pd_del_keep",
                    "control": "followUp",
                    "delegationRef": "del_keep_me",
                    "fromConversationId": "main",
                    "fromTurnId": "turn_main",
                    "prompt": "work item",
                    "behaviors": [],
                    "options": {},
                    "hasMessage": False,
                    "status": "queued",
                    "sequence": 1,
                    "createdAt": stamp,
                }),
            ])
            await sess.close()
        finally:
            await srv1.close()

        # Reopen & recover: worker's crashed turn fails -> idle, and then drains the preserved queued delegation!
        worker_ran = asyncio.Event()

        def _h_rec(req: dict[str, Any]) -> dict[str, Any]:
            if "W" in _sys_text(req):
                worker_ran.set()
                return {"text": "worker-did-preserved-delegation", "stop": "stop"}
            return {"text": "ok", "stop": "stop"}

        srv2 = create_agent_server(
            data_dir=tmp_path / "cc5_a",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/fast"},
                    delegation={"allowedProfiles": ["w"], "maxDepth": 2, "maxOpenChildren": 4, "allowCommunication": True},
                ),
                define_profile(id="w", instructions="W", models={"default": "prov/fast"}),
            ],
            providers=[prov],
            protocol=MockProtocol(_h_rec),
        )
        try:
            sess2 = await srv2.open_session("s-cc5")
            await sess2.recover()
            await asyncio.wait_for(worker_ran.wait(), timeout=5.0)
            await sess2.when_idle(timeout_s=5.0)
            dels = {d["delegationRef"]: d for d in load_all_delegations(sess2._journal.records)}
            # Delegation was NOT cancelled during recover()! It ran to completion on worker!
            assert dels["del_keep_me"]["status"] == "completed"
            await sess2.close()
        finally:
            await srv2.close()

        # Part B (Cross-check #5b): conversation_delegate validates target state BEFORE artifactRefs format!
        tool_receipts: list[dict[str, Any]] = []
        step = {"n": 0}

        def _h_val(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            for m in msgs:
                if m.get("role") == "tool" and m.get("callId", "").startswith("val_"):
                    tool_receipts.append({"callId": m["callId"], "content": json.loads(m["content"])})
            if step["n"] == 0:
                step["n"] = 1
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "val_self", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "main", "prompt": "p", "artifactRefs": ["BAD!"]})},
                        {"id": "val_missing", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "nope", "prompt": "p", "artifactRefs": ["BAD!"]})},
                        {"id": "val_closed", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "c_closed", "prompt": "p", "artifactRefs": ["BAD!"]})},
                        {"id": "val_paused", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "c_paused", "prompt": "p", "artifactRefs": ["BAD!"]})},
                        {"id": "val_idle_bad_ref", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "c_idle", "prompt": "p", "artifactRefs": ["BAD!"]})},
                    ],
                }
            return {"text": "done", "stop": "stop"}

        srv3 = create_agent_server(
            data_dir=tmp_path / "cc5_b",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/fast"},
                    delegation={"allowedProfiles": ["w"], "maxDepth": 2, "maxOpenChildren": 6, "allowCommunication": True},
                ),
                define_profile(id="w", instructions="W", models={"default": "prov/fast"}),
            ],
            providers=[prov],
            protocol=MockProtocol(_h_val),
        )
        try:
            sess3 = await srv3.create_session(session_id="s-val", profile_id="root")
            await sess3.create_conversation(profile_id="w", parent_id="main", conversation_id="c_closed")
            await sess3.create_conversation(profile_id="w", parent_id="main", conversation_id="c_paused")
            await sess3.create_conversation(profile_id="w", parent_id="main", conversation_id="c_idle")
            await sess3.conversations.terminate("c_closed")
            p_rec = dict(sess3.get_conversation("c_paused"))
            p_rec["lifecycle"] = "paused"
            p_rec["pauseReason"] = "user_interrupt"
            sess3.commit_changes([conversation_change(p_rec)])

            await sess3.submit("test delegate order")
            await sess3.when_idle(timeout_s=5.0)
            by_id = {r["callId"]: r["content"]["error"]["code"] for r in tool_receipts}
            assert by_id["val_self"] == "self-target-forbidden"
            assert by_id["val_missing"] == "conversation-not-found"
            assert by_id["val_closed"] == "target-closed"
            assert by_id["val_paused"] == "target-paused"
            assert by_id["val_idle_bad_ref"] == "invalid-input"
            await sess3.close()
        finally:
            await srv3.close()

        # Part C (P2-2): Drift recovery with pending ask_user + queued delegation PD deduplicates cancelled_pd_keys!
        def _mk_t(p_name: str) -> ToolDefinition:
            return define_tool(
                name="ping",
                description="ping",
                parameters={"type": "object", "properties": {p_name: {"type": "string"}}},
                execute=lambda _a, _c: "ok",
            )

        s_p22_a = create_agent_server(
            data_dir=tmp_path / "p22",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/fast"},
                    tools=["ping"],
                    human_interaction={"allowAskUser": True, "askTimeoutMs": 60_000},
                    delegation={"allowedProfiles": ["w"], "maxDepth": 2, "maxOpenChildren": 4, "allowCommunication": True},
                ),
                define_profile(id="w", instructions="W", models={"default": "prov/fast"}),
            ],
            providers=[prov],
            registered_tools=[_mk_t("a")],
            protocol=MockProtocol(
                lambda _r: {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "c_ask_p22", "name": "ask_user", "arguments": json.dumps({"question": "Q?"})}],
                }
            ),
        )
        try:
            sess_p22 = await s_p22_a.create_session(session_id="s-p22", profile_id="root")
            await sess_p22.create_conversation(profile_id="w", parent_id="main", conversation_id="other")
            await sess_p22.submit("ask")
            for _ in range(100):
                if sess_p22.interactions.list_pending():
                    break
                await asyncio.sleep(0.01)
            assert sess_p22.interactions.list_pending()
            stamp22 = now()
            # Seed a queued delegation from dead delegator "other" targeting "main"
            sess_p22.commit_changes([
                delegation_change(
                    build_delegation_record(
                        delegation_ref="del_p22",
                        delegator_conversation_id="other",
                        delegator_turn_id="dead_turn",
                        target_conversation_id="main",
                        kind="delegate",
                        status="queued",
                        created_at=stamp22,
                    )
                ),
                pending_directive_change({
                    "conversationId": "main",
                    "requestId": "pd_p22",
                    "control": "followUp",
                    "delegationRef": "del_p22",
                    "fromConversationId": "other",
                    "fromTurnId": "dead_turn",
                    "prompt": "queued work",
                    "behaviors": [],
                    "options": {},
                    "hasMessage": False,
                    "status": "queued",
                    "sequence": 1,
                    "createdAt": stamp22,
                }),
            ])
            await sess_p22.close()
        finally:
            await s_p22_a.close()

        s_p22_b = create_agent_server(
            data_dir=tmp_path / "p22",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/fast"},
                    tools=["ping"],
                    human_interaction={"allowAskUser": True, "askTimeoutMs": 60_000},
                    delegation={"allowedProfiles": ["w"], "maxDepth": 2, "maxOpenChildren": 4, "allowCommunication": True},
                ),
                define_profile(id="w", instructions="W", models={"default": "prov/fast"}),
            ],
            providers=[prov],
            registered_tools=[_mk_t("b")],  # structural drift!
            protocol=MockProtocol([]),
        )
        try:
            sess_p22_d = await s_p22_b.open_session("s-p22")
            await sess_p22_d.recover()
            assert sess_p22_d.get_conversation("main")["lifecycle"] == "paused"
            assert sess_p22_d.get_conversation("main")["pauseReason"] == "implementation-drift"
            pd_after = sess_p22_d._journal.records.get("conv:main:pending-directive:pd_p22")
            assert isinstance(pd_after, dict) and pd_after["status"] == "cancelled"
            dels22 = {d["delegationRef"]: d for d in load_all_delegations(sess_p22_d._journal.records)}
            assert dels22["del_p22"]["status"] == "paused"
            assert dels22["del_p22"]["pauseReason"] == "implementation-drift"
            await sess_p22_d.close()
        finally:
            await s_p22_b.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# Cross-check #1 + #3: WaitGraph pause/resume outbound edges & reclaim steer clear
# ---------------------------------------------------------------------------


def test_crosscheck1_and_3_wait_graph_pause_resume_outbound_edges_and_steer_reclaim(tmp_path: Path) -> None:
    async def run() -> None:
        prov = _provider([{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}])
        b_started = asyncio.Event()
        b_release = asyncio.Event()
        a_step2_started = asyncio.Event()
        a_step2_release = asyncio.Event()
        a_calls = {"n": 0}

        async def _h(req: dict[str, Any]) -> dict[str, Any]:
            sys_t = _sys_text(req)
            if "ROLE_B" in sys_t:
                b_started.set()
                await b_release.wait()
                return {"text": "B-done", "stop": "stop"}
            if "ROLE_A" in sys_t:
                a_calls["n"] += 1
                if a_calls["n"] == 1:
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [
                            {
                                "id": "d_ab",
                                "name": "conversation_delegate",
                                "arguments": json.dumps({"targetId": "conv_b", "prompt": "hold"}),
                            }
                        ],
                    }
                if a_calls["n"] == 2:
                    a_step2_started.set()
                    await a_step2_release.wait()
                    return {"text": "A-step2", "stop": "stop"}
                return {"text": "A-final", "stop": "stop"}
            return {"text": "ok", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path / "cc1",
            profiles=[
                define_profile(id="root", instructions="ROOT", models={"default": "prov/fast"}),
                define_profile(
                    id="pa",
                    instructions="ROLE_A",
                    models={"default": "prov/fast"},
                    delegation={"allowedProfiles": [], "maxDepth": 0, "maxOpenChildren": 0, "allowCommunication": True},
                ),
                define_profile(id="pb", instructions="ROLE_B", models={"default": "prov/fast"}),
            ],
            providers=[prov],
            protocol=MockProtocol(_h),
        )
        try:
            sess = await srv.create_session(session_id="s-cc1", profile_id="root")
            h_a = await sess.create_conversation(profile_id="pa", parent_id="main", conversation_id="conv_a")
            await sess.create_conversation(profile_id="pb", parent_id="main", conversation_id="conv_b")

            await h_a.submit("start")
            await asyncio.wait_for(b_started.wait(), timeout=5.0)
            await asyncio.wait_for(a_step2_started.wait(), timeout=5.0)

            # While A is active and holds open delegation A -> B, B waiting on A MUST detect deadlock!
            with pytest.raises(ServiceError) as exc_dl1:
                sess.wait_graph.try_acquire_wait_edge("conv_b", ["conv_a"])
            assert exc_dl1.value.code == "deadlock-detected"

            # Pause A via empty interrupt([]) with reclaim_queued_inputs=True!
            # Seed an in-memory steer item first to also check Cross-check #3.
            sess._driver_for("conv_a")._steer_queue.append({"requestId": "ghost"})
            await h_a.interrupt(reclaim_queued_inputs=True)
            a_step2_release.set()
            for _ in range(200):
                if h_a.record()["lifecycle"] == "paused":
                    break
                await asyncio.sleep(0.01)
            assert h_a.record()["lifecycle"] == "paused"
            assert len(sess._driver_for("conv_a")._steer_queue) == 0

            # Outbound edge A -> B MUST be dropped while A is paused (no false deadlock!)
            rel = sess.wait_graph.try_acquire_wait_edge("conv_b", ["conv_a"])
            rel()
            # Also verify rebuild_delegation_edges excludes paused delegator A
            sess.wait_graph.rebuild_delegation_edges(sess._journal.records)
            rel2 = sess.wait_graph.try_acquire_wait_edge("conv_b", ["conv_a"])
            rel2()

            # Delegation A -> B is STILL open (running on B), NOT settled!
            dels_mid = load_all_delegations(sess._journal.records)
            assert len(dels_mid) == 1 and dels_mid[0]["status"] == "running"

            # Resume A while B is still running -> outbound edge A -> B MUST be restored in wait_graph!
            await sess.resume(conversation_id="conv_a")
            with pytest.raises(ServiceError) as exc_dl2:
                sess.wait_graph.try_acquire_wait_edge("conv_b", ["conv_a"])
            assert exc_dl2.value.code == "deadlock-detected"

            # Release B so everything finishes cleanly
            b_release.set()
            await sess.when_idle(timeout_s=5.0)
            await sess.close()
        finally:
            a_step2_release.set()
            b_release.set()
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# Round 2 P0-1: directive() on paused(implementation-drift) + pending HITL
# ---------------------------------------------------------------------------


def _make_r2_drift_fixtures() -> tuple[dict[str, Any], Any, Any]:
    prov = _provider([{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}])

    def _mk_tool(param: str = "x") -> ToolDefinition:
        return define_tool(
            name="ping",
            description="ping",
            parameters={"type": "object", "properties": {param: {"type": "string"}}},
            execute=lambda _a, _c: "pong",
        )

    def _mk_prof() -> Any:
        return define_profile(
            id="root",
            instructions="ROOT",
            models={"default": "prov/fast"},
            tools=["ping"],
            human_interaction={"allowAskUser": True, "askTimeoutMs": 60_000},
        )

    return prov, _mk_tool, _mk_prof


async def _seed_paused_drift_with_ask_user(data_dir: Path, sid: str) -> str:
    prov, _mk_tool, _mk_prof = _make_r2_drift_fixtures()
    s1 = create_agent_server(
        data_dir=data_dir,
        profiles=[_mk_prof()],
        providers=[prov],
        registered_tools=[_mk_tool("x")],
        protocol=MockProtocol(
            lambda _r: {
                "text": "",
                "stop": "tools",
                "toolCalls": [
                    {
                        "id": "call_r2_ask",
                        "name": "ask_user",
                        "arguments": json.dumps({"question": "Proceed?"}),
                    }
                ],
            }
        ),
    )
    try:
        sess = await s1.create_session(session_id=sid, profile_id="root")
        await sess.submit("start")
        for _ in range(200):
            if sess.interactions.list_pending():
                break
            await asyncio.sleep(0.01)
        pend = sess.interactions.list_pending()
        assert len(pend) == 1
        iid = pend[0]["interactionId"]
        await sess.close()
    finally:
        await s1.close()

    # Reopen on drifted surface and recover() -> paused(implementation-drift)
    s2 = create_agent_server(
        data_dir=data_dir,
        profiles=[_mk_prof()],
        providers=[prov],
        registered_tools=[_mk_tool("y")],
        protocol=MockProtocol([]),
    )
    try:
        sess_d = await s2.open_session(sid)
        assert sess_d.implementation_info()["compatible"] is False
        await sess_d.recover()
        rec = sess_d.get_conversation("main")
        assert rec["lifecycle"] == "paused" and rec.get("pauseReason") == "implementation-drift"
        await sess_d.close()
    finally:
        await s2.close()
    return iid


def test_r2_p0_1a_paused_drift_unexpired_ask_user_submit_and_steer(tmp_path: Path) -> None:
    async def run() -> None:
        prov, _mk_tool, _mk_prof = _make_r2_drift_fixtures()

        # Case A: submit("follow-up-msg") while paused(implementation-drift) + unexpired ask_user
        iid_a = await _seed_paused_drift_with_ask_user(tmp_path / "r2_p01a_sub", "s-r2a")
        sampled_a: list[list[dict[str, Any]]] = []

        def _h_a(req: dict[str, Any]) -> dict[str, Any]:
            msgs = list(req["payload"]["messages"])
            sampled_a.append(msgs)
            return {"text": f"reply-{len(sampled_a)}", "stop": "stop"}

        srv_a = create_agent_server(
            data_dir=tmp_path / "r2_p01a_sub",
            profiles=[_mk_prof()],
            providers=[prov],
            registered_tools=[_mk_tool("x")],
            protocol=MockProtocol(_h_a),
        )
        try:
            sess = await srv_a.open_session("s-r2a")
            await sess.submit("follow-up-msg")
            # Conversation woke into active HITL wait; NO role:"user" appended right after assistant(toolCalls)!
            assert sess.get_conversation("main")["lifecycle"] == "active"
            assert "pauseReason" not in sess.get_conversation("main")
            roles_mid = [m["role"] for m in sess.messages("main")]
            assert roles_mid == ["user", "assistant"]
            await asyncio.sleep(0.05)
            assert len(sampled_a) == 0  # Sampling MUST NOT fire before ask_user settles!

            # Resolve ask_user -> Turn 1 completes with paired tool receipt, then queued followUp drains as Turn 2!
            await sess.interactions.resolve(iid_a, {"answer": "approved"})
            await sess.when_idle(timeout_s=5.0)
            assert len(sampled_a) == 2
            # First sampling saw [system, user, assistant(toolCalls), tool(answered)]
            assert [m["role"] for m in sampled_a[0]] == ["system", "user", "assistant", "tool"]
            # Full durable history is strictly valid paired sequence!
            assert [m["role"] for m in sess.messages("main")] == [
                "user",
                "assistant",
                "tool",
                "assistant",
                "user",
                "assistant",
            ]
            assert sess.messages("main")[4]["content"] == "follow-up-msg"
            await sess.close()
        finally:
            await srv_a.close()

        # Case B: steer("steer-msg") while paused(implementation-drift) + unexpired ask_user
        iid_b = await _seed_paused_drift_with_ask_user(tmp_path / "r2_p01a_steer", "s-r2b")
        sampled_b: list[list[dict[str, Any]]] = []

        def _h_b(req: dict[str, Any]) -> dict[str, Any]:
            msgs = list(req["payload"]["messages"])
            sampled_b.append(msgs)
            return {"text": "steered-done", "stop": "stop"}

        srv_b = create_agent_server(
            data_dir=tmp_path / "r2_p01a_steer",
            profiles=[_mk_prof()],
            providers=[prov],
            registered_tools=[_mk_tool("x")],
            protocol=MockProtocol(_h_b),
        )
        try:
            sess_b = await srv_b.open_session("s-r2b")
            await sess_b.conversations.get("main").steer("steer-msg")
            assert [m["role"] for m in sess_b.messages("main")] == ["user", "assistant"]
            await asyncio.sleep(0.05)
            assert len(sampled_b) == 0

            await sess_b.interactions.resolve(iid_b, {"answer": "go"})
            await sess_b.when_idle(timeout_s=5.0)
            assert len(sampled_b) == 1
            # BoundaryCommit absorbed steer AFTER PairReceipts paired role:"tool"!
            assert [m["role"] for m in sampled_b[0]] == ["system", "user", "assistant", "tool", "user"]
            assert sampled_b[0][-1]["content"] == "steer-msg"
            await sess_b.close()
        finally:
            await srv_b.close()

    asyncio.run(run())


def test_r2_p0_1b_paused_drift_offline_expired_ask_user_submit(tmp_path: Path) -> None:
    async def run() -> None:
        prov, _mk_tool, _mk_prof = _make_r2_drift_fixtures()
        iid = await _seed_paused_drift_with_ask_user(tmp_path / "r2_p01b", "s-r2-exp")
        sampled: list[list[dict[str, Any]]] = []

        def _h(req: dict[str, Any]) -> dict[str, Any]:
            sampled.append(list(req["payload"]["messages"]))
            return {"text": "after-expiry-reply", "stop": "stop"}

        class _FutureClock(SystemClock):
            def now(self) -> datetime:
                return super().now() + timedelta(seconds=120)

        srv = create_agent_server(
            data_dir=tmp_path / "r2_p01b",
            profiles=[_mk_prof()],
            providers=[prov],
            registered_tools=[_mk_tool("x")],
            protocol=MockProtocol(_h),
        )
        try:
            use_clock(_FutureClock())
            sess = await srv.open_session("s-r2-exp")
            await sess.submit("new-after-expiry")
            await sess.when_idle(timeout_s=5.0)

            assert len(sampled) == 1
            # Strict wire & durable order: [user, assistant(toolCalls), tool(timeout), user("new-after-expiry")]
            assert [m["role"] for m in sampled[0]] == ["system", "user", "assistant", "tool", "user"]
            assert sampled[0][-1]["content"] == "new-after-expiry"
            assert [m["role"] for m in sess.messages("main")] == [
                "user",
                "assistant",
                "tool",
                "user",
                "assistant",
            ]
            inter_rec = sess._journal.records.get(f"interaction:{iid}")
            assert isinstance(inter_rec, dict) and inter_rec["status"] == "expired"
            await sess.close()
        finally:
            use_clock(SystemClock())
            await srv.close()

    asyncio.run(run())


def test_r2_p0_1c_paused_drift_interrupt_cancel_running_tools(tmp_path: Path) -> None:
    async def run() -> None:
        prov, _mk_tool, _mk_prof = _make_r2_drift_fixtures()
        iid = await _seed_paused_drift_with_ask_user(tmp_path / "r2_p01c", "s-r2-int")
        sampled: list[list[dict[str, Any]]] = []

        def _h(req: dict[str, Any]) -> dict[str, Any]:
            sampled.append(list(req["payload"]["messages"]))
            return {"text": "interrupted-reply", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path / "r2_p01c",
            profiles=[_mk_prof()],
            providers=[prov],
            registered_tools=[_mk_tool("x")],
            protocol=MockProtocol(_h),
        )
        try:
            sess = await srv.open_session("s-r2-int")
            await sess.conversations.get("main").interrupt(
                [{"type": "message", "content": "abort-and-pivot"}],
                cancel_running_tools=True,
            )
            await sess.when_idle(timeout_s=5.0)

            assert len(sampled) == 1
            # ask_user cancelled + paired BEFORE new interrupt user message!
            assert [m["role"] for m in sampled[0]] == ["system", "user", "assistant", "tool", "user"]
            assert sampled[0][3].get("isError") is True
            assert "cancelled" in str(sampled[0][3].get("content", ""))
            assert sampled[0][4]["content"] == "abort-and-pivot"
            inter_rec = sess._journal.records.get(f"interaction:{iid}")
            assert isinstance(inter_rec, dict) and inter_rec["status"] == "cancelled"
            assert sess.interactions.list_pending() == []
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# Round 2 P1-1: _should_reject_binding_failure fail-closed on invalid-fallback
# ---------------------------------------------------------------------------


def test_r2_p1_1_surface_update_cold_drift_invalid_fallback_fails_closed(tmp_path: Path) -> None:
    async def run() -> None:
        prov_init = _provider([
            {"id": "m1", "contextTokens": 32_000, "maxOutputTokens": 4_096},
            {"id": "m2", "contextTokens": 32_000, "maxOutputTokens": 4_096},
            {"id": "m3", "contextTokens": 32_000, "maxOutputTokens": 4_096},
        ])
        s1 = create_agent_server(
            data_dir=tmp_path / "r2_p11",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/m1", "allowed": ["prov/m1", "prov/m2", "prov/m3"]},
                )
            ],
            providers=[prov_init],
            protocol=MockProtocol([]),
        )
        try:
            sess = await s1.create_session(session_id="s-cold-bad-fb", profile_id="root")
            await sess.close()
        finally:
            await s1.close()

        # Reopen with only m2 & m3 (s-cold-bad-fb is cold-drifted on m1) and a throwing/invalid callback!
        for idx, bad_cb in enumerate([
            lambda _ctx: {"action": "not-a-valid-action"},
            lambda _ctx: (_ for _ in ()).throw(RuntimeError("callback exploded")),
        ]):
            s2 = create_agent_server(
                data_dir=tmp_path / "r2_p11",
                profiles=[
                    define_profile(
                        id="root",
                        instructions="ROOT",
                        models={"default": "prov/m2", "allowed": ["prov/m2", "prov/m3"]},
                    )
                ],
                providers=[
                    _provider([
                        {"id": "m2", "contextTokens": 32_000, "maxOutputTokens": 4_096},
                        {"id": "m3", "contextTokens": 32_000, "maxOutputTokens": 4_096},
                    ])
                ],
                binding_fallback=bad_cb,
                protocol=MockProtocol([]),
            )
            try:
                sess_c = await s2.open_session("s-cold-bad-fb")
                assert sess_c.implementation_info()["compatible"] is False
                # Shrinking update_surface MUST fail-closed with 400 invalid-fallback-binding!
                with pytest.raises(ServiceError) as exc:
                    await s2.update_surface(
                        profiles=[
                            define_profile(
                                id="root",
                                instructions="ROOT",
                                models={"default": "prov/m2", "allowed": ["prov/m2"]},
                            )
                        ],
                        providers=[
                            _provider([{"id": "m2", "contextTokens": 32_000, "maxOutputTokens": 4_096}])
                        ],
                    )
                assert exc.value.code == "invalid-fallback-binding", f"case {idx}: got {exc.value.code}"
                assert exc.value.status == 400
                await sess_c.close()
            finally:
                await s2.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# Round 2 Cross-check (TS R2-P1-1 parity): recover() MUST NOT auto-wake paused(user_interrupt)
# carrying pending HITL; resolve while paused does zero Sampling; explicit resume() pairs & finishes
# ---------------------------------------------------------------------------


def test_r2_crosscheck_recover_preserves_user_paused_pending_hitl_and_explicit_resume_completes(
    tmp_path: Path,
) -> None:
    async def run() -> None:
        prov, _mk_tool, _mk_prof = _make_r2_drift_fixtures()
        iid = await _seed_paused_drift_with_ask_user(tmp_path / "r2_cc_paused_hitl", "s-r2-ph")
        sampled: list[list[dict[str, Any]]] = []

        def _h(req: dict[str, Any]) -> dict[str, Any]:
            sampled.append(list(req["payload"]["messages"]))
            return {"text": "completed-after-explicit-resume", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path / "r2_cc_paused_hitl",
            profiles=[_mk_prof()],
            providers=[prov],
            registered_tools=[_mk_tool("x")],
            protocol=MockProtocol(_h),
        )
        try:
            sess = await srv.open_session("s-r2-ph")
            assert sess.implementation_info()["compatible"] is True
            assert sess.get_conversation("main")["lifecycle"] == "paused"
            assert sess.get_conversation("main")["pauseReason"] == "implementation-drift"

            # 1. Empty interrupt([]) transitions paused(implementation-drift) -> paused(user_interrupt)
            await sess.conversations.get("main").interrupt()
            rec_int = sess.get_conversation("main")
            assert rec_int["lifecycle"] == "paused"
            assert rec_int["pauseReason"] == "user_interrupt"

            # Seed an outbound queued delegation from main's surviving running_turn to verify recover() preserves it!
            main_tid = rec_int["activeTurnId"]
            assert isinstance(main_tid, str) and main_tid
            stamp = now()
            sess.commit_changes([
                delegation_change(
                    build_delegation_record(
                        delegation_ref="del_paused_hitl_keep",
                        delegator_conversation_id="main",
                        delegator_turn_id=main_tid,
                        target_conversation_id="other_conv",
                        kind="delegate",
                        status="queued",
                        created_at=stamp,
                    )
                )
            ])

            # 2. recover() MUST NOT auto-wake paused(user_interrupt) or attach/launch Sampling!
            rec_out = await sess.recover()
            assert rec_out["resumedInteractions"] == []
            rec_after_rec = sess.get_conversation("main")
            assert rec_after_rec["lifecycle"] == "paused"
            assert rec_after_rec["pauseReason"] == "user_interrupt"
            dels = {d["delegationRef"]: d for d in load_all_delegations(sess._journal.records)}
            assert dels["del_paused_hitl_keep"]["status"] == "queued"

            # 3. Resolving the pending ask_user while still paused MUST trigger ZERO automatic Sampling!
            await sess.interactions.resolve(iid, {"answer": "confirmed-while-paused"})
            await asyncio.sleep(0.05)
            assert len(sampled) == 0
            assert sess.get_conversation("main")["lifecycle"] == "paused"
            assert sess.get_conversation("main")["pauseReason"] == "user_interrupt"

            # Even a second recover() while paused MUST keep paused and NOT clobber the resolved call!
            await sess.recover()
            assert sess.get_conversation("main")["lifecycle"] == "paused"
            assert len(sampled) == 0

            # Settle the synthetic queued delegation (already verified preserved across both recover() calls)
            # so CompletionGate Step ② can complete main's turn cleanly after explicit resume().
            dels_now = {d["delegationRef"]: d for d in load_all_delegations(sess._journal.records)}
            assert dels_now["del_paused_hitl_keep"]["status"] == "queued"
            sess.commit_changes([
                delegation_change(
                    settle_delegation_record(
                        dels_now["del_paused_hitl_keep"],
                        status="completed",
                        outcome=build_completed_delegation_outcome(output="ok", is_structured_submit=False),
                        settled_at=now(),
                    )
                )
            ])

            # 4. Explicit resume() pairs the exact resolved answer into role:"tool" and completes turn!
            await sess.resume(conversation_id="main")
            await sess.when_idle(timeout_s=5.0)
            assert len(sampled) >= 1
            assert [m["role"] for m in sampled[0][:4]] == ["system", "user", "assistant", "tool"]
            assert "confirmed-while-paused" in str(sampled[0][3].get("content", ""))
            assert sampled[0][3].get("isError") is not True
            msgs_final = sess.messages("main")
            assert [m["role"] for m in msgs_final[:3]] == ["user", "assistant", "tool"]
            assert "confirmed-while-paused" in str(msgs_final[2].get("content", ""))
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_r2_drift_paused_resolve_then_drifted_recover_and_compatible_recover(tmp_path: Path) -> None:
    """paused(implementation-drift) -> resolve(HUMAN_ANSWER_42) -> drifted recover() preserves call -> compatible recover() delivers HUMAN_ANSWER_42."""
    async def run() -> None:
        prov, _mk_tool, _mk_prof = _make_r2_drift_fixtures()
        data_dir = tmp_path / "r2_drift_resolve"
        iid = await _seed_paused_drift_with_ask_user(data_dir, "s-r2-dr")

        # 1. Reopen on DRIFTED surface, human resolves ask_user while still paused(implementation-drift),
        #    then call recover() again while still drifted -> MUST preserve running call & NOT pair interrupted-unknown!
        srv_drift = create_agent_server(
            data_dir=data_dir,
            profiles=[_mk_prof()],
            providers=[prov],
            registered_tools=[_mk_tool("y")],  # drifted!
            protocol=MockProtocol([]),
        )
        try:
            sess_d = await srv_drift.open_session("s-r2-dr")
            assert sess_d.implementation_info()["compatible"] is False
            assert sess_d.get_conversation("main")["lifecycle"] == "paused"
            assert sess_d.get_conversation("main")["pauseReason"] == "implementation-drift"

            await sess_d.interactions.resolve(iid, {"answer": "HUMAN_ANSWER_42"})
            inter_rec = sess_d._journal.records.get(f"interaction:{iid}")
            assert isinstance(inter_rec, dict) and inter_rec["status"] == "resolved"
            cref = inter_rec["callRef"]

            # Second recover() while still drifted MUST NOT clobber call:<cref> or pair interrupted-unknown!
            await sess_d.recover()
            rec_after_drift = sess_d.get_conversation("main")
            assert rec_after_drift["lifecycle"] == "paused"
            assert rec_after_drift["pauseReason"] == "implementation-drift"
            call_after_drift = sess_d._journal.records.get(f"call:{cref}")
            assert isinstance(call_after_drift, dict) and call_after_drift["status"] == "running"
            assert [m["role"] for m in sess_d.messages("main")] == ["user", "assistant"]
            await sess_d.close()
        finally:
            await srv_drift.close()

        # 2. Reopen on COMPATIBLE surface and call recover() -> flips paused(implementation-drift) -> active,
        #    delivers HUMAN_ANSWER_42 via resume_recovered_interactions, pairs role:"tool", and completes turn!
        sampled: list[list[dict[str, Any]]] = []

        def _h(req: dict[str, Any]) -> dict[str, Any]:
            sampled.append(list(req["payload"]["messages"]))
            return {"text": "received-42", "stop": "stop"}

        srv_ok = create_agent_server(
            data_dir=data_dir,
            profiles=[_mk_prof()],
            providers=[prov],
            registered_tools=[_mk_tool("x")],  # compatible!
            protocol=MockProtocol(_h),
        )
        try:
            sess_ok = await srv_ok.open_session("s-r2-dr")
            assert sess_ok.implementation_info()["compatible"] is True
            await sess_ok.recover()
            await sess_ok.when_idle(timeout_s=5.0)

            assert len(sampled) == 1
            assert [m["role"] for m in sampled[0]] == ["system", "user", "assistant", "tool"]
            assert "HUMAN_ANSWER_42" in str(sampled[0][3].get("content", ""))
            assert sampled[0][3].get("isError") is not True
            msgs_final = sess_ok.messages("main")
            assert [m["role"] for m in msgs_final] == ["user", "assistant", "tool", "assistant"]
            assert "HUMAN_ANSWER_42" in str(msgs_final[2].get("content", ""))
            assert msgs_final[3]["content"] == "received-42"
            await sess_ok.close()
        finally:
            await srv_ok.close()

    asyncio.run(run())


# ===========================================================================
# Pre-Release Polish Regression Suite (P1-1, P1-2, P2-2, P2-3, P2-5, Item 6)
# ===========================================================================


def test_pre_release_p1_1_wide_subtree_close_durable_intent_crash_recovery(tmp_path: Path) -> None:
    """P1-1: Multi-batch wide subtree close writes subtree-close:<targetId> in Batch 1, blocks unclosed descendants on crash reopen, and recover() finishes sealing without touching ephemeral-parent persistent children."""
    import shutil
    from solaris_agent.records.closure import point_ready

    async def run() -> None:
        prov = _provider([{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}])
        p_root = define_profile(
            id="root",
            instructions="ROOT",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["child"], "maxDepth": 4, "maxOpenChildren": 100},
        )
        p_child = define_profile(
            id="child",
            instructions="CHILD",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["child"], "maxDepth": 4, "maxOpenChildren": 100},
        )

        src_dir = tmp_path / "p1_1_src"
        srv = create_agent_server(
            data_dir=src_dir,
            profiles=[p_root, p_child],
            providers=[prov],
            protocol=MockProtocol([{"text": "eph-done"}, {"text": "pers-still-alive"}]),
        )
        try:
            sess = await srv.create_session(session_id="s-wide", profile_id="root")
            await sess.conversations.create(
                profile_id="child",
                parent_id="main",
                conversation_id="target",
                retention="persistent",
            )
            # Create 55 persistent children under 'target' with ~12 KiB metadata each (~660 KiB > 512 KiB)
            # so Phase 1 itself MUST split across >= 2 batches!
            big_pad = "Z" * 12_000
            child_ids: list[str] = []
            for i in range(55):
                cid_i = f"desc_{i:02d}"
                child_ids.append(cid_i)
                await sess.conversations.create(
                    profile_id="child",
                    parent_id="target",
                    conversation_id=cid_i,
                    retention="persistent",
                    metadata={"pad": big_pad, "idx": i},
                )
            # Add a grandchild under the last child to verify deep ancestry blocking & recovery
            await sess.conversations.create(
                profile_id="child",
                parent_id="desc_54",
                conversation_id="grand_54",
                retention="persistent",
                metadata={"pad": big_pad},
            )
            await sess.conversations.set_foreground("desc_54")
            seq_before_close = sess._journal.seq

            res = await sess.conversations.terminate("target")
            assert res["lifecycle"] == "closed"
            assert point_ready(sess._journal.records) is True
            assert sess._journal.records.get("subtree-close:target") is None
            journal_path = sess._journal.path
            await sess.close()

            raw_lines = journal_path.read_text(encoding="utf-8").splitlines()
            close_rows = [json.loads(ln) for ln in raw_lines[seq_before_close:]]
            assert len(close_rows) >= 2, f"expected >=2 close batches, got {len(close_rows)}"
            for row_bytes_ln in raw_lines[seq_before_close:]:
                assert len(row_bytes_ln.encode("utf-8")) + 1 <= 524_288

            # Verify Batch 1 wrote durable subtree-close:target, closed 'target', reset foreground,
            # left some descendants unclosed, and did NOT emit safePoint!
            batch1_changes = {ch["id"]: ch["value"] for ch in close_rows[0]["changes"]}
            assert isinstance(batch1_changes.get("subtree-close:target"), dict)
            assert batch1_changes["subtree-close:target"]["status"] == "closing"
            assert batch1_changes["subtree-close:target"]["targetConversationId"] == "target"
            assert batch1_changes["conversation:target"]["lifecycle"] == "closed"
            assert batch1_changes["session:meta"]["foregroundConversationId"] == "main"
            assert not any(k.startswith("point:") for k in batch1_changes)

            unclosed_after_b1 = [
                cid for cid in [*child_ids, "grand_54"] if f"conversation:{cid}" not in batch1_changes
            ]
            assert unclosed_after_b1, "expected at least one descendant still unclosed after Batch 1"
            # Verify final batch clears subtree-close:target
            final_changes = {ch["id"]: ch["value"] for ch in close_rows[-1]["changes"]}
            assert "subtree-close:target" in final_changes and final_changes["subtree-close:target"] is None

            # Simulate real crash right after Batch 1 into an isolated volume directory
            crash_dir = tmp_path / "p1_1_crash"
            shutil.copytree(src_dir, crash_dir)
            crash_sess_dir = crash_dir / "sessions" / "s-wide"
            crash_journal = crash_sess_dir / "journal.jsonl"
            crash_journal.write_text("\n".join(raw_lines[: seq_before_close + 1]) + "\n", encoding="utf-8")
            crash_idx = crash_sess_dir / "index"
            if crash_idx.exists():
                shutil.rmtree(crash_idx)

            srv_crash = create_agent_server(
                data_dir=crash_dir,
                profiles=[p_root, p_child],
                providers=[prov],
                protocol=MockProtocol([]),
            )
            try:
                s_crash = await srv_crash.open_session("s-wide")
                target_desc = unclosed_after_b1[-1]
                assert s_crash.get_conversation(target_desc)["lifecycle"] == "idle"
                assert point_ready(s_crash._journal.records) is False
                assert s_crash.is_busy() is True
                assert s_crash.is_closing(target_desc) is True
                obs_desc = s_crash.snapshot_observe_item(target_desc)
                assert obs_desc is not None and obs_desc["acceptsSend"] is False

                # All admission entry points on unclosed descendant MUST reject!
                with pytest.raises(ServiceError) as e_sub:
                    await s_crash.submit("nope", conversation_id=target_desc)
                assert e_sub.value.code == "conversation-closed" and e_sub.value.status == 409

                with pytest.raises(ServiceError) as e_cfg:
                    await s_crash.conversations.configure(target_desc, max_output_tokens=1024)
                assert e_cfg.value.code == "conversation-closed" and e_cfg.value.status == 409

                with pytest.raises(ServiceError) as e_cr:
                    await s_crash.conversations.create(profile_id="child", parent_id=target_desc)
                assert e_cr.value.code == "conversation-closed" and e_cr.value.status == 409

                with pytest.raises(ServiceError) as e_pe:
                    await s_crash.post_to_inbox(conversation_id=target_desc, source="host", content="hi")
                assert e_pe.value.code == "target-closed" and e_pe.value.status == 409

                with pytest.raises(ServiceError) as e_fg:
                    await s_crash.conversations.set_foreground(target_desc)
                assert e_fg.value.code == "conversation-closed" and e_fg.value.status == 409

                with pytest.raises(ServiceError) as e_rp:
                    await s_crash.conversations.reparent(target_desc, "main")
                assert e_rp.value.code == "conversation-closed" and e_rp.value.status == 409

                with pytest.raises(ServiceError) as e_cm:
                    await s_crash.compact(target_desc)
                assert e_cm.value.code == "conversation-closed" and e_cm.value.status == 409

                with pytest.raises(ServiceError) as e_rs:
                    await s_crash.resume(conversation_id=target_desc)
                assert e_rs.value.code == "conversation-closed" and e_rs.value.status == 409

                # Explicit recover() seals ALL remaining descendants in <= 512 KiB batches & clears intent
                rec_res = await s_crash.recover()
                assert target_desc in rec_res["recoveredConversations"]
                for cid in ["target", *child_ids, "grand_54"]:
                    c_rec = s_crash.get_conversation(cid)
                    assert c_rec is not None and c_rec["lifecycle"] == "closed"
                    assert isinstance(c_rec.get("closedAt"), str) and c_rec["closedAt"]
                    assert c_rec.get("stagedEvents") == []
                assert s_crash._journal.records.get("subtree-close:target") is None
                assert point_ready(s_crash._journal.records) is True
                await s_crash.close()
            finally:
                await srv_crash.close()

            # Negative control: ephemeral parent auto-closing cleanly MUST NOT cause recover()
            # to close its surviving persistent child!
            s_eph = await srv.create_session(session_id="s-eph-ctrl", profile_id="root")
            await s_eph.conversations.create(
                profile_id="child",
                parent_id="main",
                conversation_id="eph_p",
                retention="ephemeral",
            )
            await s_eph.conversations.create(
                profile_id="child",
                parent_id="eph_p",
                conversation_id="pers_k",
                retention="persistent",
            )
            await s_eph.submit("finish ephemeral", conversation_id="eph_p")
            await s_eph.when_idle(timeout_s=5.0)
            assert s_eph.get_conversation("eph_p")["lifecycle"] == "closed"
            assert s_eph.get_conversation("pers_k")["lifecycle"] == "idle"
            assert s_eph._journal.records.get("subtree-close:eph_p") is None
            await s_eph.close()

            s_eph2 = await srv.open_session("s-eph-ctrl")
            await s_eph2.recover()
            assert s_eph2.get_conversation("pers_k")["lifecycle"] == "idle"
            await s_eph2.submit("still works", conversation_id="pers_k")
            await s_eph2.when_idle(timeout_s=5.0)
            assert s_eph2.turns("pers_k")[-1]["output"] == "pers-still-alive"
            await s_eph2.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_pre_release_p1_2_live_update_surface_vs_cold_open_fallback_phase(tmp_path: Path) -> None:
    """P1-2: Live sessions use surface_update/execution phase, while genuine cold open_session uses open phase."""
    async def run() -> None:
        prov_ab = _provider([
            {"id": "a", "contextTokens": 32_000, "maxOutputTokens": 4_096},
            {"id": "b", "contextTokens": 32_000, "maxOutputTokens": 4_096},
        ])
        prov_b_only = _provider([
            {"id": "b", "contextTokens": 32_000, "maxOutputTokens": 4_096},
        ])
        seen_phases: list[str] = []

        def _policy(ctx: dict[str, Any]) -> dict[str, Any]:
            seen_phases.append(ctx["phase"])
            if ctx["phase"] in ("surface_update", "execution", "rebind"):
                return {"action": "fallback", "model": "prov/b"}
            return {"action": "reject"}

        srv = create_agent_server(
            data_dir=tmp_path / "p1_2",
            profiles=[
                define_profile(
                    id="root",
                    instructions="ROOT",
                    models={"default": "prov/a", "allowed": ["prov/a", "prov/b"]},
                )
            ],
            providers=[prov_ab],
            binding_fallback=_policy,
            protocol=MockProtocol([{"text": "live-fallback-ok"}, {"text": "after-rebind-ok"}]),
        )
        try:
            s_live = await srv.create_session(session_id="s-live", profile_id="root")
            s_cold_src = await srv.create_session(session_id="s-cold", profile_id="root")
            seen_phases.clear()

            # Retire prov/a via live update_surface -> MUST succeed via surface_update phase (never open!)
            await srv.update_surface(
                profiles=[
                    define_profile(
                        id="root",
                        instructions="ROOT",
                        models={"default": "prov/b", "allowed": ["prov/b"]},
                    )
                ],
                providers=[prov_b_only],
            )
            assert "surface_update" in seen_phases
            assert "open" not in seen_phases

            # Live handle stays compatible (evaluated with phase='execution') and next submit falls back cleanly
            seen_phases.clear()
            assert s_live.implementation_info()["compatible"] is True
            assert seen_phases and all(p == "execution" for p in seen_phases)
            await s_live.submit("run live")
            await s_live.when_idle(timeout_s=5.0)
            assert s_live.turns("main")[-1]["output"] == "live-fallback-ok"
            assert s_live.get_conversation("main")["activeBinding"]["model"] == "prov/b"

            # Close s_cold_src WITHOUT materializing prov/b on disk (disk still holds prov/a), then genuine cold open!
            assert s_cold_src.get_conversation("main")["activeBinding"]["model"] == "prov/a"
            assert s_cold_src.implementation_info()["compatible"] is True
            await s_cold_src.close()

            seen_phases.clear()
            s_cold = await srv.open_session("s-cold")
            assert "open" in seen_phases
            assert s_cold.implementation_info()["compatible"] is False
            with pytest.raises(ServiceError) as exc_inc:
                await s_cold.submit("must fail on cold open reject")
            assert exc_inc.value.code == "implementation-incompatible" and exc_inc.value.status == 409

            # Explicit rebind() clears cold-drifted flag and restores execution phase compatibility
            rebind_info = await s_cold.rebind()
            assert rebind_info["compatible"] is True
            assert s_cold.get_conversation("main")["activeBinding"]["model"] == "prov/b"
            await s_cold.submit("run after rebind")
            await s_cold.when_idle(timeout_s=5.0)
            assert s_cold.turns("main")[-1]["output"] == "after-rebind-ok"

            await s_live.close()
            await s_cold.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_pre_release_p2_2_unified_event_text_image_projection_dual_models() -> None:
    """P2-2: role='event' projects identical unified text across supports_image=True and supports_image=False without dropping content or text parts."""
    from solaris_agent.llm.projection import project_runtime_event

    img_part = {"type": "image", "mediaType": "image/png", "bytes": 42, "data": "iVBORw0KGgo="}
    msgs = [
        {
            "role": "event",
            "event": "conversation_inbox_delivery",
            "content": "BASE_CONTENT",
            "parts": [{"type": "text", "text": "EXTRA_PART_TEXT"}, img_part],
        },
        {
            "role": "event",
            "event": "conversation_inbox_delivery",
            "content": "DEDUP_TEXT",
            "parts": [{"type": "text", "text": "DEDUP_TEXT"}, img_part],
        },
        {
            "role": "event",
            "event": "conversation_inbox_delivery",
            "content": "",
            "parts": [{"type": "text", "text": "ONLY_PART_TEXT"}],
        },
    ]

    wire_img = provider_tool_receipt_messages(msgs, supports_image=True)
    wire_txt = provider_tool_receipt_messages(msgs, supports_image=False)

    # Message 0: both preserve BASE_CONTENT + EXTRA_PART_TEXT
    assert wire_img[0]["content"] == "BASE_CONTENT\nEXTRA_PART_TEXT"
    assert len(wire_img[0]["parts"]) == 1 and wire_img[0]["parts"][0]["type"] == "image"
    assert wire_txt[0]["content"].startswith("BASE_CONTENT\nEXTRA_PART_TEXT\n[Image omitted:")
    assert "parts" not in wire_txt[0]

    proj_img = project_runtime_event(wire_img[0])
    proj_txt = project_runtime_event(wire_txt[0])
    proj_raw = project_runtime_event(msgs[0])
    assert proj_img.text == '<runtime_event name="conversation_inbox_delivery">BASE_CONTENT\nEXTRA_PART_TEXT</runtime_event>'
    assert proj_raw.text == proj_img.text
    assert len(proj_img.live_images) == 1
    assert proj_txt.text.startswith('<runtime_event name="conversation_inbox_delivery">BASE_CONTENT\nEXTRA_PART_TEXT\n[Image omitted:')
    assert proj_txt.live_images == ()

    # Message 1: duplicate text part NOT duplicated on either model
    assert wire_img[1]["content"] == "DEDUP_TEXT"
    assert wire_txt[1]["content"].startswith("DEDUP_TEXT\n[Image omitted:")

    # Message 2: empty content + text-only part identical on both models
    assert wire_img[2]["content"] == "ONLY_PART_TEXT" and "parts" not in wire_img[2]
    assert wire_txt[2]["content"] == "ONLY_PART_TEXT" and "parts" not in wire_txt[2]


def test_pre_release_p2_3_sideband_record_event_rejects_created_at_and_unknown_keys(tmp_path: Path) -> None:
    """P2-3: Public SidebandCommit.record_event rejects createdAt & unknown keys (400 invalid-input) while internal build_staged_event & conversation_ask work cleanly."""
    from solaris_agent import SidebandCommit
    from solaris_agent.records.runtime_event import build_staged_event

    async def run() -> None:
        sc = SidebandCommit(target_closed=False)
        with pytest.raises(ServiceError) as e_ca:
            sc.record_event({
                "event": "conversation_consulted",
                "content": "hello",
                "createdAt": "1999-01-01T00:00:00.000Z",
            })
        assert e_ca.value.code == "invalid-input" and e_ca.value.status == 400
        assert e_ca.value.details.get("field") == "createdAt"

        with pytest.raises(ServiceError) as e_unk:
            sc.record_event({
                "event": "conversation_consulted",
                "content": "hello",
                "unexpectedKey": 123,
            })
        assert e_unk.value.code == "invalid-input" and e_unk.value.status == 400
        assert e_unk.value.details.get("field") == "unexpectedKey"

        # Valid public call succeeds and assigns runtime createdAt
        sc.record_event({"event": "conversation_consulted", "content": "valid", "meta": {"from": "a"}})
        assert len(sc.events) == 1
        assert isinstance(sc.events[0]["createdAt"], str) and sc.events[0]["createdAt"]

        # Internal build_staged_event still preserves explicit createdAt
        staged = build_staged_event(
            event="conversation_consulted",
            content="internal",
            created_at="2026-01-01T00:00:00.000Z",
        )
        assert staged["createdAt"] == "2026-01-01T00:00:00.000Z"

        # End-to-end conversation_ask works cleanly through SidebandCommit.record_event
        prov = _provider([{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}])
        p_lead = define_profile(
            id="lead",
            instructions="LEAD",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["peer"], "maxDepth": 2, "maxOpenChildren": 4},
        )
        p_peer = define_profile(id="peer", instructions="PEER", models={"default": "prov/fast"})

        ask_calls = {"n": 0}

        def _ask_handler(req: dict[str, Any]) -> dict[str, Any]:
            ask_calls["n"] += 1
            msgs = req["payload"]["messages"]
            if any("Cross-conversation consultation from" in str(m.get("content", "")) for m in msgs):
                return {"text": "peer-answer-42", "stop": "stop"}
            if ask_calls["n"] == 1:
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{
                        "id": "ask_1",
                        "name": "conversation_ask",
                        "arguments": json.dumps({"targetId": "peer_1", "question": "status?"}),
                    }],
                }
            return {"text": "lead-done", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path / "p2_3_ask",
            profiles=[p_lead, p_peer],
            providers=[prov],
            protocol=MockProtocol(_ask_handler),
        )
        try:
            sess = await srv.create_session(session_id="s-ask", profile_id="lead")
            await sess.conversations.create(profile_id="peer", parent_id="main", conversation_id="peer_1")
            await sess.submit("ask peer")
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["output"] == "lead-done"
            peer_msgs = sess.messages("peer_1")
            assert any(m.get("role") == "event" and m.get("event") == "conversation_consulted" for m in peer_msgs)
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_pre_release_p2_5_model_defaults_per_generation_cache_isolation(tmp_path: Path) -> None:
    """P2-5: server.model_defaults() is precomputed per HostSurfaceSnapshot generation, mutation-isolated, and exposes model-level protocol overrides + fallbackEffort."""
    async def run() -> None:
        prov1 = {
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://api.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "secret-ref"},
            "models": [
                {"id": "m1", "contextTokens": 32_000, "maxOutputTokens": 4_096, "reasoningEfforts": ["low", "high"]},
                {"id": "m2", "type": "anthropic-messages", "contextTokens": 64_000, "maxOutputTokens": 8_192, "reasoningEfforts": ["medium"]},
            ],
        }
        prof1 = define_profile(id="root", instructions="R", models={"default": "prov/m2", "allowed": ["prov/m1", "prov/m2"]})
        srv = create_agent_server(
            data_dir=tmp_path / "p2_5",
            profiles=[prof1],
            providers=[prov1],
            protocol=MockProtocol([]),
        )
        try:
            cached_ref = srv._surface.model_defaults
            assert cached_ref["generation"] == 1
            snap_a = srv.model_defaults()
            assert snap_a is cached_ref
            assert isinstance(snap_a, dict)
            assert isinstance(snap_a["profiles"]["root"]["allowedModels"], list)
            assert snap_a["models"]["prov/m1"]["protocol"] == "chat-completions"
            assert snap_a["models"]["prov/m2"]["protocol"] == "anthropic-messages"
            assert snap_a["profiles"]["root"]["defaultEffort"] is None
            assert snap_a["profiles"]["root"]["fallbackEffort"] == "medium"
            assert "effectiveDefaultEffort" not in snap_a["profiles"]["root"]
            assert json.loads(json.dumps(snap_a)) == snap_a

            # In-place mutation on the frozen O(1) view MUST raise TypeError without corrupting cached surface
            with pytest.raises(TypeError):
                snap_a["generation"] = 999
            with pytest.raises(TypeError):
                snap_a["profiles"]["root"]["allowedModels"].append("CORRUPTED")
            with pytest.raises(TypeError):
                snap_a["models"]["prov/m2"]["reasoningEfforts"].clear()

            # .copy() returns an isolated plain mutable deep copy
            mutable_copy = snap_a.copy()
            assert type(mutable_copy) is dict
            mutable_copy["generation"] = 999
            mutable_copy["profiles"]["root"]["allowedModels"].append("CORRUPTED")
            mutable_copy["models"]["prov/m2"]["reasoningEfforts"].clear()

            snap_b = srv.model_defaults()
            assert snap_b is cached_ref
            assert snap_b["generation"] == 1
            assert snap_b["profiles"]["root"]["allowedModels"] == ["prov/m1", "prov/m2"]
            assert snap_b["models"]["prov/m2"]["reasoningEfforts"] == ["medium"]

            # Surface update refreshes cached snapshot on new generation
            prov2 = {
                **prov1,
                "models": [
                    {"id": "m1", "contextTokens": 32_000, "maxOutputTokens": 4_096, "reasoningEfforts": ["low", "high"]},
                    {"id": "m2", "type": "openai-responses", "contextTokens": 64_000, "maxOutputTokens": 8_192, "reasoningEfforts": ["low"]},
                ],
            }
            await srv.update_surface(providers=[prov2], profiles=[prof1])
            snap_c = srv.model_defaults()
            assert snap_c["generation"] == 2
            assert snap_c["models"]["prov/m2"]["protocol"] == "openai-responses"
            assert snap_c["profiles"]["root"]["fallbackEffort"] == "low"
        finally:
            await srv.close()

    asyncio.run(run())


def test_pre_release_item6_per_conversation_when_idle_exports_accepts_send_and_cleanup(tmp_path: Path) -> None:
    """Item 6: conversation.when_idle() waits ONLY on target conversation, root exports are hygienic, acceptsSend reflects closing barrier, and total_session_tokens alias is removed."""
    import solaris_agent

    # Root export hygiene
    for required_export in (
        "RUNTIME_EVENT_KINDS",
        "PERSISTENT_RUNTIME_EVENT_KINDS",
        "TRANSIENT_RUNTIME_EVENT_KINDS",
        "SidebandCommit",
    ):
        assert hasattr(solaris_agent, required_export), f"missing root export: {required_export}"
    for banned_export in (
        "HostSurfaceSnapshot",
        "ToolGroupState",
        "project_model_defaults",
        "effective_default_effort",
        "resolve_fallback_effort",
    ):
        assert not hasattr(solaris_agent, banned_export), f"internal symbol leaked to root: {banned_export}"

    async def run() -> None:
        prov = _provider([{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}])
        p_root = define_profile(
            id="root",
            instructions="ROOT",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 2, "maxOpenChildren": 10},
        )
        p_worker = define_profile(id="worker", instructions="WORKER", models={"default": "prov/fast"})

        a_started = asyncio.Event()
        a_release = asyncio.Event()

        async def _sibling_handler(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            user_txt = " ".join(str(m.get("content", "")) for m in msgs if m.get("role") == "user")
            if "BLOCK_A" in user_txt:
                a_started.set()
                await a_release.wait()
                return {"text": "a-done", "stop": "stop"}
            return {"text": "b-done", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path / "item6",
            profiles=[p_root, p_worker],
            providers=[prov],
            protocol=MockProtocol(_sibling_handler),
        )
        try:
            sess = await srv.create_session(session_id="s-item6", profile_id="root")
            # Dead alias removed
            assert not hasattr(sess, "total_session_tokens")

            await sess.conversations.create(profile_id="worker", parent_id="main", conversation_id="sib_a")
            await sess.conversations.create(profile_id="worker", parent_id="main", conversation_id="sib_b")
            h_a = sess.conversations.get("sib_a")
            h_b = sess.conversations.get("sib_b")

            # Block sib_a on an unreleased LLM turn
            await h_a.submit("BLOCK_A")
            await asyncio.wait_for(a_started.wait(), timeout=2.0)

            # Submit fast turn to sib_b -> sib_b.when_idle() MUST return promptly without waiting for sib_a!
            await h_b.submit("FAST_B")
            await h_b.when_idle(timeout_s=1.0)
            assert h_b.turns()[-1]["output"] == "b-done"
            assert h_a.record()["lifecycle"] == "active"

            # Meanwhile sib_a.when_idle() times out while sib_a is still blocked
            with pytest.raises(TimeoutError):
                await h_a.when_idle(timeout_s=0.05)

            # Observe acceptsSend is False during active in-memory closing barrier
            assert sess.snapshot_observe_item("sib_b")["acceptsSend"] is True
            sess._closing_conversations["sib_b"] = 1
            try:
                assert sess.snapshot_observe_item("sib_b")["acceptsSend"] is False
            finally:
                sess._closing_conversations.pop("sib_b", None)
            assert sess.snapshot_observe_item("sib_b")["acceptsSend"] is True

            # Release sib_a and finish cleanly
            a_release.set()
            await h_a.when_idle(timeout_s=2.0)
            assert h_a.turns()[-1]["output"] == "a-done"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ===========================================================================
# Pre-Release Polish Independent Audit Fixes (P1-1, P1-2, P1-3, P2-1)
# ===========================================================================


def test_pre_release_r3_p1_1_callable_only_update_surface_preserves_model_defaults_generation(tmp_path: Path) -> None:
    """R3 P1-1: Callable-only update_surface refresh preserves old generation on cached server.model_defaults()."""
    async def run() -> None:
        prov = _provider([{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}])

        def _mk_tool(tag: str):
            async def _exec(args: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
                return {"tag": tag}

            return define_tool(
                name="ping",
                description="Ping tool",
                parameters={"type": "object", "properties": {}, "additionalProperties": False},
                execute=_exec,
            )

        prof = define_profile(
            id="root",
            instructions="ROOT",
            models={"default": "prov/fast"},
            tools=["ping"],
        )
        srv = create_agent_server(
            data_dir=tmp_path / "r3_p1_1",
            profiles=[prof],
            providers=[prov],
            registered_tools=[_mk_tool("v1")],
            protocol=MockProtocol([]),
        )
        try:
            before_gen = srv.model_defaults()["generation"]
            assert before_gen == 1

            upd = await srv.update_surface(registered_tools=[_mk_tool("v2")])
            assert upd["changed"] is False
            assert upd["generation"] == before_gen
            assert srv.model_defaults()["generation"] == before_gen
            assert srv._surface.model_defaults["generation"] == before_gen
        finally:
            await srv.close()

    asyncio.run(run())


def test_pre_release_r3_p1_2_compacted_context_anchor_unified_across_three_wire_encoders() -> None:
    """R3 P1-2: compacted_context_anchor (raw_anchor) preserves merged content + non-duplicate text parts + live images uniformly across all 3 wire encoders."""
    from solaris_agent.llm.anthropic_messages import _wire_input as anth_wire
    from solaris_agent.llm.chat_completions import _wire_input as chat_wire
    from solaris_agent.llm.openai_responses import _wire_input as resp_wire

    img_part = {"type": "image", "mediaType": "image/png", "bytes": 42, "data": "iVBORw0KGgo="}
    cases = [
        (
            "text_only_mixed",
            {
                "role": "event",
                "event": "compacted_context_anchor",
                "content": "ANCHOR_BASE",
                "parts": [{"type": "text", "text": "ANCHOR_EXTRA"}],
            },
            "ANCHOR_BASE\nANCHOR_EXTRA",
            0,
        ),
        (
            "text_and_image_mixed",
            {
                "role": "event",
                "event": "compacted_context_anchor",
                "content": "ANCHOR_BASE",
                "parts": [{"type": "text", "text": "ANCHOR_EXTRA"}, img_part],
            },
            "ANCHOR_BASE\nANCHOR_EXTRA",
            1,
        ),
        (
            "dedup_identical_text_and_image",
            {
                "role": "event",
                "event": "compacted_context_anchor",
                "content": "ANCHOR_SAME",
                "parts": [{"type": "text", "text": "ANCHOR_SAME"}, img_part],
            },
            "ANCHOR_SAME",
            1,
        ),
    ]

    for _label, anchor_msg, expected_text, expected_imgs in cases:
        payload = {
            "model": "fast",
            "maxOutputTokens": 1024,
            "messages": [
                {"role": "system", "content": "SYS"},
                anchor_msg,
            ],
        }

        # 1. chat-completions
        cw = chat_wire(payload)
        user_cw = [m for m in cw["messages"] if m["role"] == "user"]
        assert len(user_cw) == 1
        if expected_imgs == 0:
            assert user_cw[0]["content"] == expected_text
        else:
            blocks = user_cw[0]["content"]
            assert isinstance(blocks, list)
            text_blocks = [b["text"] for b in blocks if b.get("type") == "text"]
            img_blocks = [b for b in blocks if b.get("type") == "image_url"]
            assert text_blocks == [expected_text]
            assert len(img_blocks) == expected_imgs

        # 2. anthropic-messages
        aw = anth_wire(payload)
        user_aw = [m for m in aw["messages"] if m["role"] == "user"]
        assert len(user_aw) == 1
        a_blocks = user_aw[0]["content"]
        a_texts = [b["text"] for b in a_blocks if b.get("type") == "text"]
        a_imgs = [b for b in a_blocks if b.get("type") == "image"]
        assert a_texts == [expected_text]
        assert len(a_imgs) == expected_imgs

        # 3. openai-responses
        rw = resp_wire(payload)
        user_rw = [m for m in rw["input"] if m.get("role") == "user"]
        assert len(user_rw) == 1
        r_parts = user_rw[0]["content"]
        r_texts = [p["text"] for p in r_parts if p.get("type") == "input_text"]
        r_imgs = [p for p in r_parts if p.get("type") == "input_image"]
        assert r_texts == [expected_text]
        assert len(r_imgs) == expected_imgs


def test_pre_release_r3_p1_3_ancestor_close_clears_nested_subtree_close_intent(tmp_path: Path) -> None:
    """R3 P1-3: Closing an ancestor subtree clears nested open subtree-close:<descendant> intents and restores quiescence."""
    from solaris_agent.records.closure import point_ready
    from solaris_agent.records.conversation import (
        conversation_change,
        find_open_subtree_close_targets,
        subtree_close_change,
    )
    from solaris_agent.util.json_copy import clone
    from solaris_agent.util.time import now

    async def run() -> None:
        prov = _provider([{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}])
        p_node = define_profile(
            id="node",
            instructions="NODE",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["node"], "maxDepth": 5, "maxOpenChildren": 10},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "r3_p1_3",
            profiles=[p_node],
            providers=[prov],
            protocol=MockProtocol([]),
        )
        try:
            sess = await srv.create_session(session_id="s-nested", profile_id="node")
            await sess.conversations.create(profile_id="node", parent_id="main", conversation_id="outer")
            await sess.conversations.create(profile_id="node", parent_id="outer", conversation_id="inner")
            await sess.conversations.create(profile_id="node", parent_id="inner", conversation_id="leaf")

            # Simulate mid-close crash on 'inner': inner is closed, subtree-close:inner is 'closing', leaf still 'idle'
            stamp = now()
            inner_upd = clone(sess.get_conversation("inner"))
            inner_upd["lifecycle"] = "closed"
            inner_upd["closedAt"] = stamp
            inner_upd["updatedAt"] = stamp
            sess.commit_changes([
                conversation_change(inner_upd),
                subtree_close_change("inner", started_at=stamp),
            ])
            assert find_open_subtree_close_targets(sess._journal.records) == {"inner"}
            assert point_ready(sess._journal.records) is False
            assert sess.is_busy() is True
            assert sess.get_conversation("leaf")["lifecycle"] == "idle"

            # Closing ancestor 'outer' MUST seal outer+leaf AND clear nested subtree-close:inner!
            await sess.conversations.terminate("outer")
            for cid in ("outer", "inner", "leaf"):
                assert sess.get_conversation(cid)["lifecycle"] == "closed"
            assert find_open_subtree_close_targets(sess._journal.records) == set()
            assert point_ready(sess._journal.records) is True
            assert sess.is_busy() is False

            # Quiescent session MUST now fork cleanly!
            forked = await srv.fork_session(source_session_id="s-nested", new_session_id="s-nested-fork")
            assert forked.get_conversation("outer")["lifecycle"] == "closed"
            assert forked.get_conversation("leaf")["lifecycle"] == "closed"
            await forked.close()
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_pre_release_r3_p2_1_subtree_close_key_is_branch_scoped() -> None:
    """R3 P2-1: _is_branch_scoped_key includes SUBTREE_CLOSE_PREFIX so rewind snapshots never leak stale close intents."""
    from solaris_agent.session.timeline import _is_branch_scoped_key

    assert _is_branch_scoped_key("subtree-close:child_1") is True
