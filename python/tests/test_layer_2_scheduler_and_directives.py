"""Layer 2 Scheduler, 11-Phase ReActLoop & Orthogonal Directive adversarial tests."""

import asyncio
import json
from pathlib import Path
import pytest

from solaris_agent import ServiceError, create_agent_server, define_profile, define_tool
from .helpers import DEFAULT_PROVIDER, MockProtocol


def test_p0_6_followup_queued_during_active_turn_waits_for_turn_1(tmp_path: Path):
    async def run():
        entered = asyncio.Event()
        release = asyncio.Event()

        async def gate_exec(_a, _c):
            entered.set()
            await release.wait()
            return {"done": True}

        gate_tool = define_tool(name="gate", description="Gate", parameters={"type": "object"}, execute=gate_exec)
        prof = define_profile(id="main", instructions="Main", models={"default": "prov/fast"}, tools=["gate"])
        proto = MockProtocol([
            {"text": "", "stop": "tools", "toolCalls": [{"id": "g1", "name": "gate", "arguments": "{}"}]},
            {"text": "turn-1-complete", "stop": "stop"},
            {"text": "turn-2-complete", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path, profiles=[prof], providers=[DEFAULT_PROVIDER], registered_tools=[gate_tool], protocol=proto
        )
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("msg-1")
            await entered.wait()

            # Queue followUp while Turn 1 is mid-tool -> MUST NOT enter Turn 1's second model call!
            await sess.directive("followUp", [{"type": "message", "content": "msg-2"}])
            release.set()
            await sess.when_idle()

            # Request #2 (Turn 1 completion) MUST NOT see msg-2!
            req2_users = [m["content"] for m in proto.requests[1]["payload"]["messages"] if m["role"] == "user"]
            assert req2_users == ["msg-1"]
            # Request #3 (Turn 2) sees both msg-1 and msg-2!
            req3_users = [m["content"] for m in proto.requests[2]["payload"]["messages"] if m["role"] == "user"]
            assert req3_users == ["msg-1", "msg-2"]
            turns = sess.turns("main")
            assert len(turns) == 2
            assert turns[0]["output"] == "turn-1-complete"
            assert turns[1]["output"] == "turn-2-complete"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p0_7_scheduling_overlap_and_late_results_retained_across_steps(tmp_path: Path):
    async def run():
        slow_release = asyncio.Event()
        fast_tool = define_tool(
            name="fast_op", description="Fast",
            parameters={"type": "object", "properties": {"queue_id": {"type": "string"}}},
            execute=lambda args, _c: {"fast": True, "echoQueueId": args.get("queue_id")},
        )

        async def slow_exec(_a, _c):
            await slow_release.wait()
            return {"slow": "LATE_VALUE_42"}

        slow_tool = define_tool(name="slow_op", description="Slow", parameters={"type": "object"}, execute=slow_exec)
        prof = define_profile(
            id="main", instructions="Sched", models={"default": "prov/fast"},
            tools=["fast_op", "slow_op"], tool_scheduling={"maxConcurrentTools": 4},
        )

        step = 0

        def script(req):
            nonlocal step
            step += 1
            if step == 1:
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "f1", "name": "fast_op", "arguments": json.dumps({"queue_id": "host-owned-q"})},
                        {"id": "s1", "name": "slow_op", "arguments": "{}"},
                    ],
                }
            if step == 2:
                # Release slow_op now while model does an intermediate step!
                slow_release.set()
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "f2", "name": "fast_op", "arguments": "{}"}],
                }
            return {"text": "final-synth", "stop": "stop"}

        proto = MockProtocol(script)
        srv = create_agent_server(
            data_dir=tmp_path, profiles=[prof], providers=[DEFAULT_PROVIDER],
            registered_tools=[fast_tool, slow_tool], protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("overlap test")
            await sess.when_idle()

            # Zero schema pollution: host-owned queue_id parameter preserved verbatim!
            wire_fast = next(t for t in proto.requests[0]["payload"]["tools"] if t["name"] == "fast_op")
            assert wire_fast["parameters"] == {"type": "object", "properties": {"queue_id": {"type": "string"}}}
            # Step 2 received fast_op result + running ACK for slow_op!
            step2_tools = [m["content"] for m in proto.requests[1]["payload"]["messages"] if m["role"] == "tool"]
            assert any("host-owned-q" in c for c in step2_tools)
            assert any('"status":"running"' in c or '"status":"queued"' in c for c in step2_tools)
            # Step 3 retains late tool_scheduling_results containing LATE_VALUE_42!
            step3_all = json.dumps(proto.requests[2]["payload"]["messages"])
            assert "LATE_VALUE_42" in step3_all
            assert sess.turns("main")[-1]["output"] == "final-synth"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p0_8_concurrent_identical_directive_request_ids_single_flight_atomic(tmp_path: Path):
    async def run():
        prof = define_profile(id="main", instructions="Main", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=tmp_path, profiles=[prof], providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([{"text": "once", "stop": "stop"}]),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            r1, r2, r3 = await asyncio.gather(
                sess.submit("same", request_id="req-same"),
                sess.submit("same", request_id="req-same"),
                sess.submit("same", request_id="req-same"),
            )
            assert r1["commitSeq"] == r2["commitSeq"] == r3["commitSeq"]
            await sess.when_idle()
            assert len(sess.turns("main")) == 1

            # Conflicting payload with same request_id -> 409 request-id-conflict!
            with pytest.raises(ServiceError) as exc:
                await sess.submit("different", request_id="req-same")
            assert exc.value.code == "request-id-conflict" and exc.value.status == 409
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p1_a_p1_r3_2_p1_r4_1_interrupt_cancel_running_and_queued_domain_and_serial_builtin(tmp_path: Path):
    async def run():
        slow_entered = asyncio.Event()
        slow_aborted = False
        charge_execs = 0

        async def slow_exec(_a, ctx):
            nonlocal slow_aborted
            slow_entered.set()
            try:
                await asyncio.sleep(10.0)
            except asyncio.CancelledError:
                slow_aborted = True
                raise
            return {"ok": True}

        def charge_exec(_a, _c):
            nonlocal charge_execs
            charge_execs += 1
            return {"charged": True}

        slow_tool = define_tool(name="slow_task", description="Slow", parameters={"type": "object"}, execute=slow_exec)
        charge_tool = define_tool(name="charge_card", description="Charge", parameters={"type": "object"}, execute=charge_exec)

        # Case 1: maxConcurrentTools=1, batch=[slow_task, charge_card], interrupt(planB, cancel_running_tools=True)
        step = 0
        saw_plan_b = False

        def proto_script(req):
            nonlocal step, saw_plan_b
            step += 1
            if step == 1:
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "st1", "name": "slow_task", "arguments": "{}"},
                        {"id": "cc1", "name": "charge_card", "arguments": "{}"},
                    ],
                }
            if any(m["role"] == "user" and m["content"] == "plan-B" for m in req["payload"]["messages"]):
                saw_plan_b = True
                return {"text": "plan-B-done", "stop": "stop"}
            return {"text": "unexpected", "stop": "stop"}

        srv1 = create_agent_server(
            data_dir=tmp_path / "case1",
            profiles=[define_profile(
                id="main", instructions="M", models={"default": "prov/fast"},
                tools=["slow_task", "charge_card"], tool_scheduling={"maxConcurrentTools": 1},
            )],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[slow_tool, charge_tool],
            protocol=MockProtocol(proto_script),
        )
        try:
            s1 = await srv1.create_session(profile_id="main")
            await s1.submit("start")
            await slow_entered.wait()
            await s1.directive("interrupt", [{"type": "message", "content": "plan-B"}], cancel_running_tools=True)
            await s1.when_idle(timeout_s=5.0)

            assert slow_aborted is True
            assert charge_execs == 0
            charge_fact = next(f for f in s1.tool_facts("main") if f["name"] == "charge_card")
            assert charge_fact["status"] == "not-executed"
            assert saw_plan_b is True
            assert s1.turns("main")[-1]["output"] == "plan-B-done"
            await s1.close()
        finally:
            await srv1.close()

        # Case 2 (P1-R4-1): maxConcurrentTools=4, batch=[slow_task (parallel), read_artifact (serial built-in)]
        slow_entered2 = asyncio.Event()
        slow_aborted2 = False

        async def slow_exec2(_a, _c):
            nonlocal slow_aborted2
            slow_entered2.set()
            try:
                await asyncio.sleep(10.0)
            except asyncio.CancelledError:
                slow_aborted2 = True
                raise
            return {"ok": True}

        slow_tool2 = define_tool(name="slow_task", description="Slow", parameters={"type": "object"}, execute=slow_exec2)
        step2 = 0

        def proto_script2(req):
            nonlocal step2
            step2 += 1
            if step2 == 1:
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "p1", "name": "slow_task", "arguments": "{}"},
                        {"id": "ra1", "name": "read_artifact", "arguments": json.dumps({"artifactRef": "0" * 64})},
                    ],
                }
            if any(m["role"] == "user" and m["content"] == "plan-B-serial" for m in req["payload"]["messages"]):
                return {"text": "plan-B-serial-done", "stop": "stop"}
            return {"text": "fallback", "stop": "stop"}

        srv2 = create_agent_server(
            data_dir=tmp_path / "case2",
            profiles=[define_profile(
                id="main", instructions="M", models={"default": "prov/fast"},
                tools=["slow_task"], tool_scheduling={"maxConcurrentTools": 4},
            )],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[slow_tool2],
            protocol=MockProtocol(proto_script2),
        )
        try:
            s2 = await srv2.create_session(profile_id="main")
            await s2.submit("start serial")
            await slow_entered2.wait()
            await s2.directive("interrupt", [{"type": "message", "content": "plan-B-serial"}], cancel_running_tools=True)
            await s2.when_idle(timeout_s=5.0)

            assert slow_aborted2 is True
            ra_fact = next(f for f in s2.tool_facts("main") if f["name"] == "read_artifact")
            assert ra_fact["status"] == "not-executed"
            assert s2.turns("main")[-1]["output"] == "plan-B-serial-done"
            await s2.close()
        finally:
            await srv2.close()

    asyncio.run(run())


def test_p1_b_and_p1_6_and_p2_2_paused_cancel_directive_validation_and_drifted_cancel(tmp_path: Path):
    async def run():
        # Empty steer, conflicting behaviors, oversized >1MiB args, Paused -> cancel() -> safePoints!
        ask_id_fut: asyncio.Future[str] = asyncio.get_running_loop().create_future()

        def on_inter(inter):
            if not ask_id_fut.done():
                ask_id_fut.set_result(inter["interactionId"])

        p = define_profile(
            id="main", instructions="Main", models={"default": "prov/fast", "allowed": ["prov/fast", "prov/tiny"]},
            human_interaction={"allowAskUser": True, "askTimeoutMs": 30_000},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "b1",
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([
                {"text": "", "stop": "tools", "toolCalls": [{"id": "ak1", "name": "ask_user", "arguments": json.dumps({"question": "q?"})}]},
                {"text": "fresh-ok", "stop": "stop"},
            ]),
            on_interaction=on_inter,
        )
        try:
            s = await srv.create_session(profile_id="main")
            # P1-6: Empty steer -> 400 invalid-directive
            with pytest.raises(ServiceError) as exc_e:
                await s.directive("steer", [])
            assert exc_e.value.code == "invalid-directive"
            # Conflicting slots -> 400 conflicting-behaviors
            with pytest.raises(ServiceError) as exc_c:
                await s.directive("followUp", [
                    {"type": "model", "model": "prov/fast"},
                    {"type": "model", "model": "prov/tiny"},
                ])
            assert exc_c.value.code == "conflicting-behaviors"
            # Omitted reasoningEfforts on prov/tiny rejects effort!
            with pytest.raises(ServiceError) as exc_eff:
                await s.directive("followUp", [
                    {"type": "model", "model": "prov/tiny"},
                    {"type": "effort", "effort": "low"},
                ])
            assert exc_eff.value.code == "effort-not-allowed"

            await s.submit("ask and pause")
            ask_id = await asyncio.wait_for(ask_id_fut, timeout=2.0)

            # interrupt([], cancel_running_tools=True) cancels ask_user atomically and parks in Paused(user_interrupt)!
            await s.directive("interrupt", [], cancel_running_tools=True)
            await s.when_idle(timeout_s=5.0)
            assert s.interactions.get(ask_id)["status"] == "cancelled"
            assert s.conversations.foreground().record()["lifecycle"] == "paused"
            assert s.conversations.foreground().record()["pauseReason"] == "user_interrupt"

            # P1-B: cancel() on Paused MUST mark active Turn cancelled & unlock safePoints!
            safe_before = len(s.safe_points())
            await s.conversations.foreground().cancel()
            assert s.conversations.foreground().record()["lifecycle"] == "idle"
            assert s.turns("main")[0]["status"] == "cancelled"

            await s.submit("next")
            await s.when_idle()
            assert s.turns("main")[-1]["output"] == "fresh-ok"
            assert len(s.safe_points()) > safe_before
            await s.close()
        finally:
            await srv.close()

        # P2-2: Drifted session detects host-created non-delegated child profile drift AND still allows universal cancel()!
        root_nd = define_profile(
            id="root", instructions="Root", models={"default": "prov/fast"},
            human_interaction={"allowAskUser": True, "askTimeoutMs": 30_000},
        )
        extra_v1 = define_profile(id="extra", instructions="Extra v1", models={"default": "prov/fast"})
        extra_v2 = define_profile(
            id="extra",
            instructions="Extra v2 CHANGED",
            models={"default": "prov/fast"},
            retention="ephemeral",
        )

        drift_ask_fut: asyncio.Future[str] = asyncio.get_running_loop().create_future()
        srv_d1 = create_agent_server(
            data_dir=tmp_path / "drift",
            profiles=[root_nd, extra_v1],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([
                {"text": "", "stop": "tools", "toolCalls": [{"id": "da1", "name": "ask_user", "arguments": json.dumps({"question": "hold?"})}]}
            ]),
            on_interaction=lambda i: (not drift_ask_fut.done()) and drift_ask_fut.set_result(i["interactionId"]),
        )
        sd1 = await srv_d1.create_session(session_id="drift-s", profile_id="root")
        await sd1.conversations.create(profile_id="extra", parent_id="main", conversation_id="c-extra")
        await sd1.submit("hold")
        drift_ask_id = await asyncio.wait_for(drift_ask_fut, timeout=2.0)
        await srv_d1.close()

        srv_d2 = create_agent_server(
            data_dir=tmp_path / "drift",
            profiles=[root_nd, extra_v2],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(),
        )
        try:
            sd2 = await srv_d2.open_session("drift-s")
            assert sd2.view()["implementation"]["compatible"] is False
            await sd2.recover()
            # Universal cancel() succeeds even while drifted!
            await sd2.conversations.foreground().cancel()
            assert sd2.interactions.get(drift_ask_id)["status"] == "cancelled"
            rebound = await sd2.rebind()
            assert rebound["compatible"] is True
            await sd2.close()
        finally:
            await srv_d2.close()

    asyncio.run(run())
