"""Layer 1 Conversation Core functional & adversarial tests (P0-1..P0-4, P1-1..P1-5)."""

import asyncio
import json
from pathlib import Path
import pytest

from solaris_agent import (
    ModelError,
    ServiceError,
    create_agent_server,
    define_profile,
    define_tool,
)
from .helpers import DEFAULT_PROVIDER, MockProtocol


def test_p0_1_child_birth_tools_intersection_and_non_escalation(tmp_path: Path):
    async def run():
        t_a = define_tool(name="tool_a", description="A", parameters={"type": "object"}, execute=lambda _a, _c: "a")
        t_b = define_tool(name="tool_b", description="B", parameters={"type": "object"}, execute=lambda _a, _c: "b")
        t_c = define_tool(name="tool_c", description="C", parameters={"type": "object"}, execute=lambda _a, _c: "c")

        child_prof = define_profile(
            id="child",
            instructions="Child",
            models={"default": "prov/fast"},
            tools=["tool_a", "tool_c"],  # tool_c is NOT in parent!
        )
        parent_prof = define_profile(
            id="parent",
            instructions="Parent",
            models={"default": "prov/fast"},
            tools=["tool_a", "tool_b"],
            delegation={"allowedProfiles": ["child"], "maxDepth": 2, "maxOpenChildren": 4},
        )
        proto = MockProtocol([
            {
                "text": "",
                "stop": "tools",
                "toolCalls": [{"id": "sp1", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "child", "conversationId": "c-spawn"})}],
            },
            {"text": "spawned", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[parent_prof, child_prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_a, t_b, t_c],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="parent")
            await sess.submit("spawn child")
            await sess.when_idle()

            # Delegation spawn strictly intersects parent.toolPool ∩ childProfile.tools -> ["tool_a"]!
            spawned = sess.conversations.get("c-spawn")
            assert spawned is not None
            assert spawned.record()["toolPool"] == {"mode": "locked", "tools": ["tool_a"]}

            # Host create ALSO intersects!
            host_child = await sess.conversations.create(profile_id="child", parent_id="main", conversation_id="c-host")
            assert host_child.record()["toolPool"] == {"mode": "locked", "tools": ["tool_a"]}

            # Explicit escalation request rejected with 400 tool-not-allowed!
            with pytest.raises(ServiceError) as exc:
                await sess.conversations.create(
                    profile_id="child", parent_id="main", conversation_id="c-bad", tools=["tool_a", "tool_c"]
                )
            assert exc.value.code == "tool-not-allowed"
            assert exc.value.status == 400

            # Directive cannot escalate child tools beyond toolPool boundary (403 tool-outside-pool)!
            with pytest.raises(ServiceError) as exc2:
                await host_child.directive("followUp", [{"type": "tools", "tools": ["tool_a", "tool_c"]}])
            assert exc2.value.code == "tool-outside-pool"
            assert exc2.value.status == 403
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p0_2_max_active_children_counts_non_closed_until_closed(tmp_path: Path):
    async def run():
        child_p = define_profile(id="worker", instructions="W", models={"default": "prov/fast"}, retention="persistent")
        ephem_p = define_profile(id="ephem", instructions="E", models={"default": "prov/fast"}, retention="ephemeral")
        root_p = define_profile(
            id="main",
            instructions="Main",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["worker", "ephem"], "maxDepth": 2, "maxOpenChildren": 1},
        )
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[root_p, child_p, ephem_p],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([{"text": "done", "stop": "stop"}]),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            c1 = await sess.conversations.create(profile_id="worker", parent_id="main", conversation_id="w1")
            assert c1.record()["lifecycle"] == "idle"
            # Idle persistent child STILL occupies maxActiveChildren=1!
            with pytest.raises(ServiceError) as exc:
                await sess.conversations.create(profile_id="worker", parent_id="main", conversation_id="w2")
            assert exc.value.code == "max-open-children"
            assert exc.value.status == 409

            # Closing w1 releases slot!
            await c1.terminate()
            assert c1.record()["lifecycle"] == "closed"

            # Ephemeral child closes automatically after Turn completes and releases slot!
            e1 = await sess.conversations.create(profile_id="ephem", parent_id="main", conversation_id="e1")
            await e1.submit("quick task")
            await sess.when_idle()
            assert e1.record()["lifecycle"] == "closed"

            # Next child succeeds immediately!
            w3 = await sess.conversations.create(profile_id="worker", parent_id="main", conversation_id="w3")
            assert w3.record()["lifecycle"] == "idle"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p0_3_strict_completion_synthetic_reminder_and_validator_feedback(tmp_path: Path):
    async def run():
        calls = 0

        def script(req):
            nonlocal calls
            calls += 1
            if calls == 1:
                # Model forgets to call submit_turn_output -> strict mode injects synthetic reminder!
                return {"text": "forgot schema", "stop": "stop"}
            if calls == 2:
                # Model submits bad value -> host validate rejects with feedback!
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "s1", "name": "submit_turn_output", "arguments": json.dumps({"answer": "bad"})}],
                }
            return {
                "text": "",
                "stop": "tools",
                "toolCalls": [{"id": "s2", "name": "submit_turn_output", "arguments": json.dumps({"answer": "good"})}],
            }

        def validate_out(candidate, _ctx):
            if candidate["answer"] != "good":
                return {"accepted": False, "feedback": "answer must equal good"}
            return {"accepted": True, "normalizedOutput": {"answer": "GOOD"}}

        prof = define_profile(
            id="strict",
            instructions="Strict",
            models={"default": "prov/fast"},
            completion={
                "mode": "strict",
                "outputSchema": {"type": "object", "required": ["answer"], "properties": {"answer": {"type": "string"}}},
                "validate": validate_out,
            },
        )
        proto = MockProtocol(script)
        srv = create_agent_server(data_dir=tmp_path, profiles=[prof], providers=[DEFAULT_PROVIDER], protocol=proto)
        try:
            sess = await srv.create_session(profile_id="strict")
            await sess.submit("produce answer")
            await sess.when_idle()

            turn = sess.turns("main")[-1]
            assert turn["status"] == "completed"
            assert turn["output"] == {"answer": "GOOD"}

            # P0-3: ZERO fake role: 'user' messages in history (ONLY the original host prompt!)
            user_msgs = [m for m in sess.messages("main") if m["role"] == "user"]
            assert len(user_msgs) == 1
            assert user_msgs[0]["content"] == "produce answer"
            assert any(m.get("role") == "event" and m.get("event") == "strict_mode_nudge" for m in sess.messages("main"))
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p0_4_stop_length_persists_and_survives_cold_reopen_and_empty_tools_rejected(tmp_path: Path):
    async def run():
        prof = define_profile(id="main", instructions="Main", models={"default": "prov/fast"})
        srv1 = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([{"text": "truncated text", "stop": "length"}]),
        )
        sess = await srv1.create_session(session_id="len-sess", profile_id="main")
        await sess.submit("write long")
        await sess.when_idle()
        assert sess.turns("main")[-1]["status"] == "completed"
        assert sess.turns("main")[-1]["output"] == "truncated text"
        await srv1.close()

        # Cold reopen MUST hydrate without corrupt-session!
        srv2 = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([{"text": "", "stop": "tools", "toolCalls": []}]),
        )
        try:
            reopened = await srv2.open_session("len-sess")
            assert reopened.turns("main")[-1]["output"] == "truncated text"

            # stop: 'tools' with empty toolCalls MUST fail with invalid-stream!
            await reopened.submit("empty tools")
            await reopened.when_idle()
            last_t = reopened.turns("main")[-1]
            assert last_t["status"] == "failed"
            assert last_t["code"] == "invalid-stream"
            await reopened.close()
        finally:
            await srv2.close()

    asyncio.run(run())


def test_p1_1_reparent_monotonic_depth_and_cycle_and_descendant_cancel(tmp_path: Path):
    async def run():
        p = define_profile(
            id="node",
            instructions="Node",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["node"], "maxDepth": 2, "maxOpenChildren": 5},
        )
        srv = create_agent_server(data_dir=tmp_path, profiles=[p], providers=[DEFAULT_PROVIDER], protocol=MockProtocol())
        try:
            sess = await srv.create_session(profile_id="node")
            # main: depth=0, remainingDepth=2
            c1 = await sess.conversations.create(profile_id="node", parent_id="main", conversation_id="c1")
            assert c1.record()["depth"] == 1 and c1.record()["remainingDepth"] == 1
            gc = await sess.conversations.create(profile_id="node", parent_id="c1", conversation_id="gc")
            assert gc.record()["depth"] == 2 and gc.record()["remainingDepth"] == 0

            # P1-1: Reparenting gc (remainingDepth=0) directly under main (remainingDepth=2) MUST NOT increase remainingDepth!
            moved = await sess.conversations.reparent("gc", "main")
            assert moved["parentId"] == "main"
            assert moved["depth"] == 1
            assert moved["remainingDepth"] == 0

            # Self-parenting and cycle rejected!
            with pytest.raises(ServiceError) as exc_self:
                await sess.conversations.reparent("c1", "c1")
            assert exc_self.value.code == "reparent-cycle" and exc_self.value.status == 409

            # Reparent c1 under gc rejected because gc.remainingDepth == 0!
            with pytest.raises(ServiceError) as exc_depth:
                await sess.conversations.reparent("c1", "gc")
            assert exc_depth.value.code == "max-depth-exceeded" and exc_depth.value.status == 409

            # Strict descendant isolation check
            assert sess.conversations.is_descendant("main", "c1") is True
            assert sess.conversations.is_descendant("c1", "gc") is False
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p1_2_implementation_hash_rebind_cas_and_delete_session(tmp_path: Path):
    async def run():
        tool_v1 = define_tool(
            name="calc", description="Calc", parameters={"type": "object", "properties": {"x": {"type": "integer"}}},
            execute=lambda _a, _c: 1,
        )
        tool_v2 = define_tool(
            name="calc", description="Calc", parameters={"type": "object", "properties": {"x": {"type": "string"}}},
            execute=lambda _a, _c: 1,
        )
        main_p = define_profile(id="main", instructions="Main", models={"default": "prov/fast"}, tools=["calc"])
        unrelated_v1 = define_profile(id="other", instructions="Other v1", models={"default": "prov/fast"})
        unrelated_v2 = define_profile(id="other", instructions="Other v2", models={"default": "prov/fast"})

        srv1 = create_agent_server(
            data_dir=tmp_path, profiles=[main_p, unrelated_v1], providers=[DEFAULT_PROVIDER],
            registered_tools=[tool_v1], protocol=MockProtocol([{"text": "hi", "stop": "stop"}]),
        )
        s1 = await srv1.create_session(session_id="impl-s", profile_id="main")
        await s1.submit("hello")
        await s1.when_idle()
        await srv1.close()

        # Changing unrelated profile MUST keep compatible == True!
        srv2 = create_agent_server(
            data_dir=tmp_path, profiles=[main_p, unrelated_v2], providers=[DEFAULT_PROVIDER],
            registered_tools=[tool_v1], protocol=MockProtocol(),
        )
        s2 = await srv2.open_session("impl-s")
        assert s2.view()["implementation"]["compatible"] is True
        await srv2.close()

        # Changing tool parameter schema MUST flip compatible == False!
        srv3 = create_agent_server(
            data_dir=tmp_path, profiles=[main_p, unrelated_v2], providers=[DEFAULT_PROVIDER],
            registered_tools=[tool_v2], protocol=MockProtocol([{"text": "after-rebind", "stop": "stop"}]),
        )
        try:
            s3 = await srv3.open_session("impl-s")
            impl = s3.view()["implementation"]
            assert impl["compatible"] is False

            with pytest.raises(ServiceError) as exc_blk:
                await s3.submit("blocked")
            assert exc_blk.value.code == "implementation-incompatible" and exc_blk.value.status == 409

            with pytest.raises(ServiceError) as exc_seq:
                await s3.rebind(expected_commit_seq=999999)
            assert exc_seq.value.code == "stale-branch"

            with pytest.raises(ServiceError) as exc_hash:
                await s3.rebind(expected_hash="wrong-hash")
            assert exc_hash.value.code == "implementation-mismatch"

            rebound = await s3.rebind(expected_commit_seq=s3._journal.seq, expected_hash=impl["availableHash"])
            assert rebound["compatible"] is True
            await s3.submit("now ok")
            await s3.when_idle()
            assert s3.turns("main")[-1]["output"] == "after-rebind"

            jsonl_file = tmp_path / "sessions" / "impl-s" / "journal.jsonl"
            assert jsonl_file.exists()
            await srv3.delete_session("impl-s")
            assert not jsonl_file.exists()
            assert not (tmp_path / "sessions" / "impl-s").exists()
            assert "impl-s" not in srv3.list_sessions()
        finally:
            await srv3.close()

    asyncio.run(run())


def test_p1_3_safe_points_pagination_and_rewind_cas_idempotency(tmp_path: Path):
    async def run():
        p = define_profile(id="main", instructions="Main", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([{"text": "t1", "stop": "stop"}, {"text": "t2", "stop": "stop"}]),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("first")
            await sess.when_idle()
            await sess.submit("second")
            await sess.when_idle()

            p1 = sess.list_safe_points(limit=2, cursor=0)
            assert len(p1["items"]) == 2
            assert p1["nextCursor"] == 2
            p2 = sess.list_safe_points(limit=2, cursor=p1["nextCursor"])
            assert len(p2["items"]) >= 1

            target_pt = p1["items"][1]["pointId"]
            cur_branch = sess.view()["branch"]

            with pytest.raises(ServiceError) as exc_stale:
                await sess.rewind(point_id=target_pt, expected_head={"branchId": cur_branch["branchId"], "head": "stale"})
            assert exc_stale.value.code == "stale-branch"

            rw1 = await sess.rewind(point_id=target_pt, expected_head=cur_branch, operation_id="op-1")
            assert rw1["branchId"] != cur_branch["branchId"]
            assert "replayed" not in rw1

            # Idempotent replay even after head moved!
            rw2 = await sess.rewind(point_id=target_pt, expected_head=cur_branch, operation_id="op-1")
            assert rw2["replayed"] is True
            assert rw2["branchId"] == rw1["branchId"]

            # Conflicting pointId with same operation_id -> 409 request-id-conflict!
            with pytest.raises(ServiceError) as exc_conf:
                await sess.rewind(point_id=p1["items"][0]["pointId"], operation_id="op-1")
            assert exc_conf.value.code == "request-id-conflict"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p1_4_and_p1_5_quotas_paused_resume_turn_duration_idle_timeout_and_usage(tmp_path: Path):
    async def run():
        call_num = 0
        ping = define_tool(name="ping", description="Ping", parameters={"type": "object"}, execute=lambda _a, _c: {"ok": True})

        def quota_script(_req):
            nonlocal call_num
            call_num += 1
            return {
                "text": "",
                "stop": "tools",
                "toolCalls": [{"id": f"p{call_num}", "name": "ping", "arguments": "{}"}],
                "usage": {"input": 60, "output": 40},
            }

        qp = define_profile(
            id="quota",
            instructions="Quota",
            models={"default": "prov/fast"},
            tools=["ping"],
            limits={"maxTurnModelCalls": 2, "maxSessionTokens": 90},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "q1",
            profiles=[qp],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[ping],
            protocol=MockProtocol(quota_script),
        )
        try:
            s = await srv.create_session(profile_id="quota")
            await s.submit("loop")
            await s.when_idle()
            assert s.conversations.foreground().record()["lifecycle"] == "paused"
            assert s.conversations.foreground().record()["pauseReason"] == "quota_paused"
            assert call_num == 1

            # Raise watermark and resume -> Tier 1 counter stays 1, so only 1 more call allowed (total 2 -> fails on 3rd)!
            await s.update_limits({"maxSessionTokens": 10_000})
            await s.resume()
            await s.when_idle()
            assert call_num == 2
            ft = s.turns("main")[-1]
            assert ft["status"] == "failed" and ft["code"] == "turn-model-limit"

            # P1-5: UsageView byConversation + turn_id filter
            u_all = s.usage()
            assert len(u_all["byConversation"]) == 1
            assert u_all["byConversation"][0]["conversationId"] == "main"
            assert u_all["byConversation"][0]["usage"]["tokens"]["total"] == u_all["totals"]["tokens"]["total"]
            assert s.usage(turn_id=ft["turnId"])["totals"]["tokens"]["total"] == u_all["totals"]["tokens"]["total"]
            assert s.usage(turn_id="missing")["totals"]["attempts"] == 0
            await s.close()
        finally:
            await srv.close()

        # Default mode + toolScheduling mode turnDurationMs
        async def slow_exec(_a, _c):
            await asyncio.sleep(2.0)
            return "late"

        slow = define_tool(name="slow", description="Slow", parameters={"type": "object"}, approval_policy="never", execute=slow_exec)
        p_def = define_profile(id="def", instructions="D", models={"default": "prov/fast"}, tools=["slow"], limits={"turnDurationMs": 100})
        p_sch = define_profile(
            id="sch", instructions="S", models={"default": "prov/fast"}, tools=["slow"],
            tool_scheduling={"maxConcurrentTools": 2}, limits={"turnDurationMs": 100},
        )
        srv2 = create_agent_server(
            data_dir=tmp_path / "q2",
            profiles=[p_def, p_sch],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[slow],
            protocol=MockProtocol([
                {"text": "", "stop": "tools", "toolCalls": [{"id": "s1", "name": "slow", "arguments": "{}"}]},
                {"text": "", "stop": "tools", "toolCalls": [{"id": "s2", "name": "slow", "arguments": "{}"}]},
            ]),
        )
        try:
            s1 = await srv2.create_session(profile_id="def")
            await s1.submit("go")
            await s1.when_idle()
            assert s1.turns("main")[-1]["status"] == "failed" and s1.turns("main")[-1]["code"] == "turn-duration-exceeded"
            await s1.close()

            s2 = await srv2.create_session(profile_id="sch")
            await s2.submit("go")
            await s2.when_idle()
            assert s2.turns("main")[-1]["status"] == "failed" and s2.turns("main")[-1]["code"] == "turn-duration-exceeded"
            await s2.close()
        finally:
            await srv2.close()

        # streamIdleTimeoutMs fires on stalled stream!
        class StalledProto:
            async def stream(self, _req):
                await asyncio.sleep(5.0)
                yield {"type": "result", "text": "never", "stop": "stop"}

        p_idle = define_profile(
            id="idle",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"streamIdleTimeoutMs": 60, "modelRetry": {"maxAttempts": 1}},
        )
        srv3 = create_agent_server(data_dir=tmp_path / "q3", profiles=[p_idle], providers=[DEFAULT_PROVIDER], protocol=StalledProto())
        try:
            s3 = await srv3.create_session(profile_id="idle")
            await s3.submit("hang")
            await s3.when_idle()
            assert s3.turns("main")[-1]["status"] == "failed" and s3.turns("main")[-1]["code"] == "stream-idle-timeout"
            await s3.close()
        finally:
            await srv3.close()

    asyncio.run(run())


def test_layer_4a_4b_prompt_gating_and_deferred_tool_discovery(tmp_path: Path):
    async def run():
        t_vis = define_tool(
            name="visible_tool", description="Visible", parameters={"type": "object"},
            usage_prompt="USE_VISIBLE_HINT", execute=lambda _a, _c: "ok",
        )
        t_def = define_tool(
            name="secret_tool", description="Special secret analyzer", parameters={"type": "object"},
            usage_prompt="USE_SECRET_HINT", execute=lambda _a, _c: "secret-ok",
        )
        prof = define_profile(
            id="main",
            instructions="Base instructions",
            models={"default": "prov/fast"},
            tools=["visible_tool", "secret_tool"],
            deferred_tools=["secret_tool"],
        )
        proto = MockProtocol([
            {"text": "", "stop": "tools", "toolCalls": [{"id": "d1", "name": "search_tools", "arguments": json.dumps({"query": "secret_tool"})}]},
            {"text": "found it", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path, profiles=[prof], providers=[DEFAULT_PROVIDER],
            registered_tools=[t_vis, t_def], protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("find tool")
            await sess.when_idle()

            req1_sys = proto.requests[0]["payload"]["messages"][0]["content"]
            req2_sys = proto.requests[1]["payload"]["messages"][0]["content"]
            # Disabled capabilities completely absent from Layer 4a!
            assert "<turn_output_contract>" not in req1_sys
            assert "<human_interaction_guidance>" not in req1_sys
            assert "<conversation_collaboration>" not in req1_sys
            assert "<tool_scheduling>" not in req1_sys
            # Layer 4b mounts usagePrompt ONLY for active admitted tools!
            assert "USE_VISIBLE_HINT" in req1_sys
            assert "USE_SECRET_HINT" not in req1_sys
            # After search_tools admits secret_tool, Layer 4b mounts USE_SECRET_HINT!
            assert "USE_SECRET_HINT" in req2_sys
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())
