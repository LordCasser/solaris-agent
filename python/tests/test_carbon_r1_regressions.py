"""Adversarial regression suite locking down ALL Carbon Round-1 P0, P1, P2 findings & test gaps."""

import asyncio
import json
from pathlib import Path

import pytest

from solaris_agent import (
    ServiceError,
    create_agent_server,
    define_profile,
    define_tool,
)
from tests.helpers import DEFAULT_PROVIDER, MockProtocol

REASONING_PROVIDER = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "k"},
    "models": [
        {"id": "think", "contextTokens": 32_000, "maxOutputTokens": 4096, "reasoningEfforts": ["low", "high"]},
        {"id": "plain", "contextTokens": 32_000, "maxOutputTokens": 4096},
    ],
}


# ---------------------------------------------------------------------------
# P0-1: rewind() preserves Turn messages & CompactionView inheritance/trimming
# ---------------------------------------------------------------------------

def test_p0_1_rewind_preserves_messages_and_compaction_view(tmp_path: Path):
    async def run():
        prof = define_profile(
            id="main",
            instructions="Memory",
            models={"default": "prov/fast"},
            context={"compaction": {}},
        )
        proto = MockProtocol([
            {"text": "reply-1", "stop": "stop"},
            {"text": "reply-2", "stop": "stop"},
            # Manual compaction plan covering u_1..u_4 -> compact u_1..u_2, keep u_3..u_4
            {
                "text": json.dumps({
                    "spans": [
                        {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "S1", "preservedRefs": None},
                        {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": None, "preservedRefs": None},
                    ]
                }),
                "stop": "stop",
            },
            {"text": "reply-3", "stop": "stop"},
            {"text": "reply-4", "stop": "stop"},
        ])
        srv = create_agent_server(data_dir=tmp_path, profiles=[prof], providers=[DEFAULT_PROVIDER], protocol=proto)
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("user-1 " + ("x" * 120))
            await sess.when_idle(timeout_s=5.0)
            p_after_t1 = sess.safe_points()[-1]["pointId"]

            await sess.submit("user-2 " + ("y" * 120))
            await sess.when_idle(timeout_s=5.0)
            cv = await sess.compact("main")
            assert cv is not None and cv["generation"] == 1

            await sess.submit("user-3")
            await sess.when_idle(timeout_s=5.0)
            p_after_t3 = sess.safe_points()[-1]["pointId"]

            await sess.submit("user-4")
            await sess.when_idle(timeout_s=5.0)
            assert len(sess.messages("main")) == 8

            # Rewind to Turn 3 safe point (post-compaction): MUST keep 6 messages AND CompactionView!
            await sess.rewind(point_id=p_after_t3)
            msgs_t3 = sess.messages("main")
            assert len(msgs_t3) == 6
            assert msgs_t3[0]["content"].startswith("user-1")
            assert msgs_t3[1]["content"] == "reply-1"
            assert msgs_t3[5]["content"] == "reply-3"
            ctx_t3 = sess.conversations.foreground().context()
            assert ctx_t3["compaction"] is not None
            assert ctx_t3["compaction"]["generation"] == 1

            # Rewind back to Turn 1 safe point (pre-compaction): MUST keep exact 2 Turn 1 messages AND clear compaction!
            await sess.rewind(point_id=p_after_t1)
            msgs_t1 = sess.messages("main")
            assert len(msgs_t1) == 2
            assert msgs_t1[0]["content"].startswith("user-1")
            assert msgs_t1[1]["content"] == "reply-1"
            assert sess.conversations.foreground().context()["compaction"] is None
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# P0-2: interrupt(cancel_running_tools=True) on ask_user & async approval_policy
# ---------------------------------------------------------------------------

def test_p0_2_interrupt_cancel_running_ask_user_and_async_approval_policy(tmp_path: Path):
    async def run():
        # Repro A: ask_user pending under tool_scheduling -> interrupt(cancel_running_tools=True)
        ask_seen = asyncio.Event()
        prof_a = define_profile(
            id="main",
            instructions="Ask",
            models={"default": "prov/fast"},
            tool_scheduling={"maxConcurrentTools": 2},
            human_interaction={"allowAskUser": True, "askTimeoutMs": 30_000},
        )
        proto_a = MockProtocol([
            {"text": "", "stop": "tools", "toolCalls": [{"id": "a1", "name": "ask_user", "arguments": json.dumps({"question": "wait?"})}]},
            {"text": "switched-plan-ok", "stop": "stop"},
        ])
        srv_a = create_agent_server(
            data_dir=tmp_path / "a",
            profiles=[prof_a],
            providers=[DEFAULT_PROVIDER],
            protocol=proto_a,
            on_interaction=lambda _r: ask_seen.set(),
        )
        try:
            sess = await srv_a.create_session(profile_id="main")
            await sess.submit("start ask")
            await asyncio.wait_for(ask_seen.wait(), timeout=2.0)
            await sess.directive(
                "interrupt",
                [{"type": "message", "content": "switch plan"}],
                cancel_running_tools=True,
            )
            await sess.when_idle(timeout_s=3.0)
            assert sess.turns("main")[-1]["output"] == "switched-plan-ok"
            facts = sess.tool_facts("main")
            assert facts[0]["status"] == "failed"
            tool_msgs = [m for m in sess.messages("main") if m["role"] == "tool"]
            assert len(tool_msgs) == 1
            assert tool_msgs[0]["isError"] is True
            assert "cancelled" in tool_msgs[0]["content"]
            await sess.close()
        finally:
            await srv_a.close()

        # Repro B: async approval_policy predicate hanging -> interrupt(cancel_running_tools=True) never deadlocks!
        pred_entered = asyncio.Event()

        async def slow_policy(_args, _ctx):
            pred_entered.set()
            await asyncio.sleep(10)
            return "allow"

        t_op = define_tool(
            name="op",
            description="Op",
            parameters={"type": "object"},
            approval_policy=slow_policy,
            execute=lambda _a, _c: {"ran": True},
        )
        prof_b = define_profile(
            id="main",
            instructions="Pol",
            models={"default": "prov/fast"},
            tools=["op"],
            tool_scheduling={"maxConcurrentTools": 2},
        )
        proto_b = MockProtocol([
            {"text": "", "stop": "tools", "toolCalls": [{"id": "op1", "name": "op", "arguments": "{}"}]},
            {"text": "aborted-cleanly", "stop": "stop"},
        ])
        srv_b = create_agent_server(
            data_dir=tmp_path / "b",
            profiles=[prof_b],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_op],
            protocol=proto_b,
        )
        try:
            sess = await srv_b.create_session(profile_id="main")
            await sess.submit("run op")
            await asyncio.wait_for(pred_entered.wait(), timeout=2.0)
            await sess.directive(
                "interrupt",
                [{"type": "message", "content": "abort op"}],
                cancel_running_tools=True,
            )
            await sess.when_idle(timeout_s=3.0)
            assert sess.turns("main")[-1]["output"] == "aborted-cleanly"
            assert sess.tool_facts("main")[0]["status"] in ("not-executed", "failed")
            await sess.close()
        finally:
            await srv_b.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# P0-3: when_idle(timeout_s=...) actually raises TimeoutError
# ---------------------------------------------------------------------------

def test_p0_3_when_idle_timeout_fires(tmp_path: Path):
    async def run():
        started = asyncio.Event()

        async def hang(_a, _c):
            started.set()
            await asyncio.sleep(30)
            return {"ok": True}

        t = define_tool(name="hang", description="Hang", parameters={"type": "object"}, execute=hang)
        prof = define_profile(id="main", instructions="H", models={"default": "prov/fast"}, tools=["hang"])
        proto = MockProtocol([
            {"text": "", "stop": "tools", "toolCalls": [{"id": "h1", "name": "hang", "arguments": "{}"}]},
            {"text": "done", "stop": "stop"},
        ])
        srv = create_agent_server(data_dir=tmp_path, profiles=[prof], providers=[DEFAULT_PROVIDER], registered_tools=[t], protocol=proto)
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("go")
            await asyncio.wait_for(started.wait(), timeout=2.0)
            with pytest.raises(TimeoutError):
                await sess.when_idle(timeout_s=0.1)
            await sess.conversations.foreground().cancel()
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# P0-4 & P1-3: CompletionGate re-loops on unseen late-succeeded tools & persists into Turn 2 + sideband
# ---------------------------------------------------------------------------

def test_p0_4_p1_3_completion_gate_delivers_late_succeeded_results_durably(tmp_path: Path):
    async def run():
        release_slow = asyncio.Event()
        step2_seen = asyncio.Event()

        async def slow_fn(_a, _c):
            await release_slow.wait()
            return {"secret": "IMPORTANT_LATE_DATA"}

        t_fast = define_tool(name="fast", description="Fast", parameters={"type": "object"}, execute=lambda _a, _c: {"fast": 1})
        t_slow = define_tool(name="slow", description="Slow", parameters={"type": "object"}, execute=slow_fn)
        prof = define_profile(
            id="main",
            instructions="Sched",
            models={"default": "prov/fast"},
            tools=["fast", "slow"],
            tool_scheduling={"maxConcurrentTools": 2},
        )

        step_idx = 0

        def proto_fn(_req):
            nonlocal step_idx
            idx = step_idx
            step_idx += 1
            if idx == 0:
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "f1", "name": "fast", "arguments": "{}"},
                        {"id": "s1", "name": "slow", "arguments": "{}"},
                    ],
                }
            if idx == 1:
                step2_seen.set()
                asyncio.get_running_loop().call_later(0.05, release_slow.set)
                return {"text": "premature-answer-without-slow", "stop": "stop"}
            if idx == 2:
                return {"text": "final-with-IMPORTANT_LATE_DATA", "stop": "stop"}
            if idx == 3:
                return {"text": "turn2-saw-it", "stop": "stop"}
            return {"text": "sideband-saw-it", "stop": "stop"}

        proto = MockProtocol(proto_fn)
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_fast, t_slow],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("run fast and slow")
            await sess.when_idle(timeout_s=5.0)
            assert len(proto.requests) == 3
            assert sess.turns("main")[-1]["output"] == "final-with-IMPORTANT_LATE_DATA"
            # Step 3 request MUST contain IMPORTANT_LATE_DATA
            assert "IMPORTANT_LATE_DATA" in json.dumps(proto.requests[2]["payload"]["messages"])

            # P1-3: Turn 2 AND sideband MUST ALSO see IMPORTANT_LATE_DATA in durable history!
            await sess.submit("turn 2 check")
            await sess.when_idle(timeout_s=5.0)
            assert "IMPORTANT_LATE_DATA" in json.dumps(proto.requests[3]["payload"]["messages"])

            await sess.conversations.foreground().sideband(directive_prompt="what was secret?")
            assert "IMPORTANT_LATE_DATA" in json.dumps(proto.requests[4]["payload"]["messages"])
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# P0-5: Stale in-flight compaction/sideband NEVER overwrites rewound branch
# ---------------------------------------------------------------------------

def test_p0_5_stale_compaction_cannot_contaminate_rewound_branch(tmp_path: Path):
    async def run():
        comp_started = asyncio.Event()
        comp_release = asyncio.Event()

        call_no = 0

        async def comp_proto(_req):
            nonlocal call_no
            idx = call_no
            call_no += 1
            if idx == 0:
                return {"text": "a1", "stop": "stop"}
            if idx == 1:
                return {"text": "a2", "stop": "stop"}
            if idx == 2:
                comp_started.set()
                await comp_release.wait()
                return {
                    "text": json.dumps({
                        "spans": [
                            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "STALE", "preservedRefs": None},
                            {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": None, "preservedRefs": None},
                        ]
                    }),
                    "stop": "stop",
                }
            return {"text": "meta-ok", "stop": "stop"}

        prof = define_profile(
            id="main",
            instructions="C",
            models={"default": "prov/fast"},
            context={"compaction": {}},
        )
        proto = MockProtocol(comp_proto)
        srv = create_agent_server(data_dir=tmp_path, profiles=[prof], providers=[DEFAULT_PROVIDER], protocol=proto)
        try:
            sess = await srv.create_session(profile_id="main")
            p0 = sess.safe_points()[0]["pointId"]
            await sess.submit("u1 " + ("z" * 120))
            await sess.when_idle(timeout_s=5.0)
            await sess.submit("u2 " + ("z" * 120))
            await sess.when_idle(timeout_s=5.0)

            comp_task = asyncio.create_task(sess.compact("main"))
            await asyncio.wait_for(comp_started.wait(), timeout=2.0)

            # Rewind to p0 while compaction is in flight!
            await sess.rewind(point_id=p0)
            assert len(sess.messages("main")) == 0
            comp_release.set()
            await comp_task
            # Stale compaction MUST be discarded by activeBranchId + coveredThroughMsgIndex CAS!
            assert sess.conversations.foreground().context()["compaction"] is None

            # Also verify SidebandCommit.set_conversation_meta works on live branch!
            await sess.conversations.foreground().sideband(
                directive_prompt="tag me",
                on_complete=lambda _res, c: c.set_conversation_meta("tag", "v1"),
            )
            assert sess.conversations.foreground().record().get("meta") == {"tag": "v1"}
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# P0-6: >1 MiB raw tool arguments return tool-arguments-too-large instead of 413 crash
# ---------------------------------------------------------------------------

def test_p0_6_oversized_raw_tool_arguments_and_64k_offloading(tmp_path: Path):
    async def run():
        echo = define_tool(
            name="echo",
            description="Echo",
            parameters={"type": "object", "properties": {"data": {"type": "string"}}},
            execute=lambda a, _c: {"len": len(a.get("data", ""))},
        )
        prof = define_profile(id="main", instructions="E", models={"default": "prov/fast"}, tools=["echo"])
        huge_raw = json.dumps({"data": "A" * (1024 * 1024 + 256)})
        med_raw = json.dumps({"data": "B" * (70 * 1024)})
        proto = MockProtocol([
            {"text": "", "stop": "tools", "toolCalls": [{"id": "big1", "name": "echo", "arguments": huge_raw}]},
            {"text": "", "stop": "tools", "toolCalls": [{"id": "med1", "name": "echo", "arguments": med_raw}]},
            {"text": "handled-both", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[echo],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("test bounds")
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["status"] == "completed"
            assert sess.turns("main")[-1]["output"] == "handled-both"
            facts = sess.tool_facts("main")
            assert facts[0]["status"] == "failed"
            assert facts[0]["error"]["code"] == "tool-arguments-too-large"
            assert facts[1]["status"] == "succeeded"
            assert sess.tool_value(facts[1]["callRef"]) == {"len": 70 * 1024}
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# P0-7 & P1-7 & P1-9: conversation_send artifactRefs auth, autoWake=False observe wake, leaf gating
# ---------------------------------------------------------------------------

def test_p0_7_p1_7_p1_9_send_artifact_auth_autowake_false_and_leaf_gating(tmp_path: Path):
    async def run():
        secret_tool = define_tool(
            name="make_secret",
            description="Make secret",
            parameters={"type": "object"},
            execute=lambda _a, _c: "TOP_SECRET_DATA_" + ("X" * 13_000),
        )
        def_tool = define_tool(
            name="hidden_tool",
            description="Hidden",
            parameters={"type": "object"},
            execute=lambda _a, _c: {"ok": True},
        )
        p_root = define_profile(
            id="root",
            instructions="Root",
            models={"default": "prov/fast"},
            tools=["make_secret", "hidden_tool"],
            deferred_tools=["hidden_tool"],
            context={"compaction": {"backgroundTriggerRatio": 0.75}},
            delegation={"allowedProfiles": ["leaf"], "maxDepth": 1, "maxOpenChildren": 4, "allowCommunication": True},
        )
        p_leaf = define_profile(
            id="leaf",
            instructions="Leaf",
            models={"default": "prov/fast"},
            tools=[],
            delegation={"allowedProfiles": [], "maxDepth": 0, "maxOpenChildren": 0, "allowCommunication": True},
        )

        # Call sequence on root: make_secret -> done
        # Then c1 tries to forge send(c2, artifactRefs=[secret_ref]) -> rejected artifact-not-found!
        # Then c2 waits in conversation_observe(wait=True) while root sends autoWake=False with artifactRefs=[secret_ref]!
        secret_ref_box: list[str] = []
        c2_waiting = asyncio.Event()

        def proto_handler(req):
            payload = req["payload"]
            msgs_s = json.dumps(payload["messages"][1:])
            tools_names = {t["name"] for t in payload.get("tools") or []}
            if "Root" in payload["messages"][0]["content"]:
                # P1-9: Before compaction occurs, recall_context MUST be absent even though context.compaction is configured!
                assert "recall_context" not in tools_names
                if "make secret" in msgs_s and "make_secret" not in msgs_s and not secret_ref_box:
                    return {"text": "", "stop": "tools", "toolCalls": [{"id": "ms1", "name": "make_secret", "arguments": "{}"}]}
                if "send authorized" in msgs_s and "conversation_send" not in msgs_s:
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "sa1",
                            "name": "conversation_send",
                            "arguments": json.dumps({
                                "targetId": "c2",
                                "content": "here is artifact",
                                "autoWake": False,
                                "artifactRefs": [secret_ref_box[0]],
                            }),
                        }],
                    }
                return {"text": "root-done", "stop": "stop"}
            # Leaf profile assertions (P1-9):
            assert "search_tools" not in tools_names
            assert "conversation_spawn" not in tools_names
            assert "conversation_cancel" not in tools_names
            assert "read_artifact" in tools_names
            assert "conversation_spawn" not in payload["messages"][0]["content"]
            if "forge send" in msgs_s and "conversation_send" not in msgs_s:
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{
                        "id": "fg1",
                        "name": "conversation_send",
                        "arguments": json.dumps({
                            "targetId": "c2",
                            "content": "forged",
                            "autoWake": False,
                            "artifactRefs": [secret_ref_box[0]],
                        }),
                    }],
                }
            if "observe c1" in msgs_s and "conversation_observe" not in msgs_s:
                c2_waiting.set()
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{
                        "id": "ob1",
                        "name": "conversation_observe",
                        "arguments": json.dumps({"conversationIds": ["main"], "wait": True, "timeoutMs": 5000}),
                    }],
                }
            if "read handed off" in msgs_s and "read_artifact" not in msgs_s:
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{
                        "id": "ra1",
                        "name": "read_artifact",
                        "arguments": json.dumps({"artifactRef": secret_ref_box[0], "offset": 0, "limit": 20}),
                    }],
                }
            return {"text": "leaf-done", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_root, p_leaf],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[secret_tool, def_tool],
            protocol=MockProtocol(proto_handler),
        )
        try:
            sess = await srv.create_session(profile_id="root")
            await sess.submit("make secret")
            await sess.when_idle(timeout_s=5.0)
            secret_ref_box.append(sess.tool_facts("main")[0]["artifactRef"])

            c1 = await sess.conversations.create(profile_id="leaf", parent_id="main", conversation_id="c1")
            c2 = await sess.conversations.create(profile_id="leaf", parent_id="main", conversation_id="c2")

            # P0-7: c1 tries to forge artifactRefs=[secret_ref] -> MUST fail with artifact-not-found!
            await c1.submit("forge send")
            await sess.when_idle(timeout_s=5.0)
            c1_facts = sess.tool_facts("c1")
            assert c1_facts[0]["status"] == "failed"
            assert c1_facts[0]["error"]["code"] == "artifact-not-found"

            # P1-7: c2 suspends in observe(wait=True); root calls send(autoWake=False) -> c2 wakes immediately on inbox_message!
            await c2.submit("observe c1")
            await asyncio.wait_for(c2_waiting.wait(), timeout=2.0)
            await asyncio.sleep(0.05)
            await sess.submit("send authorized")
            await sess.when_idle(timeout_s=3.0)
            obs_fact = sess.tool_facts("c2")[0]
            assert obs_fact["status"] == "succeeded"
            assert sess.tool_value(obs_fact["callRef"])["status"] in ("inbox_message", "target_settled")

            # Now c2 has delivered inbox artifactRef -> read_artifact succeeds!
            await c2.submit("read handed off")
            await sess.when_idle(timeout_s=5.0)
            ra_fact = [f for f in sess.tool_facts("c2") if f["name"] == "read_artifact"][0]
            assert ra_fact["status"] == "succeeded"
            assert "TOP_SECRET_DATA_" in sess.tool_value(ra_fact["callRef"])["text"]
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# P1-1 & P1-2 & P2-2 & P2-3: delete_session busy, closed handle reads, reparent root, rebind/rewind paused
# ---------------------------------------------------------------------------

def test_p1_1_p1_2_p2_2_p2_3_lifecycle_and_quiescence_guards(tmp_path: Path):
    async def run():
        ask_seen = asyncio.Event()
        prof = define_profile(
            id="main",
            instructions="G",
            models={"default": "prov/fast"},
            human_interaction={"allowAskUser": True, "askTimeoutMs": 30_000},
        )
        proto = MockProtocol([
            {"text": "", "stop": "tools", "toolCalls": [{"id": "a1", "name": "ask_user", "arguments": json.dumps({"question": "hold"})}]},
            {"text": "ok", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=proto,
            on_interaction=lambda _r: ask_seen.set(),
        )
        try:
            sess = await srv.create_session(session_id="busy-s", profile_id="main")
            p0 = sess.safe_points()[0]["pointId"]
            other = await sess.conversations.create(profile_id="main", parent_id="main", conversation_id="child-1")

            # P2-2: Cannot reparent root conversation "main"!
            with pytest.raises(ServiceError) as exc_rep:
                await sess.conversations.reparent("main", other.id)
            assert exc_rep.value.code == "invalid-reparent"

            await sess.submit("start")
            await asyncio.wait_for(ask_seen.wait(), timeout=2.0)

            # P1-1: delete_session MUST reject with 409 session-busy and leave journal intact!
            with pytest.raises(ServiceError) as exc_del:
                await srv.delete_session("busy-s")
            assert exc_del.value.code == "session-busy"
            assert (tmp_path / "sessions" / "busy-s" / "journal.jsonl").is_file()

            # P2-3: rebind() and rewind() reject while open work exists!
            with pytest.raises(ServiceError) as exc_rb:
                await sess.rebind()
            assert exc_rb.value.code == "session-busy"
            with pytest.raises(ServiceError) as exc_rw:
                await sess.rewind(point_id=p0)
            assert exc_rw.value.code == "rewind-busy"

            await sess.conversations.foreground().cancel()
            await sess.close()

            # P1-2: Closed session handle MUST refuse EVERY read API!
            for fn in (
                lambda: sess.view(),
                lambda: sess.messages("main"),
                lambda: sess.turns("main"),
                lambda: sess.tool_facts("main"),
                lambda: sess.tool_value("fake"),
                lambda: sess.usage(),
                lambda: sess.safe_points(),
                lambda: sess.list_safe_points(),
                lambda: sess.watch(),
            ):
                with pytest.raises(ServiceError) as exc_cl:
                    fn()
                assert exc_cl.value.code == "session-closed"

            # Now quiescent -> delete_session succeeds!
            await srv.delete_session("busy-s")
            assert not (tmp_path / "sessions" / "busy-s").exists()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# P1-4, P1-5, P1-8, P1-10, P1-11, P2-6, P2-7: Directives, Compaction model, Hash, Drift recover, Usage, Watchdog
# ---------------------------------------------------------------------------

def test_p1_4_p1_5_p1_8_p1_11_directives_compaction_model_hash_and_usage(tmp_path: Path):
    async def run():
        hb_calls = 0

        async def slow_hb(_a, ctx):
            nonlocal hb_calls
            for _ in range(3):
                await asyncio.sleep(0.06)
                ctx["heartbeat"]()
                hb_calls += 1
            return {"survived": True}

        t_hb = define_tool(name="hb", description="HB", parameters={"type": "object"}, approval_policy="never", execute=slow_hb)
        p_main = define_profile(
            id="main",
            instructions="M",
            models={"default": "prov/think", "allowed": ["prov/think", "prov/plain"], "defaultEffort": "low"},
            tools=["hb"],
            context={"compaction": {"model": "prov/compact-only"}},
            limits={"toolExecutionTimeoutMs": 100, "maxTurnToolCalls": 1},
        )
        prov = {
            **REASONING_PROVIDER,
            "models": [
                {"id": "think", "contextTokens": 32_000, "maxOutputTokens": 4096, "reasoningEfforts": ["low", "high"]},
                {"id": "plain", "contextTokens": 32_000, "maxOutputTokens": 4096},
                {"id": "compact-only", "contextTokens": 32_000, "maxOutputTokens": 4096},
            ],
        }
        proto = MockProtocol([
            # Turn 1: switch to plain + effort:None, run hb tool (tests heartbeat!)
            {"text": "", "stop": "tools", "toolCalls": [{"id": "hb1", "name": "hb", "arguments": "{}"}], "usage": {"input": 10, "output": 5}},
            {"text": "hb-survived", "stop": "stop", "usage": {"input": 20, "output": 10}},
            # Compaction using prov/compact-only (NOT in profile.models.allowed!)
            {
                "text": json.dumps({
                    "spans": [
                        {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "S", "preservedRefs": None},
                        {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_3", "summary": None, "preservedRefs": None},
                    ]
                }),
                "stop": "stop",
                "usage": {"input": 30, "output": 15},
            },
            # Sideband with schema mismatch -> still preserves usage!
            {"text": "NOT_JSON", "stop": "stop", "usage": {"input": 40, "output": 20}},
            # Turn triggering maxTurnToolCalls (2 calls > limit 1) -> still preserves attempt usage!
            {
                "text": "",
                "stop": "tools",
                "toolCalls": [
                    {"id": "c1", "name": "hb", "arguments": "{}"},
                    {"id": "c2", "name": "hb", "arguments": "{}"},
                ],
                "usage": {"input": 50, "output": 25},
            },
        ])
        srv = create_agent_server(
            data_dir=tmp_path / "m1",
            profiles=[p_main],
            providers=[prov],
            registered_tools=[t_hb],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(session_id="s-misc", profile_id="main")
            # P1-4: Clear effort=None while switching to model without reasoningEfforts!
            r1 = await sess.directive(
                "followUp",
                [
                    {"type": "model", "model": "prov/plain"},
                    {"type": "effort", "effort": None},
                    {"type": "message", "content": "run hb " + ("x" * 120)},
                ],
                request_id="comm-req",
            )
            # P1-4: Commutative replay with reordered behaviors succeeds idempotently!
            r2 = await sess.directive(
                "followUp",
                [
                    {"type": "message", "content": "run hb " + ("x" * 120)},
                    {"type": "effort", "effort": None},
                    {"type": "model", "model": "prov/plain"},
                ],
                request_id="comm-req",
            )
            assert r2.get("replayed") is True and r2["commitSeq"] == r1["commitSeq"]

            # P1-4: cancel with conflicting requestId rejected with 409, non-empty cancel rejected with 400!
            with pytest.raises(ServiceError) as exc_c1:
                await sess.directive("cancel", [], request_id="comm-req")
            assert exc_c1.value.code == "request-id-conflict"
            with pytest.raises(ServiceError) as exc_c2:
                await sess.directive("cancel", [{"type": "message", "content": "nope"}])
            assert exc_c2.value.code == "invalid-directive"
            with pytest.raises(ServiceError) as exc_sk:
                await sess.directive("followUp", [{"type": "skills", "skills": ["../escape"]}])
            assert exc_sk.value.code == "invalid-skill-id"

            await sess.when_idle(timeout_s=5.0)
            assert hb_calls == 3
            assert sess.turns("main")[-1]["output"] == "hb-survived"

            # P1-5: Compaction with context.compaction.model outside profile.models.allowed succeeds!
            cv = await sess.compact("main")
            assert cv is not None

            # P1-11: Sideband schema mismatch still persists usage!
            with pytest.raises(ServiceError) as exc_sb:
                await sess.conversations.foreground().sideband(
                    directive_prompt="return json",
                    output_schema={"type": "object", "required": ["x"]},
                )
            assert exc_sb.value.code == "invalid-output"

            # P1-11: maxTurnToolCalls still persists attempt usage!
            await sess.submit("exceed tool calls")
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["status"] == "failed"
            assert sess.turns("main")[-1]["code"] == "turn-tool-limit"

            usage = sess.usage()
            # Total input = 10 + 20 + 30 + 40 + 50 = 150!
            assert usage["totals"]["tokens"]["input"]["observed"] == 150
            assert usage["totals"]["tokens"]["output"]["observed"] == 75
            assert len(usage["byModel"]) >= 2
            assert len(usage["byPurpose"]) >= 2
            assert usage["snapshot"]["commitSeq"] > 0
            await sess.close()
        finally:
            await srv.close()

        # P1-8: Changing tool approval_policy from "never" -> "always" MUST flip compatible to False!
        t_hb_v2 = define_tool(name="hb", description="HB", parameters={"type": "object"}, approval_policy="always", execute=slow_hb)
        srv2 = create_agent_server(
            data_dir=tmp_path / "m1",
            profiles=[p_main],
            providers=[prov],
            registered_tools=[t_hb_v2],
            protocol=MockProtocol(),
        )
        try:
            s2 = await srv2.open_session("s-misc")
            assert s2.view()["implementation"]["compatible"] is False
            await s2.close()
        finally:
            await srv2.close()

    asyncio.run(run())


def test_p1_10_drifted_recover_no_split_brain_and_double_recover_idempotent(tmp_path: Path):
    async def run():
        ask_seen = asyncio.Event()
        p_v1 = define_profile(
            id="main",
            instructions="V1",
            models={"default": "prov/fast"},
            human_interaction={"allowAskUser": True, "askTimeoutMs": 30_000},
        )
        p_v2 = define_profile(
            id="main",
            instructions="V2-DRIFTED",
            models={"default": "prov/fast"},
            retention="ephemeral",
            human_interaction={"allowAskUser": True, "askTimeoutMs": 30_000},
        )
        srv1 = create_agent_server(
            data_dir=tmp_path / "dr",
            profiles=[p_v1],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([
                {"text": "", "stop": "tools", "toolCalls": [{"id": "a1", "name": "ask_user", "arguments": json.dumps({"question": "hold?"})}]},
            ]),
            on_interaction=lambda _r: ask_seen.set(),
        )
        try:
            s1 = await srv1.create_session(session_id="dr-1", profile_id="main")
            await s1.submit("go")
            await asyncio.wait_for(ask_seen.wait(), timeout=2.0)
            await s1.close()
        finally:
            await srv1.close()

        # Open with drifted profile -> recover() MUST NOT split-brain (stays paused, zero fake receipt)!
        srv2 = create_agent_server(
            data_dir=tmp_path / "dr",
            profiles=[p_v2],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(),
        )
        try:
            s2 = await srv2.open_session("dr-1")
            assert s2.view()["implementation"]["compatible"] is False
            await s2.recover()
            conv = s2.conversations.foreground().record()
            assert conv["lifecycle"] == "paused"
            assert conv.get("pauseReason") == "implementation-drift"
            # No fake tool receipt written yet!
            assert [m for m in s2.messages("main") if m["role"] == "tool"] == []
            # Universal cancel() cleanly closes interaction & transitions to idle so rebind succeeds!
            await s2.conversations.foreground().cancel()
            assert s2.conversations.foreground().record()["lifecycle"] == "idle"
            rebound = await s2.rebind()
            assert rebound["compatible"] is True
            await s2.close()
        finally:
            await srv2.close()

    asyncio.run(run())


def test_hitl_fail_tool_timeout_approval_timeout_and_subscribe_replay(tmp_path: Path):
    async def run():
        # ask_user onAskTimeout="fail_tool" + subscribe(replay_pending=True)
        prof = define_profile(
            id="main",
            instructions="T",
            models={"default": "prov/fast"},
            human_interaction={"allowAskUser": True, "askTimeoutMs": 60, "onAskTimeout": "fail_tool"},
        )
        proto = MockProtocol([
            {"text": "", "stop": "tools", "toolCalls": [{"id": "a1", "name": "ask_user", "arguments": json.dumps({"question": "fast?"})}]},
            {"text": "handled-fail-timeout", "stop": "stop"},
        ])
        srv = create_agent_server(data_dir=tmp_path / "ft", profiles=[prof], providers=[DEFAULT_PROVIDER], protocol=proto)
        try:
            sess = await srv.create_session(profile_id="main")
            events: list[str] = []
            sess.interactions.subscribe(lambda r: events.append(r["status"]))
            await sess.submit("ask")
            await sess.when_idle(timeout_s=3.0)
            assert sess.turns("main")[-1]["output"] == "handled-fail-timeout"
            assert sess.tool_facts("main")[0]["status"] == "failed"
            assert sess.tool_facts("main")[0]["error"]["code"] == "ask-user-timed-out"
            assert "expired" in events
            await sess.close()
        finally:
            await srv.close()

        # tool_approval online timeout -> fail-closed (never executes tool!) + replay_pending=True
        ran = 0
        t_app = define_tool(name="nuke", description="Nuke", parameters={"type": "object"}, approval_policy="always", execute=lambda _a, _c: (ran := ran + 1))
        p_app = define_profile(
            id="main",
            instructions="A",
            models={"default": "prov/fast"},
            tools=["nuke"],
            human_interaction={"approvalTimeoutMs": 80},
        )
        seen_pending = asyncio.Event()
        srv2 = create_agent_server(
            data_dir=tmp_path / "at",
            profiles=[p_app],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_app],
            protocol=MockProtocol([
                {"text": "", "stop": "tools", "toolCalls": [{"id": "n1", "name": "nuke", "arguments": "{}"}]},
                {"text": "timed-out-safe", "stop": "stop"},
            ]),
            on_interaction=lambda _r: seen_pending.set(),
        )
        try:
            s2 = await srv2.create_session(profile_id="main")
            await s2.submit("nuke it")
            await asyncio.wait_for(seen_pending.wait(), timeout=2.0)
            replayed: list[str] = []
            s2.interactions.subscribe(lambda r: replayed.append(r["status"]), replay_pending=True)
            assert "pending" in replayed
            await s2.when_idle(timeout_s=3.0)
            assert ran == 0
            assert s2.tool_facts("main")[0]["error"]["code"] == "approval-timed-out"
            assert s2.turns("main")[-1]["output"] == "timed-out-safe"
            await s2.close()
        finally:
            await srv2.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# Carbon Round-2 Regressions: R2-P0-1, R2-P1-1, R2-P1-2, R2-P1-3, R2-P2-1/3/4
# ---------------------------------------------------------------------------

def test_r2_p0_1_multi_branch_undo_cross_branch_calls_inbox_foreground_and_cold_open(tmp_path: Path):
    async def run():
        ping = define_tool(
            name="ping",
            description="Ping",
            parameters={"type": "object"},
            execute=lambda _a, _c: {"pong": True},
        )
        p_main = define_profile(
            id="main",
            instructions="Main",
            models={"default": "prov/fast"},
            tools=["ping"],
            delegation={"allowedProfiles": ["child"], "maxDepth": 1, "maxOpenChildren": 4, "allowCommunication": True},
        )
        p_child = define_profile(
            id="child",
            instructions="Child",
            models={"default": "prov/fast"},
            tools=[],
            delegation={"allowedProfiles": [], "maxDepth": 0, "maxOpenChildren": 0, "allowCommunication": True},
        )

        def proto(req):
            msgs = req["payload"]["messages"]
            last = msgs[-1]
            if last["role"] == "tool":
                return {"text": "a2A-after-tool", "stop": "stop"}
            txt = last["content"]
            if txt == "u1":
                return {"text": "a1", "stop": "stop"}
            if txt == "u2A":
                return {"text": "", "stop": "tools", "toolCalls": [{"id": "p1", "name": "ping", "arguments": "{}"}]}
            if txt == "u2B":
                return {"text": "a2B", "stop": "stop"}
            return {"text": f"echo:{txt}", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_main, p_child],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[ping],
            protocol=MockProtocol(proto),
        )
        try:
            sess = await srv.create_session(profile_id="main", session_id="s-r2-p0")
            p0 = sess.safe_points()[0]["pointId"]

            # Create child c1 and switch foreground -> rewind to p0 MUST restore foreground == "main"!
            await sess.conversations.create(profile_id="child", parent_id="main", conversation_id="c1")
            await sess.conversations.set_foreground("c1")
            assert sess.conversations.foreground().id == "c1"
            await sess.rewind(point_id=p0)
            assert sess.conversations.get("c1") is None
            assert sess.conversations.foreground().id == "main"

            # Turn 1
            await sess.submit("u1")
            await sess.when_idle(timeout_s=5.0)
            pt_t1 = sess.safe_points()[-1]["pointId"]

            # Turn 2A (with tool call!)
            await sess.submit("u2A")
            await sess.when_idle(timeout_s=5.0)
            pt_t2a = sess.safe_points()[-1]["pointId"]
            assert len(sess.tool_facts("main")) == 1

            # Rewind to T1 -> tool_facts MUST be cleared (0)!
            await sess.rewind(point_id=pt_t1)
            assert [(m["index"], m["content"]) for m in sess.messages("main")] == [(0, "u1"), (1, "a1")]
            assert len(sess.tool_facts("main")) == 0

            # Undo rewind (T1 -> T2A) -> Turn 2A messages & tool_facts MUST be fully restored!
            await sess.rewind(point_id=pt_t2a)
            msgs_undo = sess.messages("main")
            assert len(msgs_undo) == 6
            assert any(m.get("content") == "u2A" for m in msgs_undo)
            assert any(m.get("content") == "a2A-after-tool" for m in msgs_undo)
            assert len(sess.tool_facts("main")) == 1

            # Now rewind to T1 -> create Branch 2 Turn 2B -> cross-branch rewind back to T2A!
            await sess.rewind(point_id=pt_t1)
            await sess.submit("u2B")
            await sess.when_idle(timeout_s=5.0)
            assert any(m.get("content") == "a2B" for m in sess.messages("main"))

            await sess.rewind(point_id=pt_t2a)
            msgs_cross = sess.messages("main")
            contents_cross = [m.get("content") for m in msgs_cross]
            assert "u2A" in contents_cross and "a2A-after-tool" in contents_cross
            assert "u2B" not in contents_cross and "a2B" not in contents_cross
            assert len(sess.tool_facts("main")) == 1
            turns_cross = sess.turns("main")
            assert all(t.get("output") != "a2B" for t in turns_cross)

            # Cold-open replay MUST match live state identically!
            await sess.close()
            reopened = await srv.open_session("s-r2-p0")
            assert [m.get("content") for m in reopened.messages("main")] == contents_cross
            assert len(reopened.tool_facts("main")) == 1
            await reopened.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_r2_p1_1_probe_and_stale_sideband_never_mutate_branch_head(tmp_path: Path):
    async def run():
        probe_started = asyncio.Event()
        release_probe = asyncio.Event()
        prof = define_profile(id="main", instructions="M", models={"default": "prov/fast"})

        class SlowProbeProto:
            async def stream(self, req):
                last = req["payload"]["messages"][-1]["content"]
                if "SLOW_PROBE" in last:
                    probe_started.set()
                    await release_probe.wait()
                    yield {"type": "result", "text": "slow-answer", "stop": "stop", "usage": {"input": 5, "output": 5}}
                    return
                yield {"type": "result", "text": f"ok:{last}", "stop": "stop", "usage": {"input": 5, "output": 5}}

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=SlowProbeProto(),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("t1")
            await sess.when_idle(timeout_s=5.0)
            pt1 = sess.safe_points()[-1]["pointId"]

            # 1. Pure read-only probe() MUST NOT mutate branch head -> rewind(expected_head=head_before) succeeds!
            head_before = sess.view()["branch"]
            await sess.conversations.foreground().probe(prompt="FAST_PROBE")
            head_after = sess.view()["branch"]
            assert head_after == head_before

            # 2. Start slow probe on Branch 1, rewind to pt1 with expected_head=head_before, then let slow probe finish!
            probe_task = asyncio.create_task(sess.conversations.foreground().probe(prompt="SLOW_PROBE"))
            await asyncio.wait_for(probe_started.wait(), timeout=2.0)

            await sess.rewind(point_id=pt1, expected_head=head_before)
            b2_head_before = sess.view()["branch"]
            release_probe.set()
            await probe_task
            b2_head_after = sess.view()["branch"]
            assert b2_head_after == b2_head_before
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_r2_p1_2_p1_3_p2_1_p2_3_p2_4_closed_subhandles_cancel_replay_and_compaction_cancel(tmp_path: Path):
    async def run():
        comp_started = asyncio.Event()
        comp_never = asyncio.Event()
        big_tool = define_tool(
            name="big_echo",
            description="Big",
            parameters={"type": "object"},
            execute=lambda _a, _c: {"ok": True},
        )
        prof = define_profile(
            id="main",
            instructions="M",
            models={"default": "prov/fast"},
            tools=["big_echo"],
            context={"compaction": {"backgroundTriggerRatio": 0.75}},
        )

        class CompProto:
            async def stream(self, req):
                last = req["payload"]["messages"][-1]["content"]
                if "Compaction" in last or "compaction" in last or "logical units" in last.lower() or "archive" in last.lower():
                    comp_started.set()
                    await comp_never.wait()
                if "make_big" in last:
                    yield {
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "b1", "name": "big_echo", "arguments": '{"blob":"' + ("Z" * 1_100_000) + '"}'}],
                        "usage": {"input": 10, "output": 10},
                    }
                    return
                yield {"type": "result", "text": "done", "stop": "stop", "usage": {"input": 10, "output": 10}}

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[big_tool],
            protocol=CompProto(),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            # R2-P2-3: Oversized tool args MUST preserve argumentsOversized=True on final call:<ref>!
            await sess.submit("make_big")
            await sess.when_idle(timeout_s=5.0)
            cref = sess.tool_facts("main")[0]["callRef"]
            assert sess._journal.records[f"call:{cref}"].get("argumentsOversized") is True

            # R2-P1-3: directive("cancel", [], cancel_running_tools=True, request_id="c1") sequential & concurrent replay!
            c1, c2 = await asyncio.gather(
                sess.directive("cancel", [], cancel_running_tools=True, request_id="c1"),
                sess.directive("cancel", [], cancel_running_tools=True, request_id="c1"),
            )
            c3 = await sess.directive("cancel", [], cancel_running_tools=True, request_id="c1")
            assert c3.get("replayed") is True
            assert c1["commitSeq"] == c2["commitSeq"] == c3["commitSeq"]
            with pytest.raises(ServiceError) as exc_conf:
                await sess.directive("cancel", [], cancel_running_tools=True, cascade_children=False, request_id="c1")
            assert exc_conf.value.code == "request-id-conflict"

            # v0.17.0 root survival invariant: closing session root MUST fail with 409 cannot-close-root.
            with pytest.raises(ServiceError) as exc_root_close:
                await sess.conversations.terminate("main")
            assert exc_root_close.value.code == "cannot-close-root" and exc_root_close.value.status == 409

            # R2-P2-1 & R2-P2-4: Closing an IDLE non-root conversation with in-flight compaction cancels compaction
            # AND records cancelled attempt (zero stuck "pending" attempts)!
            child_comp = await sess.create_conversation(
                profile_id="main",
                parent_id="main",
                conversation_id="child_idle_comp",
            )
            await child_comp.submit("u1")
            await sess.when_idle(timeout_s=5.0)
            await child_comp.submit("u2")
            await sess.when_idle(timeout_s=5.0)
            comp_task = asyncio.create_task(sess.compact("child_idle_comp"))
            await asyncio.wait_for(comp_started.wait(), timeout=2.0)
            await sess.conversations.terminate("child_idle_comp")
            with pytest.raises((asyncio.CancelledError, Exception)):
                await comp_task
            pending_attempts = [
                (k, v.get("status"))
                for k, v in sess._journal.records.items()
                if k.startswith("attempt:") and isinstance(v, dict) and v.get("status") == "pending"
            ]
            assert pending_attempts == []

            # R2-P1-2: ALL 15 sub-handle read/subscribe methods MUST raise 503 session-closed after sess.close()!
            handle = sess.conversations.foreground()
            await sess.close()
            for fn in [
                lambda: handle.record(),
                lambda: handle.messages(),
                lambda: handle.turns(),
                lambda: handle.activity(),
                lambda: handle.context(),
                lambda: handle.response(),
                lambda: sess.conversations.list(),
                lambda: sess.conversations.get("main"),
                lambda: sess.conversations.foreground(),
                lambda: sess.conversations.children_of("main"),
                lambda: sess.conversations.is_descendant("main", "c1"),
                lambda: sess.interactions.list_pending(),
                lambda: sess.interactions.list_all(),
                lambda: sess.interactions.get("x"),
                lambda: sess.interactions.subscribe(lambda _r: None),
            ]:
                with pytest.raises(ServiceError) as exc_cl:
                    fn()
                assert exc_cl.value.code == "session-closed"
        finally:
            await srv.close()

    asyncio.run(run())


def test_r3_p1_1_rewind_reconciles_non_delegated_child_profile_and_preserves_rebind(tmp_path: Path):
    async def run():
        p_main = define_profile(id="main", instructions="Main v1", models={"default": "prov/fast"})
        p_extra = define_profile(id="extra", instructions="Extra non-delegated", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_main, p_extra],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(lambda _req: {"text": "ok", "stop": "stop"}),
        )
        try:
            sess = await srv.create_session(profile_id="main", session_id="s-r3")
            p0 = sess.safe_points()[0]["pointId"]

            # Case (a): Create host non-delegated child profile, emit safe point with it, then rewind(p0) -> MUST stay compatible!
            c_extra = await sess.conversations.create(profile_id="extra", parent_id="main", conversation_id="c_extra")
            await c_extra.submit("hi extra")
            await sess.when_idle(timeout_s=5.0)
            pt_with_extra = sess.safe_points()[-1]["pointId"]
            assert sess.implementation_info()["compatible"] is True

            await sess.rewind(point_id=p0)
            assert sess.conversations.get("c_extra") is None
            assert sess.implementation_info()["compatible"] is True
            await sess.submit("after rewind to p0")
            await sess.when_idle(timeout_s=5.0)

            # Case (c): Rewind back forward to pt_with_extra where c_extra exists -> MUST stay compatible!
            await sess.rewind(point_id=pt_with_extra)
            assert sess.conversations.get("c_extra") is not None
            assert sess.implementation_info()["compatible"] is True
            await sess.close()
        finally:
            await srv.close()

        # Case (b): Upgrade p_main structurally -> open -> rebind() -> rewind(p0) -> MUST NOT revert binding to pre-rebind hash!
        p_main_v2 = define_profile(
            id="main",
            instructions="Main v2 upgraded",
            models={"default": "prov/fast"},
            task_board=True,
        )
        srv2 = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_main_v2, p_extra],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(lambda _req: {"text": "ok-v2", "stop": "stop"}),
        )
        try:
            sess2 = await srv2.open_session("s-r3")
            assert sess2.implementation_info()["compatible"] is False
            await sess2.rebind()
            assert sess2.implementation_info()["compatible"] is True
            await sess2.rewind(point_id=p0)
            assert sess2.implementation_info()["compatible"] is True
            await sess2.submit("post upgrade rewind")
            await sess2.when_idle(timeout_s=5.0)
            assert sess2.turns("main")[-1]["output"] == "ok-v2"
            await sess2.close()
        finally:
            await srv2.close()

    asyncio.run(run())
