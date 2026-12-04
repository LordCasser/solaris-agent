"""Layer 3 Sideband, Probe, Collaboration, Prefix KV Cache Parity & Deadlock tests (P0-5, P0-9, P1-9)."""

import asyncio
import json
from pathlib import Path
import pytest

from solaris_agent import ServiceError, create_agent_server, define_profile, define_tool
from solaris_agent.runtime.collaboration.wait_graph import DependencyWaitGraph
from .helpers import DEFAULT_PROVIDER, MockProtocol


def test_p0_5_and_p2_2_sideband_kv_prefix_parity_and_tool_choice_omission(tmp_path: Path):
    async def run():
        echo = define_tool(name="echo", description="Echo", parameters={"type": "object"}, execute=lambda _a, _c: {"ok": True})
        prof_with_tools = define_profile(
            id="with_tools", instructions="Main", models={"default": "prov/fast"},
            tools=["echo"], tool_scheduling={"maxConcurrentTools": 2},
        )
        prof_no_tools = define_profile(id="no_tools", instructions="No tools", models={"default": "prov/fast"})

        proto = MockProtocol([
            {"text": "", "stop": "tools", "toolCalls": [{"id": "e1", "name": "echo", "arguments": "{}"}]},
            {"text": "main-answer", "stop": "stop"},
            {"text": "sideband-answer", "stop": "stop"},
            {"text": "no-tools-main", "stop": "stop"},
            {"text": "no-tools-probe", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof_with_tools, prof_no_tools],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[echo],
            protocol=proto,
        )
        try:
            s1 = await srv.create_session(profile_id="with_tools")
            await s1.submit("run echo")
            await s1.when_idle()
            probe_res = await s1.conversations.foreground().probe(prompt="summarize")
            assert probe_res["text"] == "sideband-answer"

            main_req = proto.requests[1]["payload"]
            sb_req = proto.requests[2]["payload"]
            # P0-5: schedulingGuidance appears ONCE, NOT duplicated!
            sys_prompt = main_req["messages"][0]["content"]
            assert sys_prompt.count("<tool_scheduling>") == 1
            # 100% byte-identical system prompt + lockedTools + message prefix!
            assert sb_req["messages"][0] == main_req["messages"][0]
            assert sb_req["tools"] == main_req["tools"]
            assert sb_req["toolChoice"] == "none"
            assert sb_req["messages"][:-2] == main_req["messages"][:]  # main_answer + directivePrompt appended after prefix
            await s1.close()

            # P2-2: When lockedTools is empty, sideband MUST omit toolChoice!
            s2 = await srv.create_session(profile_id="no_tools")
            await s2.submit("hi")
            await s2.when_idle()
            await s2.conversations.foreground().probe(prompt="inspect")
            sb_empty = proto.requests[4]["payload"]
            assert "tools" not in sb_empty
            assert "toolChoice" not in sb_empty
            await s2.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p0_9_and_p1_9_collaboration_ask_closed_send_artifact_ownership_and_3node_cycle(tmp_path: Path):
    async def run():
        # 1. 3-node DependencyWaitGraph cycle detection (A -> B -> C -> A)
        wg = DependencyWaitGraph()
        rel_ab = wg.try_acquire_wait_edge("A", ["B"])
        rel_bc = wg.try_acquire_wait_edge("B", ["C"])
        with pytest.raises(ServiceError) as exc_cyc:
            wg.try_acquire_wait_edge("C", ["A"])
        assert exc_cyc.value.code == "deadlock-detected"
        rel_ab()
        rel_bc()

        # 2. Full collaboration test: self-target forbidden, read-only ask on closed child,
        #    sideband seal + whitelist, conversation_send + artifact ownership!
        big_data = "X" * 20_000
        produce = define_tool(name="produce", description="Produce", parameters={"type": "object"}, execute=lambda _a, _c: big_data)
        p_main = define_profile(
            id="main", instructions="Main", models={"default": "prov/fast"},
            tools=["produce"],
            delegation={"allowedProfiles": ["ephem", "peer"], "maxDepth": 2, "maxActiveChildren": 5, "allowCommunication": True},
        )
        p_ephem = define_profile(
            id="ephem", instructions="Ephem", models={"default": "prov/fast"}, retention="ephemeral",
        )
        p_peer = define_profile(
            id="peer", instructions="Peer", models={"default": "prov/fast"},
            tools=["produce"],
            delegation={"allowedProfiles": [], "maxDepth": 0, "maxActiveChildren": 0, "allowCommunication": True},
        )

        # Scripted protocol routes by system/user content
        def script(req):
            msgs = req["payload"]["messages"]
            last = msgs[-1]["content"]
            if "Cross-conversation consultation" in last:
                return {"text": "ephem-closed-answer", "stop": "stop"}
            if last == "work ephem":
                return {"text": "ephem-done", "stop": "stop"}
            if last == "self ask":
                return {
                    "text": "", "stop": "tools",
                    "toolCalls": [{"id": "sa1", "name": "conversation_ask", "arguments": json.dumps({"targetId": "main", "question": "me?"})}],
                }
            if last == "ask closed":
                return {
                    "text": "", "stop": "tools",
                    "toolCalls": [{"id": "ac1", "name": "conversation_ask", "arguments": json.dumps({"targetId": "e1", "question": "what did you find?"})}],
                }
            if last == "make artifact":
                return {
                    "text": "", "stop": "tools",
                    "toolCalls": [{"id": "pr1", "name": "produce", "arguments": "{}"}],
                }
            if last.startswith("read artifact:"):
                aref = last.split(":", 1)[1]
                return {
                    "text": "", "stop": "tools",
                    "toolCalls": [{"id": "ra1", "name": "read_artifact", "arguments": json.dumps({"artifactRef": aref})}],
                }
            if last.startswith("send artifact:"):
                aref = last.split(":", 1)[1]
                return {
                    "text": "", "stop": "tools",
                    "toolCalls": [{
                        "id": "sd1", "name": "conversation_send",
                        "arguments": json.dumps({"targetId": "p1", "content": "check artifact", "artifactRefs": [aref], "autoWake": True}),
                    }],
                }
            return {"text": "ok", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_main, p_ephem, p_peer],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[produce],
            protocol=MockProtocol(script),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            e1 = await sess.conversations.create(profile_id="ephem", parent_id="main", conversation_id="e1")
            await e1.submit("work ephem")
            await sess.when_idle()
            assert e1.record()["lifecycle"] == "closed"

            # Self-target ask rejected cleanly as error receipt (self-target-forbidden)
            await sess.submit("self ask")
            await sess.when_idle()
            sa_fact = next(f for f in sess.tool_facts("main") if f["name"] == "conversation_ask")
            assert sa_fact["status"] == "failed" and sa_fact["error"]["code"] == "self-target-forbidden"

            # Read-only ask on closed ephemeral child succeeds with ZERO writeback!
            before_e1_msgs = len(e1.messages())
            await sess.submit("ask closed")
            await sess.when_idle()
            ask_facts = [f for f in sess.tool_facts("main") if f["name"] == "conversation_ask"]
            assert ask_facts[-1]["status"] == "succeeded"
            assert len(e1.messages()) == before_e1_msgs
            assert e1.record()["stagedEvents"] == []

            # Sideband model whitelist enforcement + seal check!
            with pytest.raises(ServiceError) as exc_wl:
                await sess.conversations.foreground().sideband(directive_prompt="x", model="prov/alt")
            assert exc_wl.value.code == "model-not-allowed"

            leaked_commit = None

            def capture_commit(_res, commit):
                nonlocal leaked_commit
                leaked_commit = commit

            await sess.conversations.foreground().sideband(directive_prompt="check seal", on_complete=capture_commit)
            assert leaked_commit is not None
            with pytest.raises(ServiceError) as exc_seal:
                leaked_commit.record_event({"event": "conversation_consulted", "content": "x"})
            assert exc_seal.value.code == "sideband-sealed"

            # Artifact ownership: peer CANNOT read main's artifact BEFORE inbox delivery, CAN read AFTER!
            await sess.submit("make artifact")
            await sess.when_idle()
            prod_fact = next(f for f in sess.tool_facts("main") if f["name"] == "produce")
            prod_ref = prod_fact["artifactRef"]

            p1 = await sess.conversations.create(profile_id="peer", parent_id="main", conversation_id="p1")
            await p1.submit(f"read artifact:{prod_ref}")
            await sess.when_idle()
            p1_ra1 = next(f for f in sess.tool_facts("p1") if f["name"] == "read_artifact")
            assert p1_ra1["status"] == "failed" and p1_ra1["error"]["code"] == "artifact-not-found"

            # Now send artifact ref via conversation_send (auto-wakes p1 and delivers inbox as native role:"event"!)
            await sess.submit(f"send artifact:{prod_ref}")
            await sess.when_idle()
            assert any(m.get("role") == "event" and m.get("event") == "conversation_inbox_delivery" for m in p1.messages())

            await p1.submit(f"read artifact:{prod_ref}")
            await sess.when_idle()
            p1_ra_all = [f for f in sess.tool_facts("p1") if f["name"] == "read_artifact"]
            assert p1_ra_all[-1]["status"] == "succeeded"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())
