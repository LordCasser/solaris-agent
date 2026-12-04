"""Layer 5 Persistent HITL InteractionChannel tests (ask_user, tool_approval, P0-11, P1-11, P1-12)."""

import asyncio
import json
from pathlib import Path
import pytest

from solaris_agent import ServiceError, create_agent_server, define_profile, define_tool
from .helpers import DEFAULT_PROVIDER, MockProtocol


def test_p0_11_synchronous_on_interaction_resolve_and_subscribe_transitions(tmp_path: Path):
    async def run():
        events: list[tuple[str, str]] = []
        session_ref: list = []

        def on_inter(inter):
            # P0-11: Synchronously schedule resolve immediately upon on_interaction callback!
            if session_ref:
                asyncio.create_task(session_ref[0].interactions.resolve(inter["interactionId"], {"answer": "blue"}))

        prof = define_profile(
            id="main", instructions="HITL", models={"default": "prov/fast"},
            human_interaction={"allowAskUser": True, "askTimeoutMs": 10_000},
        )
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([
                {"text": "", "stop": "tools", "toolCalls": [{"id": "a1", "name": "ask_user", "arguments": json.dumps({"question": "Favorite color?", "options": ["red", "blue"]})}]},
                {"text": "You picked blue!", "stop": "stop"},
            ]),
            on_interaction=on_inter,
        )
        try:
            sess = await srv.create_session(profile_id="main")
            session_ref.append(sess)
            unsub = sess.interactions.subscribe(lambda rec: events.append((rec["interactionId"], rec["status"])))
            await sess.submit("ask me")
            await sess.when_idle(timeout_s=5.0)
            unsub()

            assert sess.turns("main")[-1]["output"] == "You picked blue!"
            statuses = [st for _, st in events]
            assert "pending" in statuses and "resolved" in statuses
            # Idempotent replay succeeds; conflicting resolution fails 409!
            iid = events[0][0]
            same = await sess.interactions.resolve(iid, {"answer": "blue"})
            assert same["status"] == "resolved"
            with pytest.raises(ServiceError) as exc:
                await sess.interactions.resolve(iid, {"answer": "red"})
            assert exc.value.code == "interaction-already-settled" and exc.value.status == 409
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_ask_user_zero_slot_concurrency_pauses_turn_duration_and_graceful_timeout(tmp_path: Path):
    async def run():
        sibling_ran = asyncio.Event()
        ask_seen = asyncio.Event()
        ask_id_holder: list[str] = []

        def fast_sibling(_a, _c):
            sibling_ran.set()
            return {"sibling": "done"}

        sib = define_tool(name="fast_sib", description="Sibling", parameters={"type": "object"}, execute=fast_sibling)
        prof = define_profile(
            id="main", instructions="Main", models={"default": "prov/fast"},
            tools=["fast_sib"],
            tool_scheduling={"maxConcurrentTools": 1},
            human_interaction={"allowAskUser": True, "askTimeoutMs": 5_000},
            limits={"turnDurationMs": 200},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "zero_slot",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[sib],
            protocol=MockProtocol([
                {
                    "text": "", "stop": "tools",
                    "toolCalls": [
                        {"id": "ak1", "name": "ask_user", "arguments": json.dumps({"question": "wait?"})},
                        {"id": "sb1", "name": "fast_sib", "arguments": "{}"},
                    ],
                },
                {"text": "survived pause", "stop": "stop"},
            ]),
            on_interaction=lambda r: (ask_id_holder.append(r["interactionId"]), ask_seen.set()),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("parallel ask and sibling")
            await asyncio.wait_for(ask_seen.wait(), timeout=2.0)
            # Under maxConcurrentTools=1, fast_sib STILL completes while ask_user is suspended!
            await asyncio.wait_for(sibling_ran.wait(), timeout=2.0)
            # Sleep longer than turnDurationMs=200ms while waiting on HITL -> MUST NOT time out Turn!
            await asyncio.sleep(0.32)
            await sess.interactions.resolve(ask_id_holder[0], {"answer": "proceed"})
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["status"] == "completed"
            assert sess.turns("main")[-1]["output"] == "survived pause"
            await sess.close()
        finally:
            await srv.close()

        # Default ask_user timeout returns graceful non-error notice & rejects late resolve with 409!
        timed_iid: list[str] = []
        p_to = define_profile(
            id="to", instructions="TO", models={"default": "prov/fast"},
            human_interaction={"allowAskUser": True, "askTimeoutMs": 80, "onAskTimeout": "return_timeout_notice"},
        )
        srv2 = create_agent_server(
            data_dir=tmp_path / "ask_to",
            profiles=[p_to],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([
                {"text": "", "stop": "tools", "toolCalls": [{"id": "t1", "name": "ask_user", "arguments": json.dumps({"question": "quick?"})}]},
                {"text": "proceeded with default", "stop": "stop"},
            ]),
            on_interaction=lambda r: timed_iid.append(r["interactionId"]),
        )
        try:
            s2 = await srv2.create_session(profile_id="to")
            await s2.submit("ask timeout")
            await s2.when_idle(timeout_s=5.0)
            assert s2.turns("main")[-1]["status"] == "completed"
            assert s2.interactions.get(timed_iid[0])["status"] == "expired"
            with pytest.raises(ServiceError) as exc:
                await s2.interactions.resolve(timed_iid[0], {"answer": "too late"})
            assert exc.value.code == "interaction-already-settled"
            await s2.close()
        finally:
            await srv2.close()

    asyncio.run(run())


def test_p1_11_p1_12_tool_approval_slot_release_no_premature_ack_profile_policy_and_atomic_cancel(tmp_path: Path):
    async def run():
        risky_execs = 0
        sib_done = asyncio.Event()
        approval_id_fut: asyncio.Future[str] = asyncio.get_running_loop().create_future()

        def risky_fn(_a, _c):
            nonlocal risky_execs
            risky_execs += 1
            return {"deployed": True}

        def read_fn(_a, _c):
            sib_done.set()
            return {"status": "ok"}

        # No tool-level approval_policy -> inherits Profile.humanInteraction.approvalPolicy="always"!
        risky = define_tool(name="deploy_prod", description="Deploy", parameters={"type": "object"}, execute=risky_fn)
        reader = define_tool(name="read_status", description="Read", parameters={"type": "object"}, approval_policy="never", execute=read_fn)

        prof = define_profile(
            id="main", instructions="Approval", models={"default": "prov/fast"},
            tools=["deploy_prod", "read_status"],
            tool_scheduling={"maxConcurrentTools": 1},
            human_interaction={"approvalPolicy": "always", "approvalTimeoutMs": 10_000},
        )
        proto = MockProtocol([
            {
                "text": "", "stop": "tools",
                "toolCalls": [
                    {"id": "d1", "name": "deploy_prod", "arguments": "{}"},
                    {"id": "r1", "name": "read_status", "arguments": "{}"},
                ],
            },
            {"text": "all approved", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path / "app1",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[risky, reader],
            protocol=proto,
            on_interaction=lambda r: (not approval_id_fut.done()) and approval_id_fut.set_result(r["interactionId"]),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("deploy and read")
            iid = await asyncio.wait_for(approval_id_fut, timeout=2.0)

            # Under maxConcurrentTools=1, deploy_prod released its slot so read_status ran immediately!
            await asyncio.wait_for(sib_done.wait(), timeout=2.0)
            assert risky_execs == 0

            # P1-11: Wait > 300ms (> 250ms quietWin) -> MUST NOT emit premature queued ACK or call model step 2!
            await asyncio.sleep(0.35)
            assert len(proto.requests) == 1
            assert risky_execs == 0

            # Approve -> executes ONCE and finishes Turn!
            await sess.interactions.resolve(iid, {"approved": True})
            await sess.when_idle(timeout_s=5.0)
            assert risky_execs == 1
            assert sess.turns("main")[-1]["output"] == "all approved"
            await sess.close()
        finally:
            await srv.close()

        # Denial + Fail-Closed timeout never execute tool + P1-12 atomic cancel single commitSeq!
        deny_execs = 0
        t_deny = define_tool(
            name="danger", description="Danger", parameters={"type": "object"},
            approval_policy="always", execute=lambda _a, _c: (deny_execs := deny_execs + 1),
        )
        seen_ids: list[str] = []
        cancel_events: list[str] = []
        p_d = define_profile(
            id="d", instructions="D", models={"default": "prov/fast"},
            tools=["danger"], human_interaction={"approvalTimeoutMs": 10_000},
        )
        srv2 = create_agent_server(
            data_dir=tmp_path / "app2",
            profiles=[p_d],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_deny],
            protocol=MockProtocol([
                {"text": "", "stop": "tools", "toolCalls": [{"id": "x1", "name": "danger", "arguments": "{}"}]},
                {"text": "denied handled", "stop": "stop"},
                {"text": "", "stop": "tools", "toolCalls": [{"id": "x2", "name": "danger", "arguments": "{}"}]},
            ]),
            on_interaction=lambda r: seen_ids.append(r["interactionId"]),
        )
        try:
            s2 = await srv2.create_session(profile_id="d")
            s2.interactions.subscribe(lambda rec: cancel_events.append(rec["status"]))
            await s2.submit("try danger")
            for _ in range(50):
                if len(seen_ids) >= 1:
                    break
                await asyncio.sleep(0.01)
            await s2.interactions.resolve(seen_ids[0], {"approved": False, "reason": "too risky"})
            await s2.when_idle(timeout_s=5.0)
            assert deny_execs == 0
            assert s2.turns("main")[-1]["output"] == "denied handled"

            # Now test atomic cancel while pending approval!
            await s2.submit("try danger 2")
            for _ in range(50):
                if len(seen_ids) >= 2:
                    break
                await asyncio.sleep(0.01)
            seq_before = s2._journal.seq
            cancel_res = await s2.conversations.foreground().cancel()
            assert cancel_res["commitSeq"] == seq_before + 1  # ONE single atomic JSONL line!
            assert s2.interactions.get(seen_ids[1])["status"] == "cancelled"
            assert "cancelled" in cancel_events
            assert deny_execs == 0
            await s2.close()
        finally:
            await srv2.close()

    asyncio.run(run())
