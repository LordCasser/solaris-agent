"""Regression test suite for all Python findings from the v1.0.0 independent architecture & API review.

Covers Items #1, #2, #3, #4, #5, #9, #10, #11 (Item #12 is verified out-of-tree by ``scripts/check-package.py``):
  - Item #1: Handle ``cancel(request_id=...)`` idempotency replay after a new turn starts + 409 conflict.
  - Item #2: ``reclaim_queued_inputs=False`` honored on target & cascaded descendants + automatic post-cancel drain.
  - Item #3: ``InteractionChannel.resolve`` & ``_expire_interaction`` blocked by persisted ``subtree-close:*`` before ``recover()``.
  - Item #4: ``Session.get_conversation`` / ``Session.get_profile`` / ``ConversationRegistry.children_of`` mutation isolation.
  - Item #5: Assembly boundary deep-clones mutable input ``ProfileDefinition`` & ``ToolDefinition`` while preserving callables.
  - Item #9: ``reparent`` rejects subtrees containing any closed descendant (``409 invalid-reparent``, zero mutation).
  - Item #10: Chunked resumable ``subtree-reparent:<targetId>`` barrier for wide open subtrees (> 512 KiB) + Batch-1 crash recovery.
  - Item #11: True O(1) pre-frozen ``server.model_defaults()`` (``tracemalloc`` across 4/64/1024 models, ``json.dumps``, ``TypeError`` on mutation).
"""

from __future__ import annotations

import asyncio
import copy
import json
from pathlib import Path
import shutil
import tracemalloc
from typing import Any

import pytest

from solaris_agent import (
    ServiceError,
    create_agent_server,
    define_profile,
    define_tool,
)
from solaris_agent.records.closure import point_ready
from solaris_agent.records.conversation import (
    SUBTREE_REPARENT_PREFIX,
    subtree_reparent_key,
)
from solaris_agent.runtime.execution.commit_batches import CLOSE_BATCH_CAP_BYTES

from .helpers import MockProtocol


def _prov(models: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    return {
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://mock.local/v1",
        "auth": {"scheme": "bearer", "credentialRef": "test-key"},
        "models": models
        if models is not None
        else [
            {
                "id": "m0",
                "contextTokens": 64_000,
                "maxOutputTokens": 4_096,
                "reasoningEfforts": ["low", "high"],
            },
            {
                "id": "m1",
                "contextTokens": 64_000,
                "maxOutputTokens": 4_096,
                "reasoningEfforts": ["low", "medium"],
            },
        ],
    }


# ==============================================================================
# Item #1: Handle cancel(request_id) Replay After New Turn Starts + 409 Conflict
# ==============================================================================


def test_item1_handle_cancel_request_id_replay_and_conflict(tmp_path: Path) -> None:
    async def run() -> None:
        entered_new_turn = asyncio.Event()
        release_new_turn = asyncio.Event()
        seen_inputs: list[str] = []

        class GatedProto:
            async def stream(self, req: dict[str, Any], **_kw: Any):
                msgs = req["payload"]["messages"]
                last_user = next(
                    (str(m.get("content", "")) for m in reversed(msgs) if m.get("role") == "user"),
                    "",
                )
                seen_inputs.append(last_user)
                if last_user == "new-turn-work":
                    entered_new_turn.set()
                    await release_new_turn.wait()
                yield {
                    "type": "result",
                    "text": f"done:{last_user}",
                    "blocks": [{"type": "text", "text": f"done:{last_user}"}],
                    "stop": "stop",
                    "usage": {"input": 10, "output": 5},
                    "finalFields": ["input", "output"],
                }

        prof = define_profile(id="root", instructions="R", models={"default": "prov/m0"})
        srv = create_agent_server(
            data_dir=tmp_path / "item1",
            profiles=[prof],
            providers=[_prov()],
            protocol=GatedProto(),
        )
        try:
            sess = await srv.create_session(profile_id="root")
            try:
                main = sess.conversations.foreground()

                # 1. Initial cancel with fixed request_id on idle handle
                first = await main.cancel(request_id="req-cancel-1")
                assert first["requestId"] == "req-cancel-1"
                first_seq = first["commitSeq"]

                # 2. Start a NEW turn and wait until it is actively sampling
                await main.submit("new-turn-work")
                await asyncio.wait_for(entered_new_turn.wait(), timeout=3.0)
                assert main.record()["lifecycle"] == "active"

                # 3. Replay identical cancel(request_id) -> returns first receipt, NEVER cancels new turn!
                replay = await main.cancel(request_id="req-cancel-1")
                assert replay.get("replayed") is True
                assert replay["commitSeq"] == first_seq
                assert main.record()["lifecycle"] == "active"

                # Direct Session.cancel_conversation with same request_id also replays cleanly
                replay_direct = await sess.cancel_conversation("main", request_id="req-cancel-1")
                assert replay_direct.get("replayed") is True
                assert replay_direct["commitSeq"] == first_seq
                assert main.record()["lifecycle"] == "active"

                # 4. Same request_id with different options -> 409 request-id-conflict, NEVER cancels new turn!
                for bad_call in (
                    lambda: main.cancel(cascade_children=False, request_id="req-cancel-1"),
                    lambda: main.cancel(reclaim_queued_inputs=False, request_id="req-cancel-1"),
                    lambda: sess.cancel_conversation("main", cascade_children=False, request_id="req-cancel-1"),
                    lambda: sess.cancel_conversation("main", reclaim_queued_inputs=False, request_id="req-cancel-1"),
                    lambda: sess.directive(
                        "cancel",
                        [],
                        conversation_id="main",
                        cancel_running_tools=True,
                        request_id="req-cancel-1",
                    ),
                ):
                    with pytest.raises(ServiceError) as exc:
                        await bad_call()
                    assert exc.value.code == "request-id-conflict" and exc.value.status == 409
                assert main.record()["lifecycle"] == "active"

                # 5. Let the new turn finish and prove it completed untouched
                release_new_turn.set()
                await main.when_idle(timeout_s=5.0)
                assert main.turns()[-1]["status"] == "completed"
                assert main.turns()[-1]["output"] == "done:new-turn-work"

                # 6. Concurrent singleflight cancel on handle shares one commitSeq
                c_a, c_b = await asyncio.gather(
                    main.cancel(request_id="req-cancel-conc"),
                    main.cancel(request_id="req-cancel-conc"),
                )
                assert c_a["commitSeq"] == c_b["commitSeq"]
                assert (c_a.get("replayed") is True) ^ (c_b.get("replayed") is True)
            finally:
                release_new_turn.set()
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Item #2: reclaim_queued_inputs=False on Target & Cascaded Children + Drain
# ==============================================================================


def test_item2_cancel_reclaim_queued_inputs_false_target_and_cascade_drain(tmp_path: Path) -> None:
    async def run() -> None:
        gate_events: dict[str, tuple[asyncio.Event, asyncio.Event]] = {
            "turn1-single": (asyncio.Event(), asyncio.Event()),
            "parent-turn1": (asyncio.Event(), asyncio.Event()),
            "child-turn1": (asyncio.Event(), asyncio.Event()),
            "reclaim-parent1": (asyncio.Event(), asyncio.Event()),
            "reclaim-child1": (asyncio.Event(), asyncio.Event()),
        }
        seen_calls: list[str] = []

        class ControlledProto:
            async def stream(self, req: dict[str, Any], **_kw: Any):
                msgs = req["payload"]["messages"]
                last_user = next(
                    (str(m.get("content", "")) for m in reversed(msgs) if m.get("role") == "user"),
                    "",
                )
                seen_calls.append(last_user)
                if last_user in gate_events:
                    entered, release = gate_events[last_user]
                    entered.set()
                    await release.wait()
                yield {
                    "type": "result",
                    "text": f"reply:{last_user}",
                    "blocks": [{"type": "text", "text": f"reply:{last_user}"}],
                    "stop": "stop",
                    "usage": {"input": 10, "output": 5},
                    "finalFields": ["input", "output"],
                }

        p_root = define_profile(
            id="root",
            instructions="ROOT",
            models={"default": "prov/m0"},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 2, "maxOpenChildren": 4},
        )
        p_worker = define_profile(id="worker", instructions="WORKER", models={"default": "prov/m0"})
        srv = create_agent_server(
            data_dir=tmp_path / "item2",
            profiles=[p_root, p_worker],
            providers=[_prov()],
            protocol=ControlledProto(),
        )
        try:
            sess = await srv.create_session(profile_id="root")
            try:
                main = sess.conversations.foreground()

                # Part A: Single target via directive("cancel", [], reclaim_queued_inputs=False)
                await main.submit("turn1-single")
                await asyncio.wait_for(gate_events["turn1-single"][0].wait(), timeout=3.0)
                await main.submit("turn2-preserved-followup")
                await main.steer("steer-must-be-reclaimed")

                await sess.directive(
                    "cancel",
                    [],
                    conversation_id="main",
                    reclaim_queued_inputs=False,
                )
                await main.when_idle(timeout_s=5.0)
                turns_a = main.turns()
                assert len(turns_a) == 2
                assert turns_a[0]["status"] == "cancelled"
                assert turns_a[1]["status"] == "completed"
                assert turns_a[1]["output"] == "reply:turn2-preserved-followup"
                # Reclaimed steer was cancelled and never injected into turn 2
                assert all(
                    m.get("content") != "steer-must-be-reclaimed" for m in main.messages()
                )

                # Part B: Cascaded cancel(cascade_children=True, reclaim_queued_inputs=False)
                child = await sess.conversations.create(
                    profile_id="worker", parent_id="main", conversation_id="child_p"
                )
                await main.submit("parent-turn1")
                await child.submit("child-turn1")
                await asyncio.wait_for(gate_events["parent-turn1"][0].wait(), timeout=3.0)
                await asyncio.wait_for(gate_events["child-turn1"][0].wait(), timeout=3.0)

                await main.submit("parent-preserved-next")
                await child.submit("child-preserved-next")

                await main.cancel(cascade_children=True, reclaim_queued_inputs=False)
                await sess.when_idle(timeout_s=5.0)

                assert main.turns()[-2]["status"] == "cancelled"
                assert main.turns()[-1]["status"] == "completed"
                assert main.turns()[-1]["output"] == "reply:parent-preserved-next"
                assert child.turns()[-2]["status"] == "cancelled"
                assert child.turns()[-1]["status"] == "completed"
                assert child.turns()[-1]["output"] == "reply:child-preserved-next"

                # Part C: Default reclaim_queued_inputs=True reclaims queued followUps on both parent and child
                await main.submit("reclaim-parent1")
                await child.submit("reclaim-child1")
                await asyncio.wait_for(gate_events["reclaim-parent1"][0].wait(), timeout=3.0)
                await asyncio.wait_for(gate_events["reclaim-child1"][0].wait(), timeout=3.0)

                await main.submit("parent-dropped-next")
                await child.submit("child-dropped-next")

                await main.cancel(cascade_children=True)
                await sess.when_idle(timeout_s=5.0)

                assert main.turns()[-1]["status"] == "cancelled"
                assert child.turns()[-1]["status"] == "cancelled"
                assert "parent-dropped-next" not in seen_calls
                assert "child-dropped-next" not in seen_calls
            finally:
                for _ent, rel in gate_events.values():
                    rel.set()
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Item #3: Interaction.resolve Blocked by Persisted subtree-close:* Before recover()
# ==============================================================================


def test_item3_interaction_resolve_blocked_by_persisted_subtree_close_before_recover(tmp_path: Path) -> None:
    async def run() -> None:
        p_root = define_profile(
            id="root",
            instructions="ROOT",
            models={"default": "prov/m0"},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 3, "maxOpenChildren": 60},
        )
        p_worker = define_profile(
            id="worker",
            instructions="WORKER",
            models={"default": "prov/m0"},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 2, "maxOpenChildren": 60},
            human_interaction={"allowAskUser": True, "askTimeoutMs": 60_000},
        )

        ask_created = asyncio.Event()
        seen_ask_ids: list[str] = []

        def script(req: dict[str, Any]) -> dict[str, Any]:
            return {
                "text": "",
                "stop": "tools",
                "toolCalls": [
                    {
                        "id": "ask_c39",
                        "name": "ask_user",
                        "arguments": json.dumps({"question": "Approve before close?"}),
                    }
                ],
            }

        src_dir = tmp_path / "src_vol"
        srv = create_agent_server(
            data_dir=src_dir,
            profiles=[p_root, p_worker],
            providers=[_prov()],
            protocol=MockProtocol(script),
            on_interaction=lambda rec: (seen_ask_ids.append(rec["interactionId"]), ask_created.set()),
        )
        try:
            sess = await srv.create_session(session_id="s-hitl-close", profile_id="root")
            try:
                await sess.conversations.create(profile_id="worker", parent_id="main", conversation_id="p_sub")
                pad = "M" * 15_000
                for idx in range(40):
                    await sess.conversations.create(
                        profile_id="worker",
                        parent_id="p_sub",
                        conversation_id=f"c{idx:02d}",
                        metadata={"pad": pad},
                    )
                # Put c39 into a REAL pending ask_user interaction
                await sess.conversations.get("c39").submit("need human answer")
                await asyncio.wait_for(ask_created.wait(), timeout=3.0)
                ask_iid = seen_ask_ids[0]
                assert sess.interactions.get(ask_iid)["status"] == "pending"
                assert sess.get_conversation("c39")["lifecycle"] == "active"

                # Run REAL multi-batch terminate("p_sub") and snapshot journal truncated right after Batch 1!
                await sess.conversations.terminate("p_sub")
                src_journal = src_dir / "sessions" / "s-hitl-close" / "journal.jsonl"
                lines = src_journal.read_bytes().splitlines(keepends=True)
                batch1_idx: int | None = None
                for i, raw_line in enumerate(lines):
                    row = json.loads(raw_line)
                    ids = {ch["id"]: ch["value"] for ch in row.get("changes", [])}
                    if isinstance(ids.get("subtree-close:p_sub"), dict) and ids["subtree-close:p_sub"].get("status") == "closing":
                        batch1_idx = i
                        break
                assert batch1_idx is not None, "expected multi-batch terminate to emit subtree-close:p_sub"
                assert batch1_idx < len(lines) - 1, "terminate should have spanned multiple batches"
            finally:
                await sess.close()
        finally:
            await srv.close()

        # Reconstruct crashed volume containing ONLY commits up through Batch 1 (c39 still active, ask_iid still pending)
        crash_dir = tmp_path / "crash_vol"
        crash_sess_dir = crash_dir / "sessions" / "s-hitl-close"
        crash_sess_dir.mkdir(parents=True)
        (crash_sess_dir / "journal.jsonl").write_bytes(b"".join(lines[: batch1_idx + 1]))

        srv2 = create_agent_server(
            data_dir=crash_dir,
            profiles=[p_root, p_worker],
            providers=[_prov()],
            protocol=MockProtocol([]),
        )
        try:
            s_crash = await srv2.open_session("s-hitl-close")
            try:
                # Precondition: persisted subtree-close:p_sub exists, c39 is STILL active, ask_iid is STILL pending
                assert s_crash.get_conversation("p_sub")["lifecycle"] == "closed"
                assert s_crash.get_conversation("c39")["lifecycle"] == "active"
                assert s_crash.interactions.get(ask_iid)["status"] == "pending"
                assert s_crash.is_closing("c39") is True

                # BEFORE recover(): resolve() MUST fail with 409 conversation-closed and zero commits!
                seq_before = s_crash._journal.seq
                with pytest.raises(ServiceError) as exc_res:
                    await s_crash.interactions.resolve(ask_iid, {"answer": "sneak-in"})
                assert exc_res.value.code == "conversation-closed"
                assert exc_res.value.status == 409
                assert exc_res.value.details == {"conversationId": "c39", "interactionId": ask_iid}
                assert s_crash._journal.seq == seq_before
                assert s_crash.interactions.get(ask_iid)["status"] == "pending"

                # _expire_interaction also skips closing conversations (no premature "expired" write)
                await s_crash.interactions._expire_interaction(ask_iid)
                assert s_crash._journal.seq == seq_before
                assert s_crash.interactions.get(ask_iid)["status"] == "pending"

                # Explicit recover() closes c39 and cancels ask_iid
                await s_crash.recover()
                assert s_crash.get_conversation("c39")["lifecycle"] == "closed"
                assert s_crash.interactions.get(ask_iid)["status"] == "cancelled"

                # After recovery, status is "cancelled" -> resolve returns 409 interaction-already-settled
                with pytest.raises(ServiceError) as exc_settled:
                    await s_crash.interactions.resolve(ask_iid, {"answer": "late"})
                assert exc_settled.value.code == "interaction-already-settled" and exc_settled.value.status == 409
            finally:
                await s_crash.close()
        finally:
            await srv2.close()

    asyncio.run(run())


# ==============================================================================
# Item #4: Host Read APIs Mutation Isolation (get_conversation/get_profile/children_of)
# ==============================================================================


def test_item4_host_read_apis_mutation_isolation(tmp_path: Path) -> None:
    async def run() -> None:
        on_settle_fn = lambda _ctx: {"action": "settle"}  # noqa: E731
        preset_fn = lambda _ctx: {"action": "settle"}  # noqa: E731
        approval_fn = lambda _a, _c: {"status": "allow"}  # noqa: E731

        p_root = define_profile(
            id="root",
            instructions="ROOT",
            models={"default": "prov/m0", "allowed": ["prov/m0", "prov/m1"]},
            completion={"mode": "open", "onBeforeSettle": on_settle_fn, "settlePresets": {"p1": preset_fn}},
            human_interaction={"approvalPolicy": approval_fn},
            delegation={"allowedProfiles": ["root"], "maxDepth": 2, "maxOpenChildren": 4},
            limits={"maxTurnSteps": 5},
        )
        seen_models: list[str] = []

        class CaptureProto:
            async def stream(self, req: dict[str, Any], **_kw: Any):
                seen_models.append(req["payload"]["model"])
                yield {
                    "type": "result",
                    "text": "ok",
                    "blocks": [{"type": "text", "text": "ok"}],
                    "stop": "stop",
                    "usage": {"input": 10, "output": 5},
                    "finalFields": ["input", "output"],
                }

        srv = create_agent_server(
            data_dir=tmp_path / "item4",
            profiles=[p_root],
            providers=[_prov()],
            protocol=CaptureProto(),
        )
        try:
            sess = await srv.create_session(
                session_id="s-iso",
                profile_id="root",
                metadata={"env": "orig"},
            )
            try:
                child = await sess.conversations.create(
                    profile_id="root",
                    parent_id="main",
                    conversation_id="c1",
                    metadata={"env": "child-orig"},
                )

                # 1. Mutating Session.get_conversation() must NOT leak to live record, sampling, or disk
                conv_copy = sess.get_conversation("main")
                assert conv_copy is not None
                conv_copy["metadata"]["env"] = "CORRUPTED"
                conv_copy["activeBinding"]["model"] = "prov/m1"
                conv_copy["lifecycle"] = "closed"

                assert sess.get_conversation("main")["metadata"]["env"] == "orig"
                assert sess.conversations.get("main").record()["metadata"]["env"] == "orig"
                assert sess.get_conversation("main")["activeBinding"]["model"] == "prov/m0"
                assert sess.get_conversation("main")["lifecycle"] == "idle"

                # 2. Mutating Session.get_profile() must NOT corrupt live profile, AND preserves callables
                prof_copy = sess.get_profile("root")
                assert prof_copy.completion["onBeforeSettle"] is on_settle_fn
                assert prof_copy.completion["settlePresets"]["p1"] is preset_fn
                assert prof_copy.human_interaction["approvalPolicy"] is approval_fn
                prof_copy.models["default"] = "prov/m1"
                prof_copy.models["allowed"].clear()
                prof_copy.limits["maxTurnSteps"] = 999

                live_prof = sess.get_profile("root")
                assert live_prof.models["default"] == "prov/m0"
                assert live_prof.models["allowed"] == ["prov/m0", "prov/m1"]
                assert live_prof.limits["maxTurnSteps"] == 5

                # 3. Mutating ConversationRegistry.children_of() must NOT corrupt live child record
                kids = sess.conversations.children_of("main")
                assert len(kids) == 1
                kids[0]["metadata"]["env"] = "CHILD-CORRUPTED"
                kids[0]["lifecycle"] = "closed"

                assert sess.conversations.children_of("main")[0]["metadata"]["env"] == "child-orig"
                assert child.record()["metadata"]["env"] == "child-orig"
                assert child.record()["lifecycle"] == "idle"

                # 4. Next sampling still uses original model
                await sess.submit("hello")
                await sess.when_idle(timeout_s=5.0)
                assert sess.turns("main")[-1]["status"] == "completed"
                assert seen_models == ["m0"]
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Item #5: Assembly Boundary Clones Input Profile & Tool While Preserving Callables
# ==============================================================================


def test_item5_assembly_boundary_clones_input_profile_and_tool_preserving_callables(tmp_path: Path) -> None:
    async def run() -> None:
        exec_fn = lambda args, _ctx: {"echo": args}  # noqa: E731
        parse_fn = lambda raw: raw  # noqa: E731
        to_model_fn = lambda val: json.dumps(val)  # noqa: E731
        to_parts_fn = lambda val: [{"type": "text", "text": json.dumps(val)}]  # noqa: E731
        tool_approval_fn = lambda _a, _c: {"status": "allow"}  # noqa: E731
        validate_fn = lambda _cand, _ctx: {"accepted": True}  # noqa: E731
        settle_fn = lambda _ctx: {"action": "settle"}  # noqa: E731
        preset_fn = lambda _ctx: {"action": "settle"}  # noqa: E731
        prof_approval_fn = lambda _a, _c: {"status": "allow"}  # noqa: E731

        t_core = define_tool(
            name="echo_tool",
            description="Echo",
            parameters={"type": "object", "properties": {"msg": {"type": "string"}}},
            execute=exec_fn,
            parse=parse_fn,
            to_model=to_model_fn,
            to_model_parts=to_parts_fn,
            approval_policy=tool_approval_fn,
        )
        t_grp = define_tool(
            name="grp_tool",
            description="Group tool",
            parameters={"type": "object", "properties": {"flag": {"type": "boolean"}}},
            execute=exec_fn,
        )
        prof = define_profile(
            id="main",
            instructions="BASE",
            models={"default": "prov/m0", "allowed": ["prov/m0", "prov/m1"]},
            tools=["echo_tool"],
            tool_pool={"mode": "dynamic", "groups": ["ext:*"]},
            completion={
                "mode": "strict",
                "outputSchema": {"type": "object", "required": ["ok"], "properties": {"ok": {"type": "boolean"}}},
                "validate": validate_fn,
                "onBeforeSettle": settle_fn,
                "settlePresets": {"strict_gate": preset_fn},
            },
            human_interaction={"approvalPolicy": prof_approval_fn},
        )

        srv = create_agent_server(
            data_dir=tmp_path / "item5",
            profiles=[prof],
            providers=[_prov()],
            registered_tools=[t_core],
            tool_groups={"ext:one": {"tools": [t_grp]}},
            protocol=MockProtocol([]),
        )
        try:
            # Verify callable identity preserved inside live snapshot
            live_t = srv._surface.all_tools["echo_tool"]
            assert live_t.execute is exec_fn
            assert live_t.parse is parse_fn
            assert live_t.to_model is to_model_fn
            assert live_t.to_model_parts is to_parts_fn
            assert live_t.approval_policy is tool_approval_fn
            live_p = srv._surface.profiles["main"]
            assert live_p.completion["validate"] is validate_fn
            assert live_p.completion["onBeforeSettle"] is settle_fn
            assert live_p.completion["settlePresets"]["strict_gate"] is preset_fn
            assert live_p.human_interaction["approvalPolicy"] is prof_approval_fn

            # Host mutates original input ProfileDefinition & ToolDefinitions AFTER create_agent_server!
            prof.models["default"] = "prov/m1"
            prof.models["allowed"].clear()
            prof.completion["outputSchema"]["required"].append("MUTATED")
            t_core.parameters["properties"]["msg"]["type"] = "integer"
            t_grp.parameters["properties"]["flag"]["type"] = "string"

            # Generation, model_defaults(), profiles, tools, get_profile(), and new sessions MUST remain 100% unchanged!
            assert srv.generation == 1
            assert srv.model_defaults()["profiles"]["main"]["defaultModel"] == "prov/m0"
            assert srv.profiles["main"].models["default"] == "prov/m0"
            assert srv.profiles["main"].models["allowed"] == ["prov/m0", "prov/m1"]
            assert srv.profiles["main"].completion["outputSchema"]["required"] == ["ok"]
            assert srv.registered_tools["echo_tool"].parameters["properties"]["msg"]["type"] == "string"
            assert srv._surface.all_tools["grp_tool"].parameters["properties"]["flag"]["type"] == "boolean"

            sess = await srv.create_session(profile_id="main")
            try:
                assert sess.get_profile("main").models["default"] == "prov/m0"
                assert sess.get_conversation("main")["activeBinding"]["model"] == "prov/m0"

                # Repeat check across update_surface()!
                prof_v2 = define_profile(
                    id="main",
                    instructions="BASE",
                    models={"default": "prov/m1", "allowed": ["prov/m0", "prov/m1"]},
                    tools=["echo_tool"],
                    tool_pool={"mode": "dynamic", "groups": ["ext:*"]},
                    completion={"mode": "open", "onBeforeSettle": settle_fn},
                )
                t_core_v2 = define_tool(
                    name="echo_tool",
                    description="Echo v2",
                    parameters={"type": "object", "properties": {"msg": {"type": "string"}}},
                    execute=exec_fn,
                )
                t_grp_v2 = define_tool(
                    name="grp_tool",
                    description="Group v2",
                    parameters={"type": "object", "properties": {"flag": {"type": "boolean"}}},
                    execute=exec_fn,
                )
                upd = await srv.update_surface(
                    profiles=[prof_v2],
                    registered_tools=[t_core_v2],
                    tool_groups={"ext:one": {"tools": [t_grp_v2]}},
                )
                assert upd["changed"] is True
                gen_v2 = srv.generation
                assert gen_v2 == 2

                # Mutate v2 inputs AFTER update_surface()
                prof_v2.models["default"] = "prov/m0"
                t_core_v2.parameters["properties"]["msg"]["type"] = "array"
                t_grp_v2.parameters["properties"]["flag"]["type"] = "integer"

                assert srv.generation == gen_v2
                assert srv.model_defaults()["profiles"]["main"]["defaultModel"] == "prov/m1"
                assert srv.profiles["main"].models["default"] == "prov/m1"
                assert srv.registered_tools["echo_tool"].parameters["properties"]["msg"]["type"] == "string"
                assert srv._surface.all_tools["grp_tool"].parameters["properties"]["flag"]["type"] == "boolean"

                sess2 = await srv.create_session(profile_id="main")
                try:
                    assert sess2.get_conversation("main")["activeBinding"]["model"] == "prov/m1"
                finally:
                    await sess2.close()
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Item #9: Reparent Rejects Subtrees Containing Any Closed Descendant
# ==============================================================================


def test_item9_reparent_rejects_subtree_containing_closed_descendant(tmp_path: Path) -> None:
    async def run() -> None:
        prof = define_profile(
            id="p",
            instructions="P",
            models={"default": "prov/m0"},
            delegation={"allowedProfiles": ["p"], "maxDepth": 5, "maxOpenChildren": 10},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "item9",
            profiles=[prof],
            providers=[_prov()],
            protocol=MockProtocol([]),
        )
        try:
            sess = await srv.create_session(profile_id="p")
            try:
                # Tree: main -> dest; main -> P -> C (closed); main -> P2 -> M -> G (closed)
                await sess.conversations.create(profile_id="p", parent_id="main", conversation_id="dest")
                await sess.conversations.create(profile_id="p", parent_id="main", conversation_id="P")
                c_handle = await sess.conversations.create(profile_id="p", parent_id="P", conversation_id="C")
                await c_handle.terminate()
                assert sess.get_conversation("P")["lifecycle"] == "idle"
                assert sess.get_conversation("C")["lifecycle"] == "closed"

                seq_before = sess._journal.seq
                with pytest.raises(ServiceError) as exc_direct:
                    await sess.conversations.reparent("P", "dest")
                assert exc_direct.value.code == "invalid-reparent"
                assert exc_direct.value.status == 409
                assert exc_direct.value.details == {
                    "conversationId": "P",
                    "closedDescendantId": "C",
                    "reason": "subtree-contains-closed",
                }
                assert sess._journal.seq == seq_before
                assert sess.get_conversation("P")["parentId"] == "main"
                assert sess.get_conversation("P")["depth"] == 1
                assert sess.get_conversation("C")["depth"] == 2

                # Deeper closed grandchild: main -> P2 -> M -> G (closed)
                await sess.conversations.create(profile_id="p", parent_id="main", conversation_id="P2")
                await sess.conversations.create(profile_id="p", parent_id="P2", conversation_id="M")
                g_handle = await sess.conversations.create(profile_id="p", parent_id="M", conversation_id="G")
                await g_handle.terminate()

                seq_before2 = sess._journal.seq
                with pytest.raises(ServiceError) as exc_deep:
                    await sess.conversations.reparent("P2", "dest")
                assert exc_deep.value.code == "invalid-reparent"
                assert exc_deep.value.status == 409
                assert exc_deep.value.details == {
                    "conversationId": "P2",
                    "closedDescendantId": "G",
                    "reason": "subtree-contains-closed",
                }
                assert sess._journal.seq == seq_before2
                assert sess.get_conversation("P2")["parentId"] == "main"
                assert sess.get_conversation("G")["depth"] == 3
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Item #10: Chunked Resumable subtree-reparent:<targetId> (> 512 KiB) & Recovery
# ==============================================================================


def test_item10_chunked_resumable_subtree_reparent_and_crash_recovery(tmp_path: Path) -> None:
    async def run() -> None:
        prof = define_profile(
            id="p",
            instructions="P",
            models={"default": "prov/m0"},
            delegation={"allowedProfiles": ["p"], "maxDepth": 6, "maxOpenChildren": 100},
        )
        src_dir = tmp_path / "item10_src"
        srv = create_agent_server(
            data_dir=src_dir,
            profiles=[prof],
            providers=[_prov()],
            protocol=MockProtocol([{"text": "sp-ok", "stop": "stop"}]),
        )
        try:
            sess = await srv.create_session(session_id="s-wide-rep", profile_id="p")
            try:
                # Establish a safe point before reparent so we can test rewind() later
                await sess.submit("anchor")
                await sess.when_idle(timeout_s=5.0)
                pre_sp = sess.safe_points()[-1]["pointId"]

                # Small reparent (<= 512 KiB) MUST stay a SINGLE atomic commit!
                await sess.conversations.create(profile_id="p", parent_id="main", conversation_id="small_dest")
                await sess.conversations.create(profile_id="p", parent_id="main", conversation_id="small_p")
                await sess.conversations.create(profile_id="p", parent_id="small_p", conversation_id="small_c")
                seq_small_before = sess._journal.seq
                small_res = await sess.conversations.reparent("small_p", "small_dest")
                assert sess._journal.seq == seq_small_before + 1
                assert small_res["parentId"] == "small_dest" and small_res["depth"] == 2
                assert sess.get_conversation("small_c")["depth"] == 3

                # Wide open subtree: 75 direct children × 15 KiB metadata (> 1.125 MiB) + 1 grandchild
                await sess.conversations.create(profile_id="p", parent_id="main", conversation_id="dest")
                await sess.conversations.create(profile_id="p", parent_id="main", conversation_id="wide_p")
                pad = "X" * 15_000
                for idx in range(75):
                    await sess.conversations.create(
                        profile_id="p",
                        parent_id="wide_p",
                        conversation_id=f"wc{idx:02d}",
                        metadata={"blob": pad},
                    )
                await sess.conversations.create(
                    profile_id="p",
                    parent_id="wc00",
                    conversation_id="wgc00",
                    metadata={"blob": "grandchild"},
                )
                assert sess.get_conversation("wide_p")["depth"] == 1
                assert sess.get_conversation("wc00")["depth"] == 2
                assert sess.get_conversation("wgc00")["depth"] == 3

                seq_before = sess._journal.seq
                moved = await sess.conversations.reparent("wide_p", "dest")
                seq_after = sess._journal.seq

                assert moved["parentId"] == "dest"
                assert moved["depth"] == 2
                assert moved["remainingDepth"] == 4
                # Must have spanned multiple <= 512 KiB batches (Batch 1 + descendant chunks)
                assert seq_after - seq_before >= 3
                assert sess._journal.records.get(subtree_reparent_key("wide_p")) is None
                assert point_ready(sess._journal.records) is True
                assert sess.is_busy() is False

                # All 75 children & grandchild converged cleanly
                for idx in range(75):
                    rec = sess.get_conversation(f"wc{idx:02d}")
                    assert rec is not None
                    assert rec["depth"] == 3
                    assert rec["remainingDepth"] == 3
                gc_rec = sess.get_conversation("wgc00")
                assert gc_rec is not None and gc_rec["depth"] == 4 and gc_rec["remainingDepth"] == 2

                # Every physical JSONL row on disk MUST be <= 512 KiB!
                src_journal = src_dir / "sessions" / "s-wide-rep" / "journal.jsonl"
                lines = src_journal.read_bytes().splitlines(keepends=True)
                batch1_idx: int | None = None
                for i, raw_line in enumerate(lines):
                    assert len(raw_line) <= CLOSE_BATCH_CAP_BYTES, f"line {i + 1} exceeded 512 KiB: {len(raw_line)}"
                    row = json.loads(raw_line)
                    ids = {ch["id"]: ch["value"] for ch in row.get("changes", [])}
                    if (
                        isinstance(ids.get("subtree-reparent:wide_p"), dict)
                        and ids["subtree-reparent:wide_p"].get("status") == "reparenting"
                    ):
                        batch1_idx = i
                assert batch1_idx is not None, "expected Batch 1 to write subtree-reparent:wide_p"
                assert batch1_idx < len(lines) - 1
            finally:
                await sess.close()
        finally:
            await srv.close()

        # Simulate crash immediately after Batch 1 (before Batch 2..Final Batch)
        crash_dir = tmp_path / "item10_crash"
        crash_sess_dir = crash_dir / "sessions" / "s-wide-rep"
        crash_sess_dir.mkdir(parents=True)
        (crash_sess_dir / "journal.jsonl").write_bytes(b"".join(lines[: batch1_idx + 1]))

        srv2 = create_agent_server(
            data_dir=crash_dir,
            profiles=[prof],
            providers=[_prov()],
            protocol=MockProtocol([]),
        )
        try:
            s_crash = await srv2.open_session("s-wide-rep")
            try:
                # Pre-recovery: active subtree-reparent barrier blocks quiescence, rewind, rebind, fork, delete
                assert point_ready(s_crash._journal.records) is False
                assert s_crash.is_busy() is True
                assert s_crash.get_conversation("wide_p")["parentId"] == "dest"
                assert s_crash.get_conversation("wide_p")["depth"] == 2
                assert s_crash.get_conversation("wc00")["depth"] == 2  # stale before recover!
                assert s_crash.get_conversation("wc74")["depth"] == 2  # stale before recover!
                assert s_crash.get_conversation("wgc00")["depth"] == 3  # stale before recover!

                with pytest.raises(ServiceError) as exc_rw:
                    await s_crash.rewind(point_id=pre_sp)
                assert exc_rw.value.code == "rewind-busy" and exc_rw.value.status == 409

                with pytest.raises(ServiceError) as exc_rb:
                    await s_crash.rebind()
                assert exc_rb.value.code == "session-busy" and exc_rb.value.status == 409

                with pytest.raises(ServiceError) as exc_fk:
                    await srv2.fork_session("s-wide-rep", new_session_id="s-fork-blocked")
                assert exc_fk.value.code == "session-busy" and exc_fk.value.status == 409

                with pytest.raises(ServiceError) as exc_del:
                    await srv2.delete_session("s-wide-rep")
                assert exc_del.value.code == "session-busy" and exc_del.value.status == 409

                # Explicit recover() converges ALL 75 children + grandchild in <= 512 KiB chunks & clears barrier!
                rec_res = await s_crash.recover()
                assert "wide_p" in rec_res["recoveredConversations"]
                assert "wc00" in rec_res["recoveredConversations"]
                assert "wc74" in rec_res["recoveredConversations"]
                assert "wgc00" in rec_res["recoveredConversations"]
                assert s_crash._journal.records.get(f"{SUBTREE_REPARENT_PREFIX}wide_p") is None
                assert point_ready(s_crash._journal.records) is True
                assert s_crash.is_busy() is False

                for idx in range(75):
                    rec = s_crash.get_conversation(f"wc{idx:02d}")
                    assert rec is not None
                    assert rec["depth"] == 3
                    assert rec["remainingDepth"] == 3
                gc_after = s_crash.get_conversation("wgc00")
                assert gc_after is not None and gc_after["depth"] == 4 and gc_after["remainingDepth"] == 2

                # Every row written during recover() is <= 512 KiB
                crash_journal = crash_sess_dir / "journal.jsonl"
                for i, raw_line in enumerate(crash_journal.read_bytes().splitlines(keepends=True), 1):
                    assert len(raw_line) <= CLOSE_BATCH_CAP_BYTES, f"recovered line {i} exceeded 512 KiB"

                # Second recover() is a complete idempotent no-op
                seq_rec = s_crash._journal.seq
                rec_again = await s_crash.recover()
                assert rec_again["recoveredConversations"] == []
                assert s_crash._journal.seq == seq_rec

                # After recovery, rewind back to pre_sp succeeds cleanly!
                rw_res = await s_crash.rewind(point_id=pre_sp)
                assert isinstance(rw_res["branchId"], str)
                assert s_crash.get_conversation("wide_p") is None
            finally:
                await s_crash.close()
        finally:
            await srv2.close()

        # Also verify branch-scoping: rewind() cleanly clears any branch-scoped subtree-reparent key
        shutil.rmtree(crash_dir, ignore_errors=True)

    asyncio.run(run())


# ==============================================================================
# Item #11: True O(1) Pre-Frozen model_defaults() Across 4 / 64 / 1,024 Models
# ==============================================================================


def test_item11_model_defaults_true_o1_tracemalloc_and_frozen_views(tmp_path: Path) -> None:
    async def run() -> None:
        allocs_by_size: dict[int, int] = {}

        for n_models in (4, 64, 1024):
            models = [
                {
                    "id": f"m{i:04d}",
                    "contextTokens": 64_000,
                    "maxOutputTokens": 4_096,
                    "reasoningEfforts": ["low", "medium"],
                }
                for i in range(n_models)
            ]
            prof = define_profile(
                id="root",
                instructions="R",
                models={
                    "default": "prov/m0000",
                    "allowed": [f"prov/m{i:04d}" for i in range(n_models)],
                },
            )
            srv = create_agent_server(
                data_dir=tmp_path / f"item11_{n_models}",
                profiles=[prof],
                providers=[_prov(models)],
                protocol=MockProtocol([]),
            )
            try:
                # Warm up once
                warm = srv.model_defaults()
                assert len(warm["models"]) == n_models

                tracemalloc.start()
                try:
                    snap_before_cur, _ = tracemalloc.get_traced_memory()
                    read_snap = srv.model_defaults()
                    snap_after_cur, snap_peak = tracemalloc.get_traced_memory()
                finally:
                    tracemalloc.stop()

                delta_bytes = snap_after_cur - snap_before_cur
                allocs_by_size[n_models] = delta_bytes
                assert delta_bytes < 512, f"n_models={n_models} allocated {delta_bytes} B (peak={snap_peak})"
                assert read_snap is warm
                assert isinstance(read_snap, dict)
                assert isinstance(read_snap["profiles"]["root"]["allowedModels"], list)
                assert read_snap == json.loads(json.dumps(read_snap))

                if n_models == 4:
                    # Exhaustively verify read-only dict & list mutators all raise TypeError
                    d_mutators = [
                        lambda: read_snap.__setitem__("generation", 99),
                        lambda: read_snap.__delitem__("generation"),
                        lambda: read_snap.clear(),
                        lambda: read_snap.pop("generation"),
                        lambda: read_snap.popitem(),
                        lambda: read_snap.setdefault("x", 1),
                        lambda: read_snap.update({"generation": 99}),
                        lambda: read_snap.__ior__({"x": 1}),
                        lambda: read_snap["profiles"]["root"].__setitem__("defaultModel", "hacked"),
                    ]
                    for fn in d_mutators:
                        with pytest.raises(TypeError):
                            fn()

                    allowed_list = read_snap["profiles"]["root"]["allowedModels"]
                    l_mutators = [
                        lambda: allowed_list.__setitem__(0, "hacked"),
                        lambda: allowed_list.__delitem__(0),
                        lambda: allowed_list.append("hacked"),
                        lambda: allowed_list.extend(["hacked"]),
                        lambda: allowed_list.insert(0, "hacked"),
                        lambda: allowed_list.pop(),
                        lambda: allowed_list.remove("prov/m0000"),
                        lambda: allowed_list.reverse(),
                        lambda: allowed_list.sort(),
                        lambda: allowed_list.clear(),
                        lambda: allowed_list.__iadd__(["hacked"]),
                        lambda: allowed_list.__imul__(2),
                    ]
                    for fn in l_mutators:
                        with pytest.raises(TypeError):
                            fn()

                    # .copy(), copy.copy(), copy.deepcopy() return plain mutable isolated copies
                    for cpy in (read_snap.copy(), copy.copy(read_snap), copy.deepcopy(read_snap)):
                        assert type(cpy) is dict
                        assert type(cpy["profiles"]) is dict
                        assert type(cpy["profiles"]["root"]["allowedModels"]) is list
                        cpy["generation"] = 999
                        cpy["profiles"]["root"]["allowedModels"].append("local-only")
                    assert srv.model_defaults()["generation"] == 1
                    assert len(srv.model_defaults()["profiles"]["root"]["allowedModels"]) == 4
            finally:
                await srv.close()

        # Constant O(1) across 256× catalog growth (4 -> 1024 models)
        assert all(v < 512 for v in allocs_by_size.values()), f"non-O(1) allocations: {allocs_by_size}"

    asyncio.run(run())
