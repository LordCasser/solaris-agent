"""Adversarial test suite for Solaris Agent Python SDK v0.20.0.

Covers all 3 pillars of v0.20.0:
  - Pillar 1: Pre-1.0 Public API Freeze (terminate vs close, post_to_inbox, foreground-default
    resume() & atomic single-lock resume_all(), maxOpenChildren & 409 max-open-children,
    conversation_terminate, unified 5 verbs on ConversationHandle, G1/G2/G3 goldens, ZERO aliases).
  - Pillar 2: Cross-Language Boundary Closures (private _journal/_surface, deep-cloned catalog
    properties, host configure() structured receipt, strict persisted FIFO on idle Joint Preflight,
    per-cid in-flight sideband/probe + compactor in when_idle(), REASONING_EFFORTS root export).
  - Pillar 3: Structural Refactoring & Boundary Decoupling (O(turn delegations) CompletionGate
    index with 0 historical preads, L2 calibration policy decoupling, protocol-aware llm/estimate.py,
    and strict 6-layer AST DAG with 0 upward deps & 0 SCC cycles).
"""

from __future__ import annotations

import ast
import asyncio
import json
from pathlib import Path
import tomllib
from typing import Any

import pytest

import solaris_agent
from solaris_agent import (
    PERSISTENT_RUNTIME_EVENT_KINDS,
    REASONING_EFFORTS,
    RESERVED_TOOL_NAMES,
    RUNTIME_EVENT_KINDS,
    SESSION_SCHEMA_VERSION,
    TRANSIENT_RUNTIME_EVENT_KINDS,
    AgentServer,
    InteractionChannel,
    McpToolSource,
    ServiceError,
    Session,
    SessionInspector,
    SidebandCommit,
    SkillLoader,
    WatchStream,
    create_agent_server,
    define_mcp_tools,
    define_profile,
    define_tool,
    is_reserved_tool_name,
)
from solaris_agent.definitions.tool import COLLABORATION_TOOL_NAMES
from solaris_agent.llm.estimate import estimate_input_tokens
from solaris_agent.records.attempt import attempt_change, request_change
from solaris_agent.records.conversation import (
    conversation_change,
    pending_directive_change,
    subtree_close_change,
)
from solaris_agent.records.delegation import (
    OPEN_DELEGATION_STATUSES,
    build_completed_delegation_outcome,
    build_delegation_record,
    delegation_change,
    load_all_delegations,
    load_delegations_for_delegator_turn,
    load_open_delegations_for_turn,
    load_open_delegations_targeting,
    load_unseen_settled_delegations_for_turn,
    settle_delegation_record,
)
from solaris_agent.runtime.collaboration.settlement import build_turn_terminal_delegation_settlements
from solaris_agent.runtime.collaboration.wait_graph import DependencyWaitGraph
from solaris_agent.runtime.context.selection import resolve_input_token_calibration_ratio
from solaris_agent.storage.journal import Journal
from solaris_agent.storage.journal_index import INDEX_VERSION
from solaris_agent.storage.lock import VolumeLock
from solaris_agent.surface.implementation import compute_session_implementation_hash
from solaris_agent.util.time import now

from .helpers import MockProtocol


def _rich_provider() -> dict[str, Any]:
    return {
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://mock.local/v1",
        "auth": {"scheme": "bearer", "credentialRef": "test-key"},
        "models": [
            {
                "id": "fast",
                "contextTokens": 128_000,
                "maxOutputTokens": 16_384,
                "reasoningEfforts": ["low", "medium", "high"],
            },
            {
                "id": "single-med",
                "contextTokens": 128_000,
                "maxOutputTokens": 8_192,
                "reasoningEfforts": ["medium"],
            },
            {
                "id": "no-effort",
                "contextTokens": 128_000,
                "maxOutputTokens": 4_096,
            },
            {
                "id": "small-out",
                "contextTokens": 64_000,
                "maxOutputTokens": 2_048,
                "reasoningEfforts": ["low", "medium"],
            },
        ],
    }


# ==============================================================================
# 1. Version, Exports, Zero Legacy Aliases, and Tool Namespace Hygiene
# ==============================================================================


def test_v0_20_0_version_exports_zero_legacy_aliases_and_tool_order(tmp_path: Path) -> None:
    assert solaris_agent.__version__ == "0.20.0"
    assert SESSION_SCHEMA_VERSION == 7
    assert INDEX_VERSION == 9

    py_root = Path(__file__).resolve().parents[1]
    pyproject = tomllib.loads((py_root / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["version"] == "0.20.0"
    assert pyproject["project"]["dependencies"] == []
    uv_lock = (py_root / "uv.lock").read_text(encoding="utf-8")
    assert 'name = "solaris-agent"\nversion = "0.20.0"' in uv_lock

    assert REASONING_EFFORTS == ("none", "minimal", "low", "medium", "high", "xhigh", "max")
    assert set(RUNTIME_EVENT_KINDS) == set(PERSISTENT_RUNTIME_EVENT_KINDS) | set(TRANSIENT_RUNTIME_EVENT_KINDS)
    assert SidebandCommit is not None
    assert McpToolSource is not None
    assert callable(define_mcp_tools)

    # Built-in tool rename: conversation_terminate immediately after conversation_cancel
    assert "conversation_terminate" in RESERVED_TOOL_NAMES
    assert "conversation_close" not in RESERVED_TOOL_NAMES
    assert is_reserved_tool_name("conversation_terminate") is True
    assert is_reserved_tool_name("conversation_close") is True  # conversation_* prefix still reserved!
    idx_cancel = COLLABORATION_TOOL_NAMES.index("conversation_cancel")
    assert COLLABORATION_TOOL_NAMES[idx_cancel + 1] == "conversation_terminate"

    # Resource handles retain close()
    for cls in (AgentServer, Session, SessionInspector, SkillLoader, VolumeLock, WatchStream, Journal, InteractionChannel):
        assert hasattr(cls, "close"), f"{cls.__name__} must retain close()"

    async def run() -> None:
        prof = define_profile(
            id="main",
            instructions="hi",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["main"], "maxDepth": 2, "maxOpenChildren": 2},
        )
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[_rich_provider()],
            protocol=MockProtocol([{"text": "ok", "stop": "stop"}]),
        )
        try:
            assert not hasattr(srv, "surface")
            sess = await srv.create_session(profile_id="main")
            try:
                assert not hasattr(sess, "journal")
                assert not hasattr(sess, "records")
                assert not hasattr(sess, "surface")
                assert not hasattr(sess, "core_tools")
                assert not hasattr(sess, "post_event")
                assert hasattr(sess, "post_to_inbox")
                assert hasattr(sess, "resume")
                assert hasattr(sess, "resume_all")

                assert not hasattr(sess.conversations, "close")
                assert hasattr(sess.conversations, "terminate")

                main = sess.conversations.foreground()
                assert not hasattr(main, "close")
                assert not hasattr(main, "post_event")
                assert hasattr(main, "terminate")
                assert hasattr(main, "post_to_inbox")
                # Unified 5 verbs on ConversationHandle
                for verb in ("submit", "steer", "interrupt", "directive", "cancel"):
                    assert callable(getattr(main, verb, None)), f"missing {verb}"
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 2. G1 Golden: Single-Effort fallbackEffort vs Omitted Birth Wire Effort
# ==============================================================================


def test_g1_single_effort_fallback_vs_omitted_birth_wire_effort(tmp_path: Path) -> None:
    async def run() -> None:
        mock = MockProtocol([{"text": "g1-ok", "stop": "stop"}])
        prof = define_profile(
            id="single",
            instructions="G1",
            models={"default": "prov/single-med"},
        )
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[_rich_provider()],
            protocol=mock,
        )
        try:
            md = srv.model_defaults()
            assert md["profiles"]["single"]["fallbackEffort"] == "medium"

            sess = await srv.create_session(profile_id="single")
            try:
                ab = sess.conversations.foreground().record()["activeBinding"]
                assert ab["model"] == "prov/single-med"
                assert "effort" not in ab

                await sess.submit("hello g1")
                await sess.when_idle(timeout_s=5.0)
                assert len(mock.requests) == 1
                assert "reasoningEffort" not in mock.requests[0]["payload"]
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 3. G2 Golden: Foreground-Default resume() & Single-Lock Atomic resume_all()
# ==============================================================================


def test_g2_resume_foreground_default_and_atomic_resume_all(tmp_path: Path) -> None:
    async def run() -> None:
        e1_started = asyncio.Event()
        e1_release = asyncio.Event()
        e2_step = {"n": 0}

        async def slow_tool_exec(_args: Any, _ctx: Any) -> dict[str, Any]:
            e1_started.set()
            await e1_release.wait()
            return {"ok": True}

        t_slow = define_tool(
            name="slow_t",
            description="Slow tool",
            parameters={"type": "object"},
            execute=slow_tool_exec,
        )
        t_fast = define_tool(
            name="fast_t",
            description="Fast tool",
            parameters={"type": "object"},
            execute=lambda _a, _c: {"ok": True},
        )

        def script(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            sys_txt = str(msgs[0].get("content", ""))
            has_tool = any(m.get("role") == "tool" for m in msgs)
            if "ROLE_E1" in sys_txt:
                if not has_tool:
                    return {
                        "stop": "tools",
                        "toolCalls": [{"id": "c_e1", "name": "slow_t", "arguments": "{}"}],
                        "usage": {"input": 50, "output": 10},
                    }
                return {"text": "e1-resumed-done", "stop": "stop", "usage": {"input": 40, "output": 10}}
            if "ROLE_E2" in sys_txt:
                e2_step["n"] += 1
                if e2_step["n"] == 1:
                    return {
                        "stop": "tools",
                        "toolCalls": [{"id": "c_e2", "name": "fast_t", "arguments": "{}"}],
                        "usage": {"input": 800, "output": 200},
                    }
                return {"text": "e2-resumed-done", "stop": "stop", "usage": {"input": 50, "output": 10}}
            return {"text": "main-done", "stop": "stop", "usage": {"input": 20, "output": 5}}

        p_root = define_profile(
            id="root",
            instructions="ROLE_ROOT",
            models={"default": "prov/fast"},
            tools=["slow_t", "fast_t"],
            delegation={"allowedProfiles": ["e1", "e2"], "maxDepth": 2, "maxOpenChildren": 4},
        )
        p_e1 = define_profile(
            id="e1",
            instructions="ROLE_E1",
            models={"default": "prov/fast"},
            tools=["slow_t"],
        )
        p_e2 = define_profile(
            id="e2",
            instructions="ROLE_E2",
            models={"default": "prov/fast"},
            tools=["fast_t"],
            limits={"maxSessionTokens": 500},
        )

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_root, p_e1, p_e2],
            providers=[_rich_provider()],
            registered_tools=[t_slow, t_fast],
            protocol=MockProtocol(script),
        )
        try:
            sess = await srv.create_session(profile_id="root")
            try:
                e1 = await sess.conversations.create(profile_id="e1", parent_id="main", conversation_id="E1")
                e2 = await sess.conversations.create(profile_id="e2", parent_id="main", conversation_id="E2")

                # Pause E1 via interrupt (user_interrupt)
                await e1.submit("run e1")
                await asyncio.wait_for(e1_started.wait(), timeout=3.0)
                await e1.interrupt()
                e1_release.set()
                await e1.when_idle(timeout_s=5.0)
                assert e1.record()["lifecycle"] == "paused"
                assert e1.record()["pauseReason"] == "user_interrupt"

                # Pause E2 via maxSessionTokens=500 quota exhaustion (quota_paused)
                await e2.submit("run e2")
                await e2.when_idle(timeout_s=5.0)
                assert e2.record()["lifecycle"] == "paused"
                assert e2.record()["pauseReason"] == "quota_paused"
                assert sess.conversations.foreground().record()["lifecycle"] == "idle"

                # 1. No-arg session.resume() targets foreground main -> 409 not-paused; E1 & E2 remain paused!
                seq_before = sess._journal.seq
                with pytest.raises(ServiceError) as exc_np:
                    await sess.resume()
                assert exc_np.value.code == "not-paused" and exc_np.value.status == 409
                assert e1.record()["lifecycle"] == "paused"
                assert e2.record()["lifecycle"] == "paused"
                assert sess._journal.seq == seq_before

                # 2. session.resume_all() MUST fail ATOMICALLY with 429 session-token-quota-reached:
                #    ZERO half-resumed state (neither E1 nor E2 transitions to active!)
                with pytest.raises(ServiceError) as exc_q:
                    await sess.resume_all()
                assert exc_q.value.code == "session-token-quota-reached" and exc_q.value.status == 429
                assert e1.record()["lifecycle"] == "paused"
                assert e2.record()["lifecycle"] == "paused"
                assert sess._journal.seq == seq_before

                # 3. Raise maxSessionTokens -> positional session.resume(E1.id) resumes ONLY E1!
                await sess.update_limits({"maxSessionTokens": 100_000})
                r_e1 = await sess.resume(e1.id)
                assert r_e1["conversationId"] == "E1"
                assert r_e1["status"] == "resumed"
                assert isinstance(r_e1["turnId"], str) and r_e1["turnId"]
                await e1.when_idle(timeout_s=5.0)
                assert e1.record()["lifecycle"] == "idle"
                assert e1.turns()[-1]["output"] == "e1-resumed-done"
                assert e2.record()["lifecycle"] == "paused"  # E2 untouched!

                # Also seed an idle conversation with a queued followUp to test "draining" + ASCII ordering
                e3 = await sess.conversations.create(profile_id="e1", parent_id="main", conversation_id="E3")
                sess.commit_changes([
                    pending_directive_change({
                        "conversationId": "E3",
                        "requestId": "pd_e3",
                        "control": "followUp",
                        "behaviors": [{"type": "model", "model": "prov/fast"}],
                        "options": {"cancelRunningTools": False, "cascadeChildren": True},
                        "hasMessage": False,
                        "status": "queued",
                        "sequence": 1,
                        "createdAt": now(),
                    })
                ])

                # 4. session.resume_all() resumes E2 and drains E3 in deterministic ASCII order!
                res_all = await sess.resume_all()
                assert [r["conversationId"] for r in res_all] == ["E2", "E3"]
                assert res_all[0]["status"] == "resumed" and isinstance(res_all[0]["turnId"], str)
                assert res_all[1] == {"conversationId": "E3", "status": "draining"}
                await sess.when_idle(timeout_s=5.0)
                assert e2.record()["lifecycle"] == "idle"
                assert e2.turns()[-1]["output"] == "e2-resumed-done"

                # 5. Subsequent resume_all() with 0 targets returns []
                assert await sess.resume_all() == []

                # 6. Incompatible session with 0 targets MUST STILL raise 409 implementation-incompatible!
                from solaris_agent.records import binding as binding_rec

                sess.commit_changes([
                    {"id": binding_rec.BINDING_KEY, "value": binding_rec.record("0" * 64, now())}
                ])
                with pytest.raises(ServiceError) as exc_inc:
                    await sess.resume_all()
                assert exc_inc.value.code == "implementation-incompatible" and exc_inc.value.status == 409
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 4. G3 Golden: cancel() vs terminate(), maxOpenChildren, 409 max-open-children,
#    v7 implementationHash compat, conversation_terminate & Layer 4a prompt
# ==============================================================================


def test_g3_cancel_vs_terminate_max_open_children_and_v7_hash_compat(tmp_path: Path) -> None:
    # Profile delegation validation: accept camel & snake, reject mixed and removed maxActiveChildren
    p_camel = define_profile(
        id="p1",
        instructions="P",
        models={"default": "prov/fast"},
        delegation={"allowedProfiles": ["w"], "maxDepth": 2, "maxOpenChildren": 3},
    )
    p_snake = define_profile(
        id="p1",
        instructions="P",
        models={"default": "prov/fast"},
        delegation={"allowed_profiles": ["w"], "max_depth": 2, "max_open_children": 3},
    )
    assert p_camel.delegation["maxOpenChildren"] == 3
    assert p_snake.delegation["maxOpenChildren"] == 3

    for bad_deleg in (
        {"allowedProfiles": ["w"], "maxDepth": 1, "maxActiveChildren": 2},
        {"allowedProfiles": ["w"], "maxDepth": 1, "max_active_children": 2},
        {"allowedProfiles": ["w"], "maxDepth": 1, "maxOpenChildren": 2, "max_open_children": 2},
    ):
        with pytest.raises(ServiceError) as exc_bad:
            define_profile(id="bad", instructions="B", models={"default": "prov/fast"}, delegation=bad_deleg)
        assert exc_bad.value.code == "invalid-profile" and exc_bad.value.status == 400

    # v7 implementationHash compatibility: internal descriptor retains v7 key "maxActiveChildren"
    # so existing v0.19.0 volumes compute the exact same boundHash!
    prov = _rich_provider()
    h_camel = compute_session_implementation_hash(
        root_profile_id="p1",
        profiles={"p1": p_camel},
        providers={"prov": prov},
        registered_tools={},
        extra_profile_ids=["p1"],
        active_models=["prov/fast"],
    )
    h_snake = compute_session_implementation_hash(
        root_profile_id="p1",
        profiles={"p1": p_snake},
        providers={"prov": prov},
        registered_tools={},
        extra_profile_ids=["p1"],
        active_models=["prov/fast"],
    )
    assert h_camel == h_snake

    async def run() -> None:
        prompts_seen: list[str] = []
        spawn_err_receipts: list[dict[str, Any]] = []
        term_receipts: list[dict[str, Any]] = []

        def script(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            prompts_seen.append(str(msgs[0].get("content", "")))
            last = msgs[-1]
            if last.get("role") == "tool":
                parsed = json.loads(last["content"])
                tcid = last.get("callId") or last.get("toolCallId")
                if tcid == "sp_ov":
                    spawn_err_receipts.append(parsed)
                elif tcid == "trm_1":
                    term_receipts.append(parsed)
                return {"text": "handled-tool", "stop": "stop"}
            txt = str(last.get("content", ""))
            if txt == "try-spawn-overflow":
                return {
                    "stop": "tools",
                    "toolCalls": [
                        {
                            "id": "sp_ov",
                            "name": "conversation_spawn",
                            "arguments": json.dumps({"profileId": "w", "conversationId": "w_over"}),
                        }
                    ],
                }
            if txt == "model-terminate-c2":
                return {
                    "stop": "tools",
                    "toolCalls": [
                        {
                            "id": "trm_1",
                            "name": "conversation_terminate",
                            "arguments": json.dumps({"targetId": "c2"}),
                        }
                    ],
                }
            return {"text": f"reply:{txt}", "stop": "stop"}

        p_root = define_profile(
            id="root",
            instructions="ROOT",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["w"], "maxDepth": 2, "maxOpenChildren": 1},
        )
        p_w = define_profile(
            id="w",
            instructions="W",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["w"], "maxDepth": 1, "maxOpenChildren": 1},
        )
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_root, p_w],
            providers=[prov],
            protocol=MockProtocol(script),
        )
        try:
            sess = await srv.create_session(profile_id="root")
            try:
                c1 = await sess.conversations.create(profile_id="w", parent_id="main", conversation_id="c1")
                # cancel() keeps persistent c1 open and reusable
                await c1.cancel()
                assert c1.record()["lifecycle"] == "idle"
                await c1.submit("after-cancel")
                await c1.when_idle(timeout_s=5.0)
                assert c1.turns()[-1]["output"] == "reply:after-cancel"

                # Slot is still occupied -> create raises 409 max-open-children with {parentId, limit}
                with pytest.raises(ServiceError) as exc_cr:
                    await sess.conversations.create(profile_id="w", parent_id="main", conversation_id="c2")
                assert exc_cr.value.code == "max-open-children"
                assert exc_cr.value.status == 409
                assert exc_cr.value.details == {"parentId": "main", "limit": 1}

                # Reparent onto full parent ALSO includes "limit" in 409 max-open-children details!
                gc = await sess.conversations.create(profile_id="w", parent_id="c1", conversation_id="gc")
                with pytest.raises(ServiceError) as exc_rep:
                    await sess.conversations.reparent("gc", "main")
                assert exc_rep.value.code == "max-open-children"
                assert exc_rep.value.status == 409
                assert exc_rep.value.details == {"parentId": "main", "limit": 1}
                await gc.terminate()

                # Model-initiated conversation_spawn overflow returns max-open-children citing conversation_terminate
                await sess.submit("try-spawn-overflow")
                await sess.when_idle(timeout_s=5.0)
                assert len(spawn_err_receipts) == 1
                err_obj = spawn_err_receipts[0]["error"]
                assert err_obj["code"] == "max-open-children"
                assert err_obj["details"] == {"parentId": "main", "limit": 1}
                assert "conversation_terminate" in err_obj["message"]
                assert "conversation_close" not in err_obj["message"]

                # Layer 4a system prompt cites conversation_terminate and NEVER conversation_close
                root_sys = next(p for p in prompts_seen if "ROOT" in p)
                assert "conversation_terminate" in root_sys
                assert "conversation_close" not in root_sys

                # terminate() frees slot & permanently rejects submit() with 409 conversation-closed
                closed_c1 = await c1.terminate()
                assert closed_c1["lifecycle"] == "closed"
                assert isinstance(closed_c1.get("closedAt"), str) and closed_c1["closedAt"]
                with pytest.raises(ServiceError) as exc_sub:
                    await c1.submit("cannot-run")
                assert exc_sub.value.code == "conversation-closed" and exc_sub.value.status == 409

                # Slot freed -> create c2 succeeds, then model calls conversation_terminate(targetId="c2")
                c2 = await sess.conversations.create(profile_id="w", parent_id="main", conversation_id="c2")
                await sess.submit("model-terminate-c2")
                await sess.when_idle(timeout_s=5.0)
                assert c2.record()["lifecycle"] == "closed"
                assert len(term_receipts) == 1
                assert term_receipts[0]["conversationId"] == "c2"
                assert term_receipts[0]["lifecycle"] == "closed"
                assert term_receipts[0]["closedSubtreeCount"] == 1
                assert term_receipts[0]["alreadyClosed"] is False
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 5. Host configure() Receipt & Strict Persisted FIFO on idle Joint Preflight
# ==============================================================================


def test_host_configure_receipt_and_idle_strict_fifo_preflight(tmp_path: Path) -> None:
    async def run() -> None:
        prov = _rich_provider()
        p_no_max = define_profile(
            id="nomax",
            instructions="NO_MAX",
            models={
                "default": "prov/fast",
                "allowed": ["prov/fast", "prov/no-effort", "prov/small-out"],
            },
        )
        p_with_max = define_profile(
            id="withmax",
            instructions="WITH_MAX",
            models={
                "default": "prov/fast",
                "allowed": ["prov/fast", "prov/small-out"],
                "maxOutputTokens": 12_000,
            },
        )
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_no_max, p_with_max],
            providers=[prov],
            protocol=MockProtocol([{"text": "ok", "stop": "stop"}]),
        )
        try:
            sess = await srv.create_session(profile_id="nomax")
            try:
                main = sess.conversations.foreground()
                # Clear effort & maxOutputTokens on profile without maxOutputTokens -> both omitted from receipt!
                r1 = await main.configure(model="prov/fast", effort="high", max_output_tokens=4_096)
                assert r1["applied"] == "immediate"
                assert r1["model"] == "prov/fast"
                assert r1["effort"] == "high"
                assert r1["maxOutputTokens"] == 4_096
                assert r1["conversation"]["conversationId"] == "main"

                r2 = await main.configure(effort=None, max_output_tokens=None)
                assert r2["applied"] == "immediate"
                assert r2["model"] == "prov/fast"
                assert "effort" not in r2
                assert "maxOutputTokens" not in r2

                # Profile with maxOutputTokens=12_000 on prov/small-out (cap 2_048): clearing returns clamped 2_048
                c_max = await sess.conversations.create(profile_id="withmax", conversation_id="c_max")
                r3 = await c_max.configure(model="prov/small-out", max_output_tokens=None)
                assert r3["applied"] == "immediate"
                assert r3["model"] == "prov/small-out"
                assert r3["maxOutputTokens"] == 2_048

                # Strict persisted FIFO on idle Joint Preflight:
                # Queue [seq=1: followUp(model=prov/no-effort), seq=2: steer(model=prov/fast)]
                # Pure FIFO final model is prov/fast -> incoming followUp(effort="high") MUST SUCCEED!
                c_fifo1 = await sess.conversations.create(profile_id="nomax", conversation_id="c_fifo1")
                sess.commit_changes([
                    pending_directive_change({
                        "conversationId": "c_fifo1",
                        "requestId": "q1",
                        "control": "followUp",
                        "behaviors": [{"type": "model", "model": "prov/no-effort"}],
                        "options": {"cancelRunningTools": False, "cascadeChildren": True},
                        "hasMessage": False,
                        "status": "queued",
                        "sequence": 1,
                        "createdAt": now(),
                    }),
                    pending_directive_change({
                        "conversationId": "c_fifo1",
                        "requestId": "q2",
                        "control": "steer",
                        "behaviors": [{"type": "model", "model": "prov/fast"}],
                        "options": {"cancelRunningTools": False, "cascadeChildren": True},
                        "hasMessage": False,
                        "status": "queued",
                        "sequence": 2,
                        "createdAt": now(),
                    }),
                ])
                res_ok = await c_fifo1.directive("followUp", [{"type": "effort", "effort": "high"}])
                assert res_ok["control"] == "followUp"
                await c_fifo1.when_idle(timeout_s=5.0)
                assert c_fifo1.record()["activeBinding"]["model"] == "prov/fast"
                assert c_fifo1.record()["activeBinding"]["effort"] == "high"

                # Reverse FIFO order: [seq=1: steer(model=prov/fast), seq=2: followUp(model=prov/no-effort)]
                # Pure FIFO final model is prov/no-effort -> incoming followUp(effort="high") MUST FAIL 400!
                c_fifo2 = await sess.conversations.create(profile_id="nomax", conversation_id="c_fifo2")
                sess.commit_changes([
                    pending_directive_change({
                        "conversationId": "c_fifo2",
                        "requestId": "r1",
                        "control": "steer",
                        "behaviors": [{"type": "model", "model": "prov/fast"}],
                        "options": {"cancelRunningTools": False, "cascadeChildren": True},
                        "hasMessage": False,
                        "status": "queued",
                        "sequence": 1,
                        "createdAt": now(),
                    }),
                    pending_directive_change({
                        "conversationId": "c_fifo2",
                        "requestId": "r2",
                        "control": "followUp",
                        "behaviors": [{"type": "model", "model": "prov/no-effort"}],
                        "options": {"cancelRunningTools": False, "cascadeChildren": True},
                        "hasMessage": False,
                        "status": "queued",
                        "sequence": 2,
                        "createdAt": now(),
                    }),
                ])
                with pytest.raises(ServiceError) as exc_eff:
                    await c_fifo2.directive("followUp", [{"type": "effort", "effort": "high"}])
                assert exc_eff.value.code == "effort-not-allowed" and exc_eff.value.status == 400
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 6. Per-cid in-flight sideband/probe + compactor in when_idle(), sibling
#    isolation, and non-hanging crashed subtree-close:*
# ==============================================================================


def test_when_idle_tracks_sideband_probe_and_compactor_with_sibling_isolation(tmp_path: Path) -> None:
    async def run() -> None:
        probe_entered = asyncio.Event()
        probe_release = asyncio.Event()
        sibling_entered = asyncio.Event()
        sibling_release = asyncio.Event()

        class GatedProtocol:
            async def stream(self, req: dict[str, Any]):
                msgs = req["payload"]["messages"]
                if any("inspect A" in str(m.get("content", "")) for m in msgs):
                    probe_entered.set()
                    await probe_release.wait()
                    yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "probe-ok"}
                    yield {"type": "usage", "usage": {"input": 10, "output": 5}, "finalFields": ["input", "output"]}
                    yield {
                        "type": "result",
                        "text": "probe-ok",
                        "blocks": [{"type": "text", "text": "probe-ok"}],
                        "stop": "stop",
                        "usage": {"input": 10, "output": 5},
                    }
                    return
                if any("BUSY_SIBLING" in str(m.get("content", "")) for m in msgs):
                    sibling_entered.set()
                    await sibling_release.wait()
                    yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "sibling-done"}
                    yield {"type": "usage", "usage": {"input": 10, "output": 5}, "finalFields": ["input", "output"]}
                    yield {
                        "type": "result",
                        "text": "sibling-done",
                        "blocks": [{"type": "text", "text": "sibling-done"}],
                        "stop": "stop",
                        "usage": {"input": 10, "output": 5},
                    }
                    return
                yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "seed-ok"}
                yield {"type": "usage", "usage": {"input": 10, "output": 5}, "finalFields": ["input", "output"]}
                yield {
                    "type": "result",
                    "text": "seed-ok",
                    "blocks": [{"type": "text", "text": "seed-ok"}],
                    "stop": "stop",
                    "usage": {"input": 10, "output": 5},
                }

        prof = define_profile(
            id="main",
            instructions="IDLE_TEST",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["main"], "maxDepth": 2, "maxOpenChildren": 4},
        )
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[_rich_provider()],
            protocol=GatedProtocol(),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            try:
                conv_a = await sess.conversations.create(profile_id="main", parent_id="main", conversation_id="A")
                conv_b = await sess.conversations.create(profile_id="main", parent_id="main", conversation_id="B")
                await conv_a.submit("seed A")
                await conv_a.when_idle(timeout_s=5.0)

                # Start busy turn on B AND in-flight probe on A
                await conv_b.submit("BUSY_SIBLING")
                await asyncio.wait_for(sibling_entered.wait(), timeout=3.0)

                probe_task = asyncio.create_task(conv_a.probe(prompt="inspect A"))
                await asyncio.wait_for(probe_entered.wait(), timeout=3.0)

                # Both A.when_idle() and session.when_idle() MUST wait for A's in-flight probe
                a_idle_t = asyncio.create_task(conv_a.when_idle(timeout_s=5.0))
                s_idle_t = asyncio.create_task(sess.when_idle(timeout_s=5.0))
                await asyncio.sleep(0.05)
                assert not a_idle_t.done(), "conv_a.when_idle() must wait on in-flight probe"
                assert not s_idle_t.done(), "session.when_idle() must wait on in-flight probe"

                # Release A's probe while B is STILL busy -> A.when_idle() finishes immediately; session.when_idle() still waits for B!
                probe_release.set()
                probe_res = await asyncio.wait_for(probe_task, timeout=3.0)
                assert probe_res["text"] == "probe-ok"
                await asyncio.wait_for(a_idle_t, timeout=3.0)
                await asyncio.sleep(0.03)
                assert not s_idle_t.done(), "session.when_idle() must still wait for busy sibling B"

                # Release B -> session.when_idle() completes
                sibling_release.set()
                await asyncio.wait_for(s_idle_t, timeout=3.0)

                # Verify session.when_idle() ALSO waits on an active compactor task on A (while B.when_idle() is NOT blocked)
                from solaris_agent.runtime.execution.compaction import _InFlightCompaction

                comp_release = asyncio.Event()
                comp_task = asyncio.create_task(comp_release.wait())
                sess.compactor._in_flight["A"] = _InFlightCompaction(task=comp_task, trigger="background")
                try:
                    a_comp_idle = asyncio.create_task(conv_a.when_idle(timeout_s=5.0))
                    s_comp_idle = asyncio.create_task(sess.when_idle(timeout_s=5.0))
                    await asyncio.sleep(0.04)
                    assert not a_comp_idle.done(), "conv_a.when_idle() must wait on compactor(A)"
                    assert not s_comp_idle.done(), "session.when_idle() must wait on compactor(A)"
                    await asyncio.wait_for(conv_b.when_idle(timeout_s=1.0), timeout=2.0)
                    comp_release.set()
                    await comp_task
                    sess.compactor._in_flight.pop("A", None)
                    sess.notify_state_change()
                    await asyncio.wait_for(a_comp_idle, timeout=3.0)
                    await asyncio.wait_for(s_comp_idle, timeout=3.0)
                finally:
                    sess.compactor._in_flight.pop("A", None)
                    comp_release.set()
                    if not comp_task.done():
                        comp_task.cancel()
                        await asyncio.gather(comp_task, return_exceptions=True)

                # Unrecovered durable subtree-close:* on disk (zero in-memory closing barrier) MUST NOT hang when_idle!
                conv_c = await sess.conversations.create(profile_id="main", parent_id="main", conversation_id="C")
                sess.commit_changes([subtree_close_change("C", started_at=now())])
                assert sess.is_closing("C") is True
                await asyncio.wait_for(conv_c.when_idle(timeout_s=1.0), timeout=2.0)
                await asyncio.wait_for(sess.when_idle(timeout_s=1.0), timeout=2.0)
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 7. Catalog Property Mutation Isolation (preserving callable references)
# ==============================================================================


def test_catalog_properties_mutation_isolated_and_preserve_callables(tmp_path: Path) -> None:
    async def run() -> None:
        def my_exec(args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            return {"echo": args}

        tool = define_tool(
            name="echo_t",
            description="Echo",
            parameters={"type": "object", "properties": {"x": {"type": "string"}}},
            execute=my_exec,
        )
        prof = define_profile(
            id="main",
            instructions="BASE",
            models={"default": "prov/fast"},
            tools=["echo_t"],
            limits={"maxTurnSteps": 10},
        )
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[_rich_provider()],
            registered_tools=[tool],
            skills=[
                {
                    "id": "ops/runbook",
                    "name": "Runbook",
                    "description": "Ops guide",
                    "body": "Follow steps.",
                }
            ],
            protocol=MockProtocol([{"text": "ok", "stop": "stop"}]),
        )
        try:
            # Mutate every public catalog property on server
            provs = srv.providers
            provs["prov"]["models"].clear()
            provs["injected"] = {}
            assert len(srv.providers["prov"]["models"]) == 4
            assert "injected" not in srv.providers

            profs = srv.profiles
            profs["main"].limits["maxTurnSteps"] = 999
            profs.clear()
            assert srv.profiles["main"].limits["maxTurnSteps"] == 10

            tools_copy = srv.registered_tools
            assert tools_copy["echo_t"].execute is my_exec
            tools_copy["echo_t"].parameters["properties"]["x"]["type"] = "number"
            tools_copy.clear()
            assert srv.registered_tools["echo_t"].parameters["properties"]["x"]["type"] == "string"

            skills_copy = srv.skills
            skills_copy.clear()
            assert "ops/runbook" in srv.skills

            # Same isolation on open Session
            sess = await srv.create_session(profile_id="main")
            try:
                s_provs = sess.providers
                s_provs["prov"]["models"].clear()
                assert len(sess.providers["prov"]["models"]) == 4

                s_profs = sess.profiles
                s_profs["main"].limits["maxTurnSteps"] = 1
                assert sess.profiles["main"].limits["maxTurnSteps"] == 10

                s_tools = sess.registered_tools
                assert s_tools["echo_t"].execute is my_exec
                s_tools.clear()
                assert "echo_t" in sess.registered_tools
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 8. Protocol-Aware estimate_input_tokens (Chat / Responses / Anthropic)
# ==============================================================================


def test_protocol_aware_estimate_input_tokens() -> None:
    base_payload = {
        "model": "m1",
        "messages": [
            {"role": "system", "content": "Be helpful."},
            {"role": "user", "content": "Solve this."},
            {
                "role": "assistant",
                "content": "Done.",
                "model": "prov/m1",
                "blocks": [
                    {
                        "type": "reasoning",
                        "reasoningFormat": "content",
                        "text": "thought",
                        "reasoningSummary": "S" * 4_000,
                    },
                    {"type": "text", "text": "Done."},
                ],
            },
            {"role": "user", "content": "Next question?"},
        ],
        "activeModelKey": "prov/m1",
    }
    est_chat = estimate_input_tokens(base_payload, provider_type="chat-completions")
    est_resp = estimate_input_tokens(base_payload, provider_type="openai-responses")
    est_anth = estimate_input_tokens(base_payload, provider_type="anthropic-messages")
    # OpenAI Responses encodes reasoningSummary items on wire -> strictly larger than Chat Completions
    assert est_resp > est_chat + 500
    assert est_anth > 0

    # Live base64 image parts are stripped uniformly before wire serialization (no base64 inflation)
    img_payload = {
        "model": "m1",
        "messages": [
            {
                "role": "user",
                "content": "see image",
                "parts": [
                    {"type": "text", "text": "see image"},
                    {
                        "type": "image",
                        "mediaType": "image/png",
                        "data": "A" * 40_000,
                        "width": 512,
                        "height": 512,
                    },
                ],
            }
        ],
    }
    for ptype in ("chat-completions", "openai-responses", "anthropic-messages"):
        est = estimate_input_tokens(img_payload, provider_type=ptype)
        # Base64 string is 40_000 bytes (~10_000 tokens if NOT stripped); stripped + 1 tile << 2_000
        assert 200 < est < 2_000, f"image base64 leaked into {ptype} estimate: {est}"


# ==============================================================================
# 9. O(turn delegations) CompletionGate Zero Historical Pread & L2 Calibration
# ==============================================================================


def test_o_turn_delegations_zero_historical_pread_and_l2_calibration_decoupling(tmp_path: Path) -> None:
    jpath = tmp_path / "journal.jsonl"
    idx_dir = tmp_path / "index"
    j = Journal(jpath, session_id="s-perf", index_dir=idx_dir)
    stamp = now()
    try:
        j.append([
            {
                "id": "session:meta",
                "value": {
                    "schemaVersion": SESSION_SCHEMA_VERSION,
                    "sessionId": "s-perf",
                    "rootProfileId": "root",
                    "rootConversationId": "main",
                    "foregroundConversationId": "main",
                    "createdAt": stamp,
                    "updatedAt": stamp,
                },
            },
            conversation_change({
                "conversationId": "main",
                "parentId": None,
                "depth": 0,
                "remainingDepth": 2,
                "profileKey": "root",
                "retention": "persistent",
                "lifecycle": "idle",
                "activeBranchId": "b1",
                "toolPool": {"mode": "allowlist", "allowedTools": []},
                "activeBinding": {"model": "prov/fast"},
                "stagedEvents": [],
                "messageCount": 0,
                "createdAt": stamp,
                "updatedAt": stamp,
            }),
        ])
        # Seed 120 historical settled delegations across past turns!
        for i in range(120):
            drec = build_delegation_record(
                delegation_ref=f"del_hist_{i:03d}",
                kind="delegate",
                delegator_conversation_id="main",
                delegator_turn_id=f"turn_old_{i:03d}",
                target_conversation_id=f"child_{i:03d}",
                target_turn_id=f"t_child_{i:03d}",
                status="running",
                created_at=stamp,
            )
            settled = settle_delegation_record(
                drec,
                status="completed",
                outcome=build_completed_delegation_outcome(output="ok", is_structured_submit=False),
                settled_at=stamp,
            )
            settled["deliveredToDelegator"] = True
            j.append([delegation_change(settled)])

        # Seed 1 open delegation on current turn_cur
        cur_del = build_delegation_record(
            delegation_ref="del_cur_1",
            kind="delegate",
            delegator_conversation_id="main",
            delegator_turn_id="turn_cur",
            target_conversation_id="child_cur",
            target_turn_id="t_child_cur",
            status="running",
            created_at=stamp,
        )
        j.append([delegation_change(cur_del)])

        # Calibration policy separation: record small raw_est (< 4_096) finalized turn attempt!
        j.append([
            request_change({
                "requestRef": "req_small",
                "conversationId": "main",
                "turnId": "turn_cur",
                "purpose": "turn",
                "model": "prov/fast",
                "modelBindingHash": "bh_fast",
                "estimatedInputTokens": 500,
                "createdAt": stamp,
            }),
            attempt_change({
                "requestRef": "req_small",
                "number": 1,
                "conversationId": "main",
                "turnId": "turn_cur",
                "purpose": "turn",
                "model": "prov/fast",
                "status": "succeeded",
                "usage": {"input": 900, "output": 50},
                "finalFields": ["input", "output"],
                "createdAt": stamp,
                "finishedAt": stamp,
            }),
        ])
        # L2 records the raw sample even when raw_est < 4_096!
        cal_inc = j.secondary_meta.active_calibration_slot.get("main")
        assert cal_inc is not None
        assert cal_inc["rawEst"] == 500 and cal_inc["actualInput"] == 900
        # L4 policy rejects raw_est < 4_096 and returns neutral 1.0!
        assert resolve_input_token_calibration_ratio(j, "main", "prov/fast", "bh_fast", None) == 1.0
        j.request_forced_publication()
    finally:
        j.close()

    # Warm reopen and verify ZERO historical delegation preads on current turn queries!
    warm = Journal(jpath, session_id="s-perf", index_dir=idx_dir)
    try:
        assert warm.fast is not None
        # Warm rebuild preserves L2 raw_est < 4_096 sample too!
        cal_warm = warm.secondary_meta.active_calibration_slot.get("main")
        assert cal_warm is not None
        assert cal_warm["rawEst"] == 500 and cal_warm["actualInput"] == 900

        warm._prefix_pread_count = 0
        # 0-delegation turn -> ZERO preads!
        assert load_delegations_for_delegator_turn(warm.records, "main", "turn_empty") == []
        assert load_open_delegations_for_turn(warm.records, "main", "turn_empty") == []
        assert load_unseen_settled_delegations_for_turn(warm.records, "main", "turn_empty") == []
        assert warm._prefix_pread_count == 0

        # Current turn with 1 open delegation -> <= 1 pread (NEVER scanning 120 historical rows)!
        open_dels = load_open_delegations_for_turn(warm.records, "main", "turn_cur")
        assert [d["delegationRef"] for d in open_dels] == ["del_cur_1"]
        assert load_unseen_settled_delegations_for_turn(warm.records, "main", "turn_cur") == []
        assert warm._prefix_pread_count <= 1

        # Meta pre-filter on load_all_delegations / wait_graph / settlement -> 0 historical settled preads!
        warm._prefix_pread_count = 0
        wg = DependencyWaitGraph()
        wg.rebuild_delegation_edges(warm.records)
        wg.restore_delegation_edges_for_turn(warm.records, "main", "turn_cur")
        assert load_open_delegations_targeting(warm.records, "child_none") == []
        assert warm._prefix_pread_count <= 1  # only conversation:main lookup at most, 0 historical delegations

        warm._prefix_pread_count = 0
        all_open = load_all_delegations(warm.records, statuses=OPEN_DELEGATION_STATUSES)
        assert [d["delegationRef"] for d in all_open] == ["del_cur_1"]
        assert load_all_delegations(warm.records, statuses=frozenset({"queued"})) == []
        chs, rm_refs = build_turn_terminal_delegation_settlements(
            warm.records,
            target_cid="child_cur",
            target_turn_id="t_child_cur",
            status="completed",
            outcome=build_completed_delegation_outcome(output="ok", is_structured_submit=False),
            stamp=stamp,
        )
        assert len(chs) == 1 and rm_refs == ["del_cur_1"]
        assert warm._prefix_pread_count <= 1  # del_cur_1 cached after first read, 0 of 120 historical rows touched
    finally:
        warm.close()


# ==============================================================================
# 10. Strict 6-Layer AST Acyclic DAG & Architectural Boundary Guards
# ==============================================================================


def test_strict_6_layer_ast_dag_zero_upward_deps_zero_scc_and_layer_guards() -> None:
    root = Path(__file__).resolve().parents[1] / "src" / "solaris_agent"
    layer_map = {
        "errors": 0,
        "util": 0,
        "definitions": 1,
        "records": 1,
        "storage": 2,
        "llm": 2,
        "surface": 3,
        "runtime": 4,
        "observation": 5,
        "session": 5,
        "server": 5,
    }

    def mod_name(p: Path) -> str:
        rel = p.relative_to(root).with_suffix("")
        parts = list(rel.parts)
        if parts[-1] == "__init__":
            parts = parts[:-1]
        return "solaris_agent" + ("." + ".".join(parts) if parts else "")

    def layer_of(m: str) -> int | None:
        parts = m.split(".")
        return layer_map.get(parts[1]) if len(parts) >= 2 else None

    files = sorted(root.rglob("*.py"))
    mod_to_file = {mod_name(f): f for f in files}
    graph: dict[str, set[str]] = {}

    for f in files:
        m = mod_name(f)
        if m == "solaris_agent":
            continue
        is_pkg = f.name == "__init__.py"
        pkg_parts = m.split(".") if is_pkg else m.split(".")[:-1]
        tree = ast.parse(f.read_text(encoding="utf-8"), filename=str(f))
        deps: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                if node.level > 0:
                    base = pkg_parts[: len(pkg_parts) - (node.level - 1)]
                    if node.module:
                        target = ".".join(base + node.module.split("."))
                        if target in mod_to_file:
                            deps.add(target)
                        for alias in node.names:
                            sub = target + "." + alias.name
                            if sub in mod_to_file:
                                deps.add(sub)
                    else:
                        target = ".".join(base)
                        any_sub = False
                        for alias in node.names:
                            sub = target + "." + alias.name
                            if sub in mod_to_file:
                                deps.add(sub)
                                any_sub = True
                        if not any_sub and target in mod_to_file:
                            deps.add(target)
                elif node.module and node.module.startswith("solaris_agent"):
                    if node.module in mod_to_file:
                        deps.add(node.module)
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name.startswith("solaris_agent") and alias.name in mod_to_file:
                        deps.add(alias.name)
        deps.discard(m)
        graph[m] = deps

    # 1. Zero upward layer edges
    upward = [
        (src, layer_of(src), dst, layer_of(dst))
        for src, dsts in graph.items()
        for dst in dsts
        if layer_of(src) is not None and layer_of(dst) is not None and layer_of(dst) > layer_of(src)
    ]
    assert upward == [], f"Forbidden upward layer dependencies: {upward}"

    # 2. Zero Strongly Connected Component cycles across all modules
    counter = [0]
    stack: list[str] = []
    on_stack: set[str] = set()
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    sccs: list[list[str]] = []

    def strongconnect(v: str) -> None:
        indices[v] = lowlink[v] = counter[0]
        counter[0] += 1
        stack.append(v)
        on_stack.add(v)
        for w in sorted(graph.get(v, ())):
            if w not in graph:
                continue
            if w not in indices:
                strongconnect(w)
                lowlink[v] = min(lowlink[v], lowlink[w])
            elif w in on_stack:
                lowlink[v] = min(lowlink[v], indices[w])
        if lowlink[v] == indices[v]:
            comp: list[str] = []
            while True:
                w = stack.pop()
                on_stack.remove(w)
                comp.append(w)
                if w == v:
                    break
            if len(comp) > 1:
                sccs.append(comp)

    for v in sorted(graph):
        if v not in indices:
            strongconnect(v)
    assert sccs == [], f"Forbidden module SCC cycles: {sccs}"

    # 3. L1 pure data/spec layer performs ZERO disk/process/network I/O
    forbidden_l1_io = {"os", "subprocess", "tempfile", "pathlib", "shutil", "socket", "http", "mcp"}
    for l1_file in [*sorted((root / "definitions").glob("*.py")), root / "records" / "media.py"]:
        tree = ast.parse(l1_file.read_text(encoding="utf-8"), filename=str(l1_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".")[0]
                    assert top not in forbidden_l1_io, f"L1 {l1_file.name} imports forbidden I/O module {top}"
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                top = node.module.split(".")[0]
                assert top not in forbidden_l1_io, f"L1 {l1_file.name} imports forbidden I/O module {top}"

    # 4. L2 chat_completions.py MUST NOT import estimate.py (strict projection -> adapters -> estimate DAG)
    assert "solaris_agent.llm.estimate" not in graph.get("solaris_agent.llm.chat_completions", set())

    # 5. L2 storage/journal_meta.py MUST NOT contain 4_096 calibration policy threshold
    jm_src = (root / "storage" / "journal_meta.py").read_text(encoding="utf-8")
    assert "4_096" not in jm_src and "4096" not in jm_src


# ==============================================================================
# 11. P1-1: Non-Active (idle / paused) Joint Preflight MUST NOT Leak Queued Steer
# ==============================================================================


def test_non_active_joint_preflight_does_not_leak_queued_steer_into_active_binding(tmp_path: Path) -> None:
    async def run() -> None:
        prof = define_profile(
            id="main",
            instructions="BASE",
            models={
                "default": "prov/no-effort",
                "allowed": ["prov/no-effort", "prov/fast"],
            },
            limits={"maxTurnSteps": 5},
        )
        proto = MockProtocol([
            {"text": "ok-1", "stop": "stop"},
            {"text": "ok-2", "stop": "stop"},
            {"text": "ok-3", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[_rich_provider()],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="main")
            try:
                main = sess.conversations.foreground()
                assert main.record()["activeBinding"]["model"] == "prov/no-effort"

                # --- Case A: idle + queued steer(model=prov/fast) ---
                sess.commit_changes([
                    pending_directive_change({
                        "conversationId": "main",
                        "requestId": "stale-steer-idle",
                        "control": "steer",
                        "behaviors": [{"type": "model", "model": "prov/fast"}],
                        "options": {},
                        "hasMessage": False,
                        "status": "queued",
                        "sequence": 1,
                        "createdAt": now(),
                    }),
                ])

                # Incoming steer(effort="high") on non-reasoning prov/no-effort MUST fail with 400 effort-not-allowed
                # (NOT validate against leaked queued prov/fast!).
                with pytest.raises(ServiceError) as exc_effort:
                    await main.directive("steer", [{"type": "effort", "effort": "high"}])
                assert exc_effort.value.code == "effort-not-allowed"
                assert exc_effort.value.status == 400

                # Incoming interrupt(message="go", reclaim_queued_inputs=True) MUST NOT leak prov/fast!
                await main.interrupt(
                    [{"type": "message", "content": "go"}],
                    reclaim_queued_inputs=True,
                )
                await main.when_idle()
                assert main.record()["activeBinding"]["model"] == "prov/no-effort"

                # --- Case B: paused + queued steer(model=prov/fast) followed by waking submit ---
                rec_now = main.record()
                rec_now["lifecycle"] = "paused"
                rec_now["pauseReason"] = "user_interrupt"
                sess.commit_changes([
                    conversation_change(rec_now),
                    pending_directive_change({
                        "conversationId": "main",
                        "requestId": "stale-steer-paused-1",
                        "control": "steer",
                        "behaviors": [{"type": "model", "model": "prov/fast"}],
                        "options": {},
                        "hasMessage": False,
                        "status": "queued",
                        "sequence": 2,
                        "createdAt": now(),
                    }),
                ])

                # Preflight on paused MUST validate against persisted prov/no-effort (NOT leaked prov/fast)
                with pytest.raises(ServiceError) as exc_paused_effort:
                    await main.directive("followUp", [{"type": "effort", "effort": "high"}])
                assert exc_paused_effort.value.code == "effort-not-allowed"
                assert exc_paused_effort.value.status == 400

                calls_before = len(proto.requests)
                await main.submit("wake-submit")
                # Immediately upon waking submit commit, activeBinding MUST remain prov/no-effort!
                assert main.record()["activeBinding"]["model"] == "prov/no-effort"
                await main.when_idle()
                # The waking turn itself MUST have sampled prov/no-effort (not leaked prov/fast)!
                assert proto.requests[calls_before]["payload"]["model"] == "no-effort"

                # Reset back to prov/no-effort after the post-turn idle drain legitimately absorbed stale-steer-paused-1
                await main.configure({"model": "prov/no-effort"})
                assert main.record()["activeBinding"]["model"] == "prov/no-effort"

                # --- Case C: paused + queued steer(model=prov/fast) followed by waking interrupt(reclaim=True) ---
                rec_now = main.record()
                rec_now["lifecycle"] = "paused"
                rec_now["pauseReason"] = "user_interrupt"
                sess.commit_changes([
                    conversation_change(rec_now),
                    pending_directive_change({
                        "conversationId": "main",
                        "requestId": "stale-steer-paused-2",
                        "control": "steer",
                        "behaviors": [{"type": "model", "model": "prov/fast"}],
                        "options": {},
                        "hasMessage": False,
                        "status": "queued",
                        "sequence": 3,
                        "createdAt": now(),
                    }),
                ])

                calls_before_c = len(proto.requests)
                await main.interrupt(
                    [{"type": "message", "content": "wake-interrupt"}],
                    reclaim_queued_inputs=True,
                )
                assert main.record()["activeBinding"]["model"] == "prov/no-effort"
                await main.when_idle()
                assert proto.requests[calls_before_c]["payload"]["model"] == "no-effort"
                assert main.record()["activeBinding"]["model"] == "prov/no-effort"
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 12. P2-3 & Horizontal #7: Concurrent close() Unblocks when_idle() & Closed probe() -> 503
# ==============================================================================


def test_concurrent_session_close_unblocks_when_idle_and_closed_probe_raises_503(tmp_path: Path) -> None:
    async def run() -> None:
        probe_started = asyncio.Event()
        probe_release = asyncio.Event()

        class BlockingProbeProtocol:
            async def stream(self, payload: dict[str, Any], *args: Any, **kwargs: Any):
                probe_started.set()
                await probe_release.wait()
                yield {
                    "type": "result",
                    "text": "late-probe",
                    "blocks": [{"type": "text", "text": "late-probe"}],
                    "toolCalls": [],
                    "stop": "stop",
                    "usage": {"input": 5, "output": 5},
                    "finalFields": ["input", "output"],
                }

        prof = define_profile(id="main", instructions="BASE", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[_rich_provider()],
            protocol=BlockingProbeProtocol(),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            main = sess.conversations.foreground()

            probe_task = asyncio.create_task(main.probe(prompt="inspect"))
            await asyncio.wait_for(probe_started.wait(), timeout=2.0)

            s_idle_t = asyncio.create_task(sess.when_idle(timeout_s=5.0))
            c_idle_t = asyncio.create_task(main.when_idle(timeout_s=5.0))
            await asyncio.sleep(0.03)
            assert not s_idle_t.done()
            assert not c_idle_t.done()

            # Concurrent session.close() MUST wake both parked waiters and let them return cleanly!
            await asyncio.wait_for(sess.close(), timeout=3.0)
            await asyncio.wait_for(s_idle_t, timeout=2.0)
            await asyncio.wait_for(c_idle_t, timeout=2.0)

            # Release probe task cleanly so no background coroutine leaks
            probe_release.set()
            await asyncio.gather(probe_task, return_exceptions=True)

            # Horizontal #7: probe() and sideband() on a closed session MUST raise 503 session-closed (NOT 499)
            with pytest.raises(ServiceError) as exc_probe:
                await main.probe(prompt="after-close")
            assert exc_probe.value.code == "session-closed"
            assert exc_probe.value.status == 503

            with pytest.raises(ServiceError) as exc_sb:
                await main.sideband(directive_prompt="after-close")
            assert exc_sb.value.code == "session-closed"
            assert exc_sb.value.status == 503
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 13. Horizontal #5: Unwinding Paused Driver Quiescence (resume/resume_all/directive/configure)
# ==============================================================================


def test_unwinding_paused_driver_quiescence_on_resume_resume_all_directive_and_configure(tmp_path: Path) -> None:
    async def run() -> None:
        pause_once = [True]

        def on_before_settle(ctx: Any) -> dict[str, Any]:
            if pause_once[0]:
                pause_once[0] = False
                return {"action": "pause", "reason": "need-review"}
            return {"action": "settle"}

        prof = define_profile(
            id="main",
            instructions="BASE",
            models={
                "default": "prov/no-effort",
                "allowed": ["prov/no-effort", "prov/fast"],
            },
            completion={"mode": "open", "onBeforeSettle": on_before_settle},
            limits={"maxTurnSteps": 5},
        )
        active_started = asyncio.Event()
        active_release = asyncio.Event()

        class GatedProtocol:
            def __init__(self) -> None:
                self.calls = 0
                self.block_next = False

            async def stream(self, payload: dict[str, Any], *args: Any, **kwargs: Any):
                self.calls += 1
                if self.block_next:
                    self.block_next = False
                    active_started.set()
                    await active_release.wait()
                yield {
                    "type": "result",
                    "text": f"reply-{self.calls}",
                    "blocks": [{"type": "text", "text": f"reply-{self.calls}"}],
                    "toolCalls": [],
                    "stop": "stop",
                    "usage": {"input": 10, "output": 5},
                    "finalFields": ["input", "output"],
                }

        proto = GatedProtocol()
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[_rich_provider()],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(profile_id="main")
            try:
                main = sess.conversations.foreground()
                orig_stop_turn = sess.background_tasks.stop_turn

                async def _drive_into_unwinding_pause(cid: str) -> tuple[asyncio.Event, asyncio.Event]:
                    """Run a turn that commits lifecycle=='paused' and halts mid-unwind inside stop_turn."""
                    unwind_entered = asyncio.Event()
                    unwind_release = asyncio.Event()
                    pause_once[0] = True

                    async def _gated_stop_turn(target_cid: str, tid: str) -> None:
                        if target_cid == cid and not unwind_entered.is_set():
                            unwind_entered.set()
                            await unwind_release.wait()
                        await orig_stop_turn(target_cid, tid)

                    sess.background_tasks.stop_turn = _gated_stop_turn  # type: ignore[method-assign]
                    await sess.conversations.get(cid).submit("trigger-pause")
                    await asyncio.wait_for(unwind_entered.wait(), timeout=3.0)
                    # Lifecycle is already durably paused while driver is STILL running/unwinding!
                    assert sess.conversations.get(cid).record()["lifecycle"] == "paused"
                    assert sess.drivers[cid].is_running is True
                    return unwind_entered, unwind_release

                # 1. resume() waits outside _commit_lock for unwinding paused driver, then resumes cleanly!
                _, rel1 = await _drive_into_unwinding_pause("main")
                resume_task = asyncio.create_task(sess.resume("main"))
                await asyncio.sleep(0.03)
                assert not resume_task.done(), "resume() must await unwinding paused driver"
                # _commit_lock MUST be released while awaiting unwind!
                lock_ok = await asyncio.wait_for(sess.run_with_commit_lock(lambda: True), timeout=1.0)
                assert lock_ok is True
                sess.background_tasks.stop_turn = orig_stop_turn  # type: ignore[method-assign]
                rel1.set()
                res1 = await asyncio.wait_for(resume_task, timeout=3.0)
                assert res1["status"] == "resumed"
                await main.when_idle()
                assert main.record()["lifecycle"] == "idle"

                # 2. resume_all() waits outside _commit_lock for unwinding paused driver!
                _, rel2 = await _drive_into_unwinding_pause("main")
                resume_all_task = asyncio.create_task(sess.resume_all())
                await asyncio.sleep(0.03)
                assert not resume_all_task.done(), "resume_all() must await unwinding paused driver"
                assert await asyncio.wait_for(sess.run_with_commit_lock(lambda: True), timeout=1.0) is True
                sess.background_tasks.stop_turn = orig_stop_turn  # type: ignore[method-assign]
                rel2.set()
                res2 = await asyncio.wait_for(resume_all_task, timeout=3.0)
                assert len(res2) == 1 and res2[0]["status"] == "resumed"
                await main.when_idle()
                assert main.record()["lifecycle"] == "idle"

                # 3. waking directive() (submit) waits for unwinding paused driver instead of queueing onto dying driver!
                _, rel3 = await _drive_into_unwinding_pause("main")
                wake_task = asyncio.create_task(main.submit("wake-now"))
                await asyncio.sleep(0.03)
                assert not wake_task.done(), "waking directive() must await unwinding paused driver"
                assert await asyncio.wait_for(sess.run_with_commit_lock(lambda: True), timeout=1.0) is True
                sess.background_tasks.stop_turn = orig_stop_turn  # type: ignore[method-assign]
                rel3.set()
                res3 = await asyncio.wait_for(wake_task, timeout=3.0)
                assert "turnId" in res3
                await main.when_idle()
                assert main.record()["lifecycle"] == "idle"

                # 4. configure() on unwinding paused driver waits for unwind before committing!
                _, rel4 = await _drive_into_unwinding_pause("main")
                cfg_task = asyncio.create_task(main.configure({"model": "prov/fast", "effort": "low"}))
                await asyncio.sleep(0.03)
                assert not cfg_task.done(), "configure() must await unwinding paused driver"
                assert await asyncio.wait_for(sess.run_with_commit_lock(lambda: True), timeout=1.0) is True
                sess.background_tasks.stop_turn = orig_stop_turn  # type: ignore[method-assign]
                rel4.set()
                cfg_res = await asyncio.wait_for(cfg_task, timeout=3.0)
                assert cfg_res["applied"] == "immediate"
                assert cfg_res["model"] == "prov/fast"
                assert main.record()["lifecycle"] == "paused"
                # Resume after configure to settle back to idle
                await sess.resume("main")
                await main.when_idle()
                assert main.record()["lifecycle"] == "idle"

                # 4b. Caller-cancellation safety: cancelling a parked resume() MUST NOT cancel drv._turn_task!
                _, rel_cancel = await _drive_into_unwinding_pause("main")
                drv_main = sess.drivers["main"]
                unwinding_task = drv_main._turn_task
                assert unwinding_task is not None and not unwinding_task.done()
                cancel_wait_task = asyncio.create_task(sess.resume("main"))
                await asyncio.sleep(0.03)
                assert not cancel_wait_task.done()
                cancel_wait_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await cancel_wait_task
                # Unwinding driver task MUST remain alive and uncancelled until its cleanup finishes!
                await asyncio.sleep(0.02)
                assert not unwinding_task.cancelled()
                assert not unwinding_task.done()
                sess.background_tasks.stop_turn = orig_stop_turn  # type: ignore[method-assign]
                rel_cancel.set()
                await asyncio.wait_for(unwinding_task, timeout=2.0)
                assert not unwinding_task.cancelled()
                assert drv_main._turn_task is None
                # Now resume completes cleanly to idle
                await sess.resume("main")
                await main.when_idle()
                assert main.record()["lifecycle"] == "idle"

                # 5. Negative control: NEVER await an active driver!
                proto.block_next = True
                await main.submit("hold-active")
                await asyncio.wait_for(active_started.wait(), timeout=2.0)
                assert main.record()["lifecycle"] == "active"

                with pytest.raises(ServiceError) as exc_np:
                    await asyncio.wait_for(sess.resume("main"), timeout=1.0)
                assert exc_np.value.code == "not-paused"

                cfg_active = await asyncio.wait_for(
                    main.configure({"model": "prov/no-effort"}),
                    timeout=1.0,
                )
                assert cfg_active["applied"] == "queued"

                active_release.set()
                await main.when_idle()
                assert main.record()["lifecycle"] == "idle"
            finally:
                active_release.set()
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())
