"""v0.17.0 Pillar 2 adversarial tests: conversation_close, convergent subtree close, root invariant, mounting & receipts."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from solaris_agent import (
    ERROR_CONTENT_MAX_BYTES,
    RESERVED_TOOL_NAMES,
    ModelError,
    ServiceError,
    create_agent_server,
    define_profile,
    define_tool,
)
from solaris_agent.records.attempt import attempt_change
from solaris_agent.records.closure import point_ready
from solaris_agent.records.conversation import (
    SESSION_META_KEY,
    conversation_change,
    inbox_change,
    load_pending_directives,
    pending_directive_change,
    resolve_root_conversation_id,
    session_meta_change,
)
from solaris_agent.runtime.collaboration.inbox import load_queued_inbox
from solaris_agent.runtime.execution.builtins import collaboration_error_receipt_and_record
from solaris_agent.runtime.sideband import SidebandCommit
from solaris_agent.runtime.tools.records import bounded_error_receipt_and_record
from solaris_agent.util.json_copy import serialized_inner_json_bytes
from solaris_agent.util.time import now

from .helpers import DEFAULT_PROVIDER, MockProtocol


# ==============================================================================
# 1. Reserved tool name, strict argument validation, & bounded error receipts
# ==============================================================================


def test_reserved_tool_name_and_bounded_capability_aware_error_receipts(tmp_path: Path) -> None:
    assert "conversation_terminate" in RESERVED_TOOL_NAMES

    with pytest.raises(ServiceError) as exc:
        define_tool(
            name="conversation_terminate",
            description="Shadow built-in",
            parameters={"type": "object"},
            execute=lambda _a, _c: None,
        )
    assert exc.value.code == "reserved-tool-name" and exc.value.status == 400

    # Fast-path code cap <= 256 serialized UTF-8 bytes
    long_code = "超" * 120  # 360 UTF-8 bytes
    rc_fast, rec_fast = bounded_error_receipt_and_record(long_code, "short msg", {"k": 1})
    assert serialized_inner_json_bytes(rec_fast["code"]) <= 256
    assert serialized_inner_json_bytes(rc_fast) <= ERROR_CONTENT_MAX_BYTES
    assert json.loads(rc_fast)["error"] == rec_fast

    # Overflow path: preserves full structured details by truncating multi-byte message on UTF-8 code-point boundary FIRST!
    details_ok = {"conversationId": "c_target", "retention": "ephemeral", "canAsk": True, "closedAt": "2026-01-01T00:00:00Z"}
    huge_cjk_msg = "提示消息🔥" * 3000
    rc_trunc, rec_trunc = bounded_error_receipt_and_record("target-closed", huge_cjk_msg, details_ok)
    assert serialized_inner_json_bytes(rc_trunc) <= ERROR_CONTENT_MAX_BYTES
    assert rec_trunc["details"] == details_ok
    assert rec_trunc["message"] and huge_cjk_msg.startswith(rec_trunc["message"])
    assert json.loads(rc_trunc)["error"] == rec_trunc

    # Near-budget details where even empty message="" overflows -> omits message while STILL preserving full details!
    near_details = {"blob": "A" * (ERROR_CONTENT_MAX_BYTES - 60)}
    rc_nomsg, rec_nomsg = bounded_error_receipt_and_record("err", "some message", near_details)
    assert serialized_inner_json_bytes(rc_nomsg) <= ERROR_CONTENT_MAX_BYTES
    assert rec_nomsg["details"] == near_details
    assert "message" not in rec_nomsg

    # Oversized details exceeding ERROR_CONTENT_MAX_BYTES -> drops details gracefully and keeps bounded code + message
    huge_details = {"blob": "B" * (ERROR_CONTENT_MAX_BYTES + 2000)}
    rc_drop, rec_drop = bounded_error_receipt_and_record("err", "fallback msg", huge_details)
    assert serialized_inner_json_bytes(rc_drop) <= ERROR_CONTENT_MAX_BYTES
    assert "details" not in rec_drop
    assert rec_drop["message"] == "fallback msg"

    # ModelError sanitization in collaboration_error_receipt_and_record: keeps bounded upstream.message, strips unknown keys!
    m_err = ModelError(
        "model-error",
        details={
            "upstream": {"type": "invalid_request_error", "message": "UPSTREAM_DETAIL", "rawBody": "STRIP_RAW"},
            "extraSecret": "STRIP_EXTRA",
        },
    )
    rc_m, rec_m = collaboration_error_receipt_and_record(m_err, caller_can_spawn=True, tool_name="conversation_ask")
    assert "STRIP_RAW" not in rc_m and "STRIP_EXTRA" not in rc_m
    assert rec_m["details"] == {"upstream": {"type": "invalid_request_error", "message": "UPSTREAM_DETAIL"}}

    # Capability-aware target-closed message (NO details.hint!)
    tc_err = ServiceError("target-closed", 409, details_ok)
    rc_parent, rec_parent = collaboration_error_receipt_and_record(
        tc_err, caller_can_spawn=True, tool_name="conversation_send"
    )
    assert "hint" not in rec_parent["details"]
    assert "conversation_ask" in rec_parent["message"] and "conversation_spawn" in rec_parent["message"]

    rc_leaf, rec_leaf = collaboration_error_receipt_and_record(
        tc_err, caller_can_spawn=False, tool_name="conversation_send"
    )
    assert "hint" not in rec_leaf["details"]
    assert "conversation_ask" in rec_leaf["message"]
    assert "conversation_spawn" not in rec_leaf["message"]
    assert "conversation_spawn" not in rc_leaf

    # max-active-children on conversation_spawn recommends conversation_close
    mac_err = ServiceError("max-open-children", 409, {"parentId": "main", "limit": 1})
    _rc_mac, rec_mac = collaboration_error_receipt_and_record(
        mac_err, caller_can_spawn=True, tool_name="conversation_spawn"
    )
    assert "conversation_terminate" in rec_mac["message"]
    assert rec_mac["details"] == {"parentId": "main", "limit": 1}


# ==============================================================================
# 2. Monotonic sticky mounting, Segment 2 order, & 3-tier Layer 4a prompts
# ==============================================================================


def test_monotonic_sticky_mounting_and_three_tier_layer4a_prompts(tmp_path: Path) -> None:
    async def run() -> None:
        captured: dict[str, list[dict[str, Any]]] = {}

        def script(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            sys_txt = msgs[0]["content"]
            tools = [t["name"] for t in (req["payload"].get("tools") or [])]
            u_txt = next((m["content"] for m in reversed(msgs) if m["role"] == "user"), "")
            key = u_txt.split(":", 1)[0]
            captured.setdefault(key, []).append({"sys": sys_txt, "tools": tools})

            if u_txt == "CLOSE_B:go":
                has_tool = any(m["role"] == "tool" for m in msgs)
                if not has_tool:
                    return {
                        "stop": "tools",
                        "toolCalls": [{"id": "cl1", "name": "conversation_terminate", "arguments": json.dumps({"targetId": "child_b"})}],
                    }
            return {"text": "ok", "stop": "stop"}

        p_root = define_profile(
            id="root",
            instructions="Root",
            models={"default": "prov/fast"},
            delegation={
                "allowedProfiles": ["mid", "leaf_comm", "plain"],
                "maxDepth": 2,
                "maxOpenChildren": 4,
            },
        )
        p_mid = define_profile(
            id="mid",
            instructions="Mid",
            models={"default": "prov/fast"},
            delegation={
                "allowedProfiles": ["leaf_comm"],
                "maxDepth": 2,
                "maxOpenChildren": 2,
            },
        )
        p_leaf_comm = define_profile(
            id="leaf_comm",
            instructions="LeafComm",
            models={"default": "prov/fast"},
            delegation={
                "allowedProfiles": [],
                "maxDepth": 0,
                "maxOpenChildren": 0,
                "allowCommunication": True,
            },
        )
        p_plain = define_profile(
            id="plain",
            instructions="PlainNoDelegation",
            models={"default": "prov/fast"},
        )

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_root, p_mid, p_leaf_comm, p_plain],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(script),
        )
        try:
            sess = await srv.create_session(profile_id="root")

            # Tier 1: root has canSpawn=True -> exact Segment 2 order of read_artifact + all 6 collaboration tools + Tier 1 prompt
            await sess.submit("TIER1:check")
            await sess.when_idle(timeout_s=5.0)
            t1 = captured["TIER1"][-1]
            assert t1["tools"] == [
                "read_artifact",
                "conversation_spawn",
                "conversation_cancel",
                "conversation_terminate",
                "conversation_observe",
                "conversation_ask",
                "conversation_delegate",
                "conversation_send",
            ]
            assert "conversation_spawn" in t1["sys"]
            assert "conversation_terminate" in t1["sys"]

            # Non-delegated profile (delegation=None) even WITH a host-created child -> ZERO collaboration tools!
            plain_h = await sess.create_conversation(profile_id="plain", parent_id="main", conversation_id="plain_p")
            await sess.create_conversation(profile_id="plain", parent_id="plain_p", conversation_id="plain_child")
            await plain_h.submit("PLAIN:check")
            await sess.when_idle(timeout_s=5.0)
            tp = captured["PLAIN"][-1]
            assert tp["tools"] == []
            assert "conversation_terminate" not in tp["sys"] and "conversation_spawn" not in tp["sys"]

            # Tier 3: leaf with allowCommunication=True and zero descendants -> ONLY observe/ask/delegate/send, NO spawn/cancel/close!
            leaf_h = await sess.create_conversation(profile_id="leaf_comm", parent_id="main", conversation_id="leaf1")
            await leaf_h.submit("TIER3:check")
            await sess.when_idle(timeout_s=5.0)
            t3 = captured["TIER3"][-1]
            assert t3["tools"] == [
                "read_artifact",
                "conversation_observe",
                "conversation_ask",
                "conversation_delegate",
                "conversation_send",
            ]
            assert "conversation_spawn" not in t3["sys"]
            assert "conversation_cancel" not in t3["sys"]
            assert "conversation_terminate" not in t3["sys"]
            assert "acceptsSend" in t3["sys"]

            # Tier 2: parent mid creates child_b, then surface empties mid's allowedProfiles (so canSpawn=False, hasAnyDescendants=True):
            # - conversation_spawn drops, conversation_cancel & conversation_close STAY mounted
            # - Layer 4a prompt MUST NOT mention conversation_spawn!
            # - mid closes child_b via conversation_close
            # - After child_b is closed, tools[] STILL keeps cancel/close (monotonic sticky -> zero KV-cache break!)
            mid_h = await sess.create_conversation(profile_id="mid", parent_id="main", conversation_id="mid_a")
            await sess.create_conversation(profile_id="leaf_comm", parent_id="mid_a", conversation_id="child_b")
            p_mid_no_spawn = define_profile(
                id="mid",
                instructions="Mid",
                models={"default": "prov/fast"},
                delegation={
                    "allowedProfiles": [],
                    "maxDepth": 2,
                    "maxOpenChildren": 2,
                },
            )
            await srv.update_surface(profiles=[p_root, p_mid_no_spawn, p_leaf_comm, p_plain])
            await mid_h.submit("CLOSE_B:go")
            await sess.when_idle(timeout_s=5.0)
            t2_step1, t2_step2 = captured["CLOSE_B"][0], captured["CLOSE_B"][1]
            expected_t2_tools = [
                "read_artifact",
                "conversation_cancel",
                "conversation_terminate",
                "conversation_observe",
                "conversation_ask",
                "conversation_delegate",
                "conversation_send",
            ]
            assert t2_step1["tools"] == expected_t2_tools
            assert "conversation_spawn" not in t2_step1["sys"]
            assert "conversation_terminate" in t2_step1["sys"]
            assert sess.conversations.get("child_b").record()["lifecycle"] == "closed"
            # Monotonic sticky after closing child_b: identical tools[] & system prompt prefix!
            assert t2_step2["tools"] == expected_t2_tools
            assert t2_step2["sys"] == t2_step1["sys"]

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 3. Root survival invariant, ephemeral root rejection, legacy fallback, & foreground reset
# ==============================================================================


def test_root_survival_invariant_ephemeral_root_rejection_and_foreground_reset(tmp_path: Path) -> None:
    async def run() -> None:
        p_root = define_profile(
            id="root",
            instructions="Root",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["eph", "pers"], "maxDepth": 2, "maxOpenChildren": 2},
        )
        p_eph = define_profile(
            id="eph",
            instructions="Ephemeral worker",
            models={"default": "prov/fast"},
            retention="ephemeral",
        )
        p_pers = define_profile(
            id="pers",
            instructions="Persistent worker",
            models={"default": "prov/fast"},
            retention="persistent",
        )

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_root, p_eph, p_pers],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(),
        )
        try:
            # 1. create_session MUST reject ephemeral root profile with 400 invalid-input
            with pytest.raises(ServiceError) as exc_eph:
                await srv.create_session(profile_id="eph")
            assert exc_eph.value.code == "invalid-input"
            assert exc_eph.value.status == 400
            assert exc_eph.value.details == {"field": "profile", "reason": "root-must-be-persistent"}

            # 2. Persistent root persists rootConversationId="main" on session:meta
            sess = await srv.create_session(session_id="s-root", profile_id="root")
            meta = sess._journal.records[SESSION_META_KEY]
            assert meta["rootConversationId"] == "main"
            assert sess.root_conversation_id() == "main"

            # Legacy v6 fallback helper (without rootConversationId) returns "main"; custom value respected!
            assert resolve_root_conversation_id({SESSION_META_KEY: {"foregroundConversationId": "x"}}) == "main"
            assert resolve_root_conversation_id({SESSION_META_KEY: {"rootConversationId": "custom_r"}}) == "custom_r"

            # 3. Closing root via registry.terminate() AND handle.terminate() MUST raise 409 cannot-close-root
            for call in (
                lambda: sess.conversations.terminate("main"),
                lambda: sess.conversations.get("main").terminate(),
            ):
                with pytest.raises(ServiceError) as exc_rc:
                    await call()
                assert exc_rc.value.code == "cannot-close-root"
                assert exc_rc.value.status == 409
                assert exc_rc.value.details == {"conversationId": "main"}

            # 4. Foreground reset on explicit conversations.terminate()
            c_pers = await sess.create_conversation(profile_id="pers", parent_id="main", conversation_id="p1")
            await sess.conversations.set_foreground("p1")
            assert sess.conversations.foreground().id == "p1"
            # update_metadata preserves rootConversationId
            await sess.update_metadata({"k": "v"})
            assert sess._journal.records[SESSION_META_KEY]["rootConversationId"] == "main"
            closed_rec = await c_pers.terminate()
            assert closed_rec["lifecycle"] == "closed"
            assert sess.conversations.foreground().id == "main"

            # 5. Child CAN use ephemeral profile; foreground resets on ephemeral auto-close (complete_turn)!
            c_eph = await sess.create_conversation(profile_id="eph", parent_id="main", conversation_id="e1")
            await sess.conversations.set_foreground("e1")
            assert sess.conversations.foreground().id == "e1"
            await c_eph.submit("one shot")
            await sess.when_idle(timeout_s=5.0)
            assert c_eph.record()["lifecycle"] == "closed"
            assert sess.conversations.foreground().id == "main"

            # 6. Custom rootConversationId (non-"main") respected by cannot-close-root and foreground reset!
            c_alt_root = await sess.create_conversation(profile_id="pers", parent_id=None, conversation_id="alt_root")
            c_sub = await sess.create_conversation(profile_id="pers", parent_id="alt_root", conversation_id="alt_sub")
            custom_meta = dict(sess._journal.records[SESSION_META_KEY])
            custom_meta["rootConversationId"] = "alt_root"
            custom_meta["foregroundConversationId"] = "alt_sub"
            sess.commit_changes([session_meta_change(custom_meta)])
            with pytest.raises(ServiceError) as exc_alt:
                await c_alt_root.terminate()
            assert exc_alt.value.code == "cannot-close-root"
            assert exc_alt.value.details == {"conversationId": "alt_root"}
            await c_sub.terminate()
            assert sess.conversations.foreground().id == "alt_root"

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 4. Convergent subtree close: dirty subtree, closed intermediate, detached bg,
#    orphaned turn/compaction/recall attempts vs concurrent sideband/probe, pure idle close
# ==============================================================================


def test_convergent_subtree_close_penetrates_closed_intermediate_and_settles_all_work(tmp_path: Path) -> None:
    async def run() -> None:
        p_hitl_created = asyncio.Event()
        g_running = asyncio.Event()
        g_never = asyncio.Event()
        bg_started = asyncio.Event()
        bg_cancelled = asyncio.Event()

        async def bg_service_exec(_a: dict[str, Any], ctx: Any) -> dict[str, Any]:
            bg_started.set()
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                bg_cancelled.set()
                raise
            return {"never": True}

        bg_tool = define_tool(
            name="bg_svc",
            description="Detached background tool",
            parameters={"type": "object"},
            background={"foregroundTimeoutMs": 100, "maxLifetimeMs": 60_000, "allowDetach": True},
            execute=bg_service_exec,
        )

        class DirtyProto:
            async def stream(self, req: dict[str, Any]):
                msgs = req["payload"]["messages"]
                last_u = next((m["content"] for m in reversed(msgs) if m["role"] == "user"), "")
                has_tool = any(m["role"] == "tool" for m in msgs)
                if "START_BG_AND_HITL" in last_u:
                    tool_msgs = [m for m in msgs if m["role"] == "tool"]
                    if len(tool_msgs) == 0:
                        yield {
                            "type": "result",
                            "text": "",
                            "blocks": [],
                            "stop": "tools",
                            "toolCalls": [{"id": "bg1", "name": "bg_svc", "arguments": "{}"}],
                            "usage": {"input": 5, "output": 5},
                        }
                        return
                    if len(tool_msgs) == 1:
                        bg_rc = json.loads(tool_msgs[0]["content"])
                        yield {
                            "type": "result",
                            "text": "",
                            "blocks": [],
                            "stop": "tools",
                            "toolCalls": [
                                {
                                    "id": "dt1",
                                    "name": "background_task",
                                    "arguments": json.dumps({"action": "detach", "taskId": bg_rc["taskId"]}),
                                }
                            ],
                            "usage": {"input": 5, "output": 5},
                        }
                        return
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{"id": "ask1", "name": "ask_user", "arguments": json.dumps({"question": "Approve?"})}],
                        "usage": {"input": 5, "output": 5},
                    }
                    return
                if "G_HANG" in last_u:
                    g_running.set()
                    await g_never.wait()
                yield {"type": "result", "text": "done", "blocks": [{"type": "text", "text": "done"}], "stop": "stop", "usage": {"input": 5, "output": 5}}

        p_root = define_profile(
            id="root",
            instructions="Root",
            models={"default": "prov/fast"},
            tools=["bg_svc"],
            delegation={"allowedProfiles": ["worker", "eph_mid"], "maxDepth": 3, "maxOpenChildren": 1},
        )
        p_worker = define_profile(
            id="worker",
            instructions="Worker",
            models={"default": "prov/fast"},
            tools=["bg_svc"],
            human_interaction={"allowAskUser": True, "askTimeoutMs": 60_000},
            delegation={"allowedProfiles": ["eph_mid", "worker"], "maxDepth": 2, "maxOpenChildren": 2},
        )
        p_eph_mid = define_profile(
            id="eph_mid",
            instructions="Ephemeral intermediate",
            models={"default": "prov/fast"},
            retention="ephemeral",
            delegation={"allowedProfiles": ["worker"], "maxDepth": 1, "maxOpenChildren": 2},
        )

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_root, p_worker, p_eph_mid],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[bg_tool],
            protocol=DirtyProto(),
            on_interaction=lambda r: p_hitl_created.set() if r["conversationId"] == "P" else None,
        )
        try:
            sess = await srv.create_session(profile_id="root")

            # Build tree: main -> P (persistent, foreground) -> E (closed ephemeral intermediate) -> G (active persistent grandchild)
            h_p = await sess.create_conversation(profile_id="worker", parent_id="main", conversation_id="P")
            h_e = await sess.create_conversation(profile_id="eph_mid", parent_id="P", conversation_id="E")
            h_g = await sess.create_conversation(profile_id="worker", parent_id="E", conversation_id="G")

            # Close intermediate E via ephemeral auto-close while G stays alive under E
            await h_e.submit("finish E")
            await sess.when_idle(timeout_s=5.0)
            assert h_e.record()["lifecycle"] == "closed"
            assert h_g.record()["lifecycle"] == "idle"

            # Put P as foreground, launch detached bg task + pending HITL ask_user + queued followUp + queued inbox + stagedBackfills
            await sess.conversations.set_foreground("P")
            await h_p.submit("START_BG_AND_HITL")
            await asyncio.wait_for(bg_started.wait(), timeout=5.0)
            await asyncio.wait_for(p_hitl_created.wait(), timeout=5.0)
            await h_p.submit("queued-followup-on-P")

            # Plant queued inbox, stagedEvents, orphaned pending turn/compaction/recall attempts,
            # AND a legitimate concurrent read-only sideband/probe pending attempt on P!
            stamp = now()
            p_cur = dict(sess.get_conversation("P"))
            p_cur["stagedEvents"] = [{"event": "conversation_consulted", "content": '{"a":1}', "createdAt": stamp}]
            sess.commit_changes([
                conversation_change(p_cur),
                inbox_change("P", {
                    "messageId": "inb_p1",
                    "targetId": "P",
                    "senderId": "main",
                    "content": "queued inbox msg",
                    "status": "queued",
                    "wake": "always",
                    "createdAt": stamp,
                }),
                attempt_change({
                    "requestRef": "req_orphan_turn",
                    "number": 1,
                    "status": "pending",
                    "conversationId": "P",
                    "purpose": "turn",
                    "model": "prov/fast",
                    "createdAt": stamp,
                }),
                attempt_change({
                    "requestRef": "req_orphan_comp",
                    "number": 1,
                    "status": "pending",
                    "conversationId": "P",
                    "purpose": "compaction",
                    "model": "prov/fast",
                    "createdAt": stamp,
                }),
                attempt_change({
                    "requestRef": "req_orphan_recall",
                    "number": 1,
                    "status": "pending",
                    "conversationId": "P",
                    "purpose": "recall",
                    "model": "prov/fast",
                    "createdAt": stamp,
                }),
                attempt_change({
                    "requestRef": "req_live_sideband",
                    "number": 1,
                    "status": "pending",
                    "conversationId": "P",
                    "purpose": "sideband",
                    "model": "prov/fast",
                    "createdAt": stamp,
                }),
                attempt_change({
                    "requestRef": "req_live_probe",
                    "number": 1,
                    "status": "pending",
                    "conversationId": "P",
                    "purpose": "probe",
                    "model": "prov/fast",
                    "createdAt": stamp,
                }),
            ])

            # Start active turn on grandchild G (behind closed intermediate E!)
            await h_g.submit("G_HANG")
            await asyncio.wait_for(g_running.wait(), timeout=5.0)

            sp_before_dirty = len(sess.safe_points())
            closed_p = await sess.conversations.terminate("P")

            # Verify full subtree closure penetrating closed intermediate E -> G!
            assert closed_p["lifecycle"] == "closed" and isinstance(closed_p.get("closedAt"), str)
            assert h_g.record()["lifecycle"] == "closed"
            assert h_p.record()["stagedEvents"] == []
            assert sess.conversations.foreground().id == "main"
            assert sess.interactions.list_pending("P") == []
            assert load_pending_directives(sess._journal.records, "P", only_queued=True) == []
            assert load_queued_inbox(sess._journal.records, "P") == []
            # Detached background task stopped & cancelled!
            assert bg_cancelled.is_set()
            assert sess.background_tasks.list_views("P") == []
            # Orphaned turn/compaction/recall attempts settled to cancelled; sideband & probe UNTOUCHED!
            assert sess._journal.records["attempt:req_orphan_turn:1"]["status"] == "cancelled"
            assert sess._journal.records["attempt:req_orphan_comp:1"]["status"] == "cancelled"
            assert sess._journal.records["attempt:req_orphan_recall:1"]["status"] == "cancelled"
            assert sess._journal.records["attempt:req_live_sideband:1"]["status"] == "pending"
            assert sess._journal.records["attempt:req_live_probe:1"]["status"] == "pending"
            # Dirty close created a timeline safe point AND session is point_ready()!
            assert len(sess.safe_points()) == sp_before_dirty + 1
            assert point_ready(sess._journal.records) is True
            # Parent maxActiveChildren=1 slot immediately released!
            h_clean = await sess.create_conversation(profile_id="worker", parent_id="main", conversation_id="CLEAN")
            assert h_clean.record()["lifecycle"] == "idle"

            # Pure idle close does NOT create a redundant timeline safe point!
            sp_before_idle_close = len(sess.safe_points())
            await h_clean.terminate()
            assert h_clean.record()["lifecycle"] == "closed"
            assert len(sess.safe_points()) == sp_before_idle_close

            # Idempotent re-close on already-closed P returns closed record cleanly
            again = await sess.conversations.terminate("P")
            assert again["lifecycle"] == "closed"

            # ensure_compatible() enforced on conversations.close(): simulate drifted boundHash
            from solaris_agent.records import binding as binding_rec

            sess.commit_changes([{"id": binding_rec.BINDING_KEY, "value": binding_rec.record("0" * 64, now())}])
            with pytest.raises(ServiceError) as exc_drift:
                await sess.conversations.terminate("CLEAN")
            assert exc_drift.value.code == "implementation-incompatible" and exc_drift.value.status == 409

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 5. Ref-counted closing barrier, overlapping close, SidebandCommit guard,
#    detached approval monitor cleanup, & ephemeral auto-close completeness
# ==============================================================================


def test_refcounted_closing_barrier_overlapping_close_and_ephemeral_cleanup(tmp_path: Path) -> None:
    async def run() -> None:
        in_driver = asyncio.Event()
        in_abort = asyncio.Event()
        release_abort = asyncio.Event()
        never_ev = asyncio.Event()

        class HangProto:
            async def stream(self, req: dict[str, Any]):
                msgs = req["payload"]["messages"]
                last_u = next((m["content"] for m in reversed(msgs) if m["role"] == "user"), "")
                if "HANG_NOW" in last_u:
                    in_driver.set()
                    await never_ev.wait()
                yield {"type": "result", "text": "ok", "blocks": [{"type": "text", "text": "ok"}], "stop": "stop", "usage": {"input": 5, "output": 5}}

        p_root = define_profile(
            id="root",
            instructions="Root",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["pers", "eph"], "maxDepth": 3, "maxOpenChildren": 4},
        )
        p_pers = define_profile(
            id="pers",
            instructions="Pers",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["pers"], "maxDepth": 2, "maxOpenChildren": 4},
            context={"compaction": {}},
        )
        p_eph = define_profile(
            id="eph",
            instructions="Eph",
            models={"default": "prov/fast"},
            retention="ephemeral",
        )

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_root, p_pers, p_eph],
            providers=[DEFAULT_PROVIDER],
            protocol=HangProto(),
        )
        try:
            sess = await srv.create_session(profile_id="root")
            h_p = await sess.create_conversation(profile_id="pers", parent_id="main", conversation_id="P")
            h_c = await sess.create_conversation(profile_id="pers", parent_id="P", conversation_id="C")
            h_other = await sess.create_conversation(profile_id="pers", parent_id="main", conversation_id="OTHER")

            # Seed one safe point so rewind can be tested against closing barrier
            await sess.submit("seed")
            await sess.when_idle(timeout_s=5.0)
            sp_id = sess.safe_points()[-1]["pointId"]

            # Start active turn on P and hook abort_for_cancel to pause mid-close while barrier is held!
            await h_p.submit("HANG_NOW")
            await asyncio.wait_for(in_driver.wait(), timeout=5.0)
            drv_p = sess.drivers["P"]
            orig_abort = drv_p.abort_for_cancel

            async def _paused_abort() -> None:
                in_abort.set()
                await release_abort.wait()
                await orig_abort()

            drv_p.abort_for_cancel = _paused_abort  # type: ignore[method-assign]

            close_p_task = asyncio.create_task(sess.conversations.terminate("P"))
            await asyncio.wait_for(in_abort.wait(), timeout=5.0)

            # Barrier MUST hold BOTH P and C!
            assert sess.is_closing("P") is True
            assert sess.is_closing("C") is True
            assert sess.is_busy() is True

            # Verify ALL mutation / coordination / timeline paths blocked while closing barrier is held:
            try:
                for fn in (
                    lambda: h_p.submit("blocked"),
                    lambda: h_p.directive("steer", [{"type": "message", "content": "blocked"}]),
                    lambda: h_p.resume(),
                    lambda: sess.create_conversation(profile_id="pers", parent_id="P"),
                    lambda: sess.compact("P"),
                    lambda: sess.conversations.set_foreground("P"),
                ):
                    with pytest.raises(ServiceError) as exc_b:
                        await fn()
                    assert exc_b.value.code == "conversation-closed" and exc_b.value.status == 409

                for rep_fn in (
                    lambda: sess.conversations.reparent("P", "OTHER"),
                    lambda: sess.conversations.reparent("OTHER", "P"),
                ):
                    with pytest.raises(ServiceError) as exc_rep:
                        await rep_fn()
                    assert exc_rep.value.code == "conversation-closed" and exc_rep.value.status == 409

                with pytest.raises(ServiceError) as exc_pe:
                    await sess.post_to_inbox(source="sys", content="blocked", conversation_id="P")
                assert exc_pe.value.code == "target-closed" and exc_pe.value.details == {"conversationId": "P"}

                with pytest.raises(ServiceError) as exc_rw:
                    await sess.rewind(point_id=sp_id)
                assert exc_rw.value.code == "rewind-busy" and exc_rw.value.status == 409

                with pytest.raises(ServiceError) as exc_rb:
                    await sess.rebind()
                assert exc_rb.value.code == "session-busy" and exc_rb.value.status == 409

                # SidebandCommit skips recording runtime event while target is in closing barrier!
                sb_commit = SidebandCommit(target_closed=False, is_target_blocked=lambda: sess.is_closing("P"))
                sb_commit.record_event({"event": "conversation_consulted", "content": "{}"})
                assert sb_commit.events == []

                # when_idle waits while closing barrier is active!
                idle_task = asyncio.create_task(sess.when_idle(timeout_s=5.0))
                await asyncio.sleep(0.05)
                assert not idle_task.done()

                # Overlapping close("C") runs & completes while close("P") is still paused;
                # ref-count on "C" MUST stay >= 1 until close("P") ALSO exits!
                await sess.conversations.terminate("C")
                assert h_c.record()["lifecycle"] == "closed"
                assert sess.is_closing("C") is True  # close("P") still holds ref-count 1!
                assert sess.is_closing("P") is True
            finally:
                # Release close("P") -> barrier clears cleanly, when_idle finishes!
                release_abort.set()
            await close_p_task
            await idle_task
            assert sess.has_any_closing() is False
            assert h_p.record()["lifecycle"] == "closed"

            # Ephemeral auto-close completeness: cancels queued directives, queued inbox, clears stagedEvents, resets foreground!
            h_eph = await sess.create_conversation(profile_id="eph", parent_id="main", conversation_id="EPH1")
            await sess.conversations.set_foreground("EPH1")
            e_cur = dict(sess.get_conversation("EPH1"))
            stamp = now()
            e_cur["stagedEvents"] = [{"event": "conversation_consulted", "content": '{"z":1}', "createdAt": stamp}]
            sess.commit_changes([
                conversation_change(e_cur),
                pending_directive_change({
                    "conversationId": "EPH1",
                    "requestId": "pd_e1",
                    "control": "followUp",
                    "behaviors": [{"type": "message", "content": "queued after close"}],
                    "options": {},
                    "hasMessage": True,
                    "status": "queued",
                    "sequence": 99,
                    "createdAt": stamp,
                }),
                inbox_change("EPH1", {
                    "messageId": "inb_e1",
                    "targetId": "EPH1",
                    "senderId": "main",
                    "content": "queued inbox",
                    "status": "queued",
                    "wake": "never",
                    "createdAt": stamp,
                }),
            ])
            await h_eph.submit("finish ephemeral")
            await sess.when_idle(timeout_s=5.0)
            assert h_eph.record()["lifecycle"] == "closed"
            assert h_eph.record()["stagedEvents"] == []
            assert load_pending_directives(sess._journal.records, "EPH1", only_queued=True) == []
            assert load_queued_inbox(sess._journal.records, "EPH1") == []
            assert sess.conversations.foreground().id == "main"
            assert point_ready(sess._journal.records) is True

            # Detached approval monitor cancelled cleanly on close() with zero post-close writes!
            appr_created = asyncio.Event()
            gated_tool = define_tool(
                name="gated_op",
                description="Needs approval",
                parameters={"type": "object"},
                approval_policy="always",
                execute=lambda _a, _c: {"ok": True},
            )
            p_appr = define_profile(
                id="appr_worker",
                instructions="Appr",
                models={"default": "prov/fast"},
                tools=["gated_op"],
                human_interaction={"approvalPolicy": "always", "approvalTimeoutMs": 60_000},
            )
            p_root2 = define_profile(
                id="root",
                instructions="Root",
                models={"default": "prov/fast"},
                tools=["gated_op"],
                delegation={"allowedProfiles": ["appr_worker"], "maxDepth": 2, "maxOpenChildren": 4},
            )

            class ApprProto:
                async def stream(self, _req: dict[str, Any]):
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{"id": "g1", "name": "gated_op", "arguments": "{}"}],
                        "usage": {"input": 5, "output": 5},
                    }

            srv_appr = create_agent_server(
                data_dir=tmp_path / "appr",
                profiles=[p_root2, p_appr],
                providers=[DEFAULT_PROVIDER],
                registered_tools=[gated_tool],
                protocol=ApprProto(),
                on_interaction=lambda r: appr_created.set() if r["kind"] == "tool_approval" else None,
            )
            try:
                sa = await srv_appr.create_session(profile_id="root")
                ha = await sa.create_conversation(profile_id="appr_worker", parent_id="main", conversation_id="AP1")
                await ha.submit("run gated")
                await asyncio.wait_for(appr_created.wait(), timeout=5.0)
                await ha.terminate()
                assert ha.record()["lifecycle"] == "closed"
                assert sa.interactions.list_pending("AP1") == []
                assert point_ready(sa._journal.records) is True
                await sa.close()
            finally:
                await srv_appr.close()

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 6. End-to-end model tools: conversation_close (strict args, idempotency,
#    closed-intermediate penetration, not-descendant after reparent),
#    conversation_cancel parity, observe acceptsSend/closedAt, spawn slot turnover,
#    send target-closed capability-aware receipts, & host max-active-children hygiene
# ==============================================================================


def test_model_tools_close_cancel_observe_spawn_send_e2e(tmp_path: Path) -> None:
    async def run() -> None:
        g_entered = asyncio.Event()
        g_never = asyncio.Event()

        class ToolDriverProto:
            async def stream(self, req: dict[str, Any]):
                msgs = req["payload"]["messages"]
                u_idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
                last_u = msgs[u_idx]["content"]
                tail_tools = [m for m in msgs[u_idx + 1 :] if m["role"] == "tool"]
                if "G_WAIT" in last_u:
                    g_entered.set()
                    await g_never.wait()
                if tail_tools:
                    last_t = tail_tools[-1]
                    yield {"type": "result", "text": last_t["content"], "blocks": [{"type": "text", "text": last_t["content"]}], "stop": "stop", "usage": {"input": 5, "output": 5}}
                    return
                if last_u.startswith("CALL:"):
                    spec = json.loads(last_u[5:])
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{"id": "tc1", "name": spec["name"], "arguments": json.dumps(spec["args"])}],
                        "usage": {"input": 5, "output": 5},
                    }
                    return
                yield {"type": "result", "text": "ack", "blocks": [{"type": "text", "text": "ack"}], "stop": "stop", "usage": {"input": 5, "output": 5}}

        p_root = define_profile(
            id="root",
            instructions="Root",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["pers", "eph", "leaf"], "maxDepth": 3, "maxOpenChildren": 1},
        )
        p_pers = define_profile(
            id="pers",
            instructions="Pers",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["pers", "eph"], "maxDepth": 2, "maxOpenChildren": 2},
        )
        p_eph = define_profile(
            id="eph",
            instructions="Eph",
            models={"default": "prov/fast"},
            retention="ephemeral",
            delegation={"allowedProfiles": ["pers"], "maxDepth": 1, "maxOpenChildren": 2},
        )
        p_leaf = define_profile(
            id="leaf",
            instructions="Leaf",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": [], "maxDepth": 0, "maxOpenChildren": 0, "allowCommunication": True},
        )

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[p_root, p_pers, p_eph, p_leaf],
            providers=[DEFAULT_PROVIDER],
            protocol=ToolDriverProto(),
        )
        try:
            sess = await srv.create_session(profile_id="root")

            # 1. Spawn persistent C1 -> returns acceptsSend=True; second spawn hits max-active-children (slot=1)
            await sess.submit("CALL:" + json.dumps({"name": "conversation_spawn", "args": {"profileId": "pers", "conversationId": "C1"}}))
            await sess.when_idle(timeout_s=5.0)
            spawn_r = json.loads(sess.turns("main")[-1]["output"])
            assert spawn_r["conversationId"] == "C1" and spawn_r["acceptsSend"] is True

            # Host API max-active-children leaks ZERO model tool names!
            with pytest.raises(ServiceError) as exc_host_mac:
                await sess.create_conversation(profile_id="pers", parent_id="main", conversation_id="C_HOST_FAIL")
            assert exc_host_mac.value.code == "max-open-children" and exc_host_mac.value.status == 409
            assert "conversation_terminate" not in json.dumps(exc_host_mac.value.details or {})

            # Model conversation_spawn max-active-children recommends conversation_close in error.message!
            await sess.submit("CALL:" + json.dumps({"name": "conversation_spawn", "args": {"profileId": "pers", "conversationId": "C_MOD_FAIL"}}))
            await sess.when_idle(timeout_s=5.0)
            mac_receipt = json.loads(sess.turns("main")[-1]["output"])
            assert mac_receipt["error"]["code"] == "max-open-children"
            assert "conversation_terminate" in mac_receipt["error"]["message"]
            assert "hint" not in mac_receipt["error"]["details"]

            # 2. Strict conversation_close argument checks (additionalProperties: false, non-empty str, NO .strip()!)
            for bad_args in (
                {"targetId": "C1", "extra": True},
                {"targetId": ""},
                {"targetId": 123},
                {},
            ):
                await sess.submit("CALL:" + json.dumps({"name": "conversation_terminate", "args": bad_args}))
                await sess.when_idle(timeout_s=5.0)
                err_r = json.loads(sess.turns("main")[-1]["output"])
                assert err_r["error"]["code"] == "invalid-arguments"

            # Whitespace-padded targetId MUST NOT be stripped -> 404 conversation-not-found!
            await sess.submit("CALL:" + json.dumps({"name": "conversation_terminate", "args": {"targetId": " C1 "}}))
            await sess.when_idle(timeout_s=5.0)
            ws_err = json.loads(sess.turns("main")[-1]["output"])
            assert ws_err["error"]["code"] == "conversation-not-found"
            assert sess.conversations.get("C1").record()["lifecycle"] != "closed"

            # 3. conversation_observe exposes acceptsSend=True for idle/paused, and acceptsSend=False + closedAt when closed
            await sess.submit("CALL:" + json.dumps({"name": "conversation_observe", "args": {"conversationIds": ["C1"]}}))
            await sess.when_idle(timeout_s=5.0)
            obs_open = json.loads(sess.turns("main")[-1]["output"])
            assert obs_open["conversations"][0]["acceptsSend"] is True
            assert "closedAt" not in obs_open["conversations"][0]

            # 4. Build C1 -> E_MID (closed ephemeral) -> G1 (active persistent)
            h_emid = await sess.create_conversation(profile_id="eph", parent_id="C1", conversation_id="E_MID")
            h_g1 = await sess.create_conversation(profile_id="pers", parent_id="E_MID", conversation_id="G1")
            await h_emid.submit("close e_mid")
            await sess.when_idle(timeout_s=5.0)
            assert h_emid.record()["lifecycle"] == "closed"

            # conversation_cancel on E_MID penetrates closed E_MID to cancel active G1, WITHOUT closing persistent G1!
            await h_g1.submit("G_WAIT")
            await asyncio.wait_for(g_entered.wait(), timeout=5.0)
            await sess.submit("CALL:" + json.dumps({"name": "conversation_cancel", "args": {"targetId": "E_MID"}}))
            await sess.when_idle(timeout_s=5.0)
            assert h_g1.record()["lifecycle"] == "idle"
            assert h_g1.turns()[-1]["status"] == "cancelled"

            # conversation_close on already-closed E_MID with open persistent child G1 -> closedSubtreeCount=1, alreadyClosed=False!
            await sess.submit("CALL:" + json.dumps({"name": "conversation_terminate", "args": {"targetId": "E_MID"}}))
            await sess.when_idle(timeout_s=5.0)
            cl_emid = json.loads(sess.turns("main")[-1]["output"])
            assert cl_emid["lifecycle"] == "closed"
            assert cl_emid["closedSubtreeCount"] == 1
            assert cl_emid["alreadyClosed"] is False
            assert h_g1.record()["lifecycle"] == "closed"

            # Second conversation_close on E_MID -> idempotent closedSubtreeCount=0, alreadyClosed=True!
            await sess.submit("CALL:" + json.dumps({"name": "conversation_terminate", "args": {"targetId": "E_MID"}}))
            await sess.when_idle(timeout_s=5.0)
            cl_idem = json.loads(sess.turns("main")[-1]["output"])
            assert cl_idem["closedSubtreeCount"] == 0 and cl_idem["alreadyClosed"] is True

            # 5. Close C1 -> releases slot=1; spawn leaf L1 succeeds!
            await sess.submit("CALL:" + json.dumps({"name": "conversation_terminate", "args": {"targetId": "C1"}}))
            await sess.when_idle(timeout_s=5.0)
            cl_c1 = json.loads(sess.turns("main")[-1]["output"])
            assert cl_c1["closedSubtreeCount"] == 1 and cl_c1["alreadyClosed"] is False

            await sess.submit("CALL:" + json.dumps({"name": "conversation_observe", "args": {"conversationIds": ["C1"]}}))
            await sess.when_idle(timeout_s=5.0)
            obs_closed = json.loads(sess.turns("main")[-1]["output"])
            assert obs_closed["conversations"][0]["acceptsSend"] is False
            assert isinstance(obs_closed["conversations"][0].get("closedAt"), str)

            # 6. conversation_send to closed C1:
            #    - Root (canSpawn=True): pure details (no hint) + message mentions BOTH ask & spawn
            #    - Leaf L1 (canSpawn=False): pure details (no hint) + message mentions ONLY ask (NEVER spawn!)
            await sess.submit("CALL:" + json.dumps({"name": "conversation_send", "args": {"targetId": "C1", "content": "ping"}}))
            await sess.when_idle(timeout_s=5.0)
            send_root_err = json.loads(sess.turns("main")[-1]["output"])["error"]
            assert send_root_err["code"] == "target-closed"
            assert set(send_root_err["details"]) == {"conversationId", "retention", "canAsk", "closedAt"}
            assert send_root_err["details"]["canAsk"] is True
            assert "conversation_ask" in send_root_err["message"] and "conversation_spawn" in send_root_err["message"]

            await sess.submit("CALL:" + json.dumps({"name": "conversation_spawn", "args": {"profileId": "leaf", "conversationId": "L1"}}))
            await sess.when_idle(timeout_s=5.0)
            h_l1 = sess.conversations.get("L1")
            await h_l1.submit("CALL:" + json.dumps({"name": "conversation_send", "args": {"targetId": "C1", "content": "ping"}}))
            await sess.when_idle(timeout_s=5.0)
            send_leaf_err = json.loads(h_l1.turns()[-1]["output"])["error"]
            assert send_leaf_err["code"] == "target-closed"
            assert "hint" not in send_leaf_err["details"]
            assert "conversation_ask" in send_leaf_err["message"]
            assert "conversation_spawn" not in send_leaf_err["message"]

            # 7. Atomic reparent descendant isolation: A spawns X, host reparents X under B -> A fails 403 not-descendant, B succeeds!
            await h_l1.terminate()
            h_a = await sess.create_conversation(profile_id="pers", parent_id="main", conversation_id="A")
            # Temporarily relax main maxActiveChildren via update_surface so main can hold A and B
            p_root_2 = define_profile(
                id="root",
                instructions="Root",
                models={"default": "prov/fast"},
                delegation={"allowedProfiles": ["pers", "eph", "leaf"], "maxDepth": 3, "maxOpenChildren": 4},
            )
            await srv.update_surface(profiles=[p_root_2, p_pers, p_eph, p_leaf])
            h_b = await sess.create_conversation(profile_id="pers", parent_id="main", conversation_id="B")
            await sess.create_conversation(profile_id="pers", parent_id="A", conversation_id="X")
            await sess.conversations.reparent("X", "B")

            await h_a.submit("CALL:" + json.dumps({"name": "conversation_terminate", "args": {"targetId": "X"}}))
            await sess.when_idle(timeout_s=5.0)
            assert json.loads(h_a.turns()[-1]["output"])["error"]["code"] == "not-descendant"

            await h_b.submit("CALL:" + json.dumps({"name": "conversation_terminate", "args": {"targetId": "X"}}))
            await sess.when_idle(timeout_s=5.0)
            b_res = json.loads(h_b.turns()[-1]["output"])
            assert b_res["lifecycle"] == "closed" and b_res["closedSubtreeCount"] == 1

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 7. Review R1 Regressions (P1-1, P1-2, P2-3):
#    - Compactor cancel_conversation / run_manual preemption waits for teardown before pop
#    - recover_session & pair_unpaired_calls_locked respect _closing_conversations barrier
#    - ephemeral auto-close stops detached background tasks
#    - conversation_send targeting a conversation in _closing_conversations (no closedAt/hint)
#    - rewind() preserves session:meta.rootConversationId across branch fork
# ==============================================================================


def test_review_r1_compactor_teardown_recovery_barrier_ephemeral_bg_and_rewind(tmp_path: Path) -> None:
    async def run() -> None:
        from solaris_agent.records.conversation import message_change, turn_change
        from solaris_agent.runtime.execution.recovery import pair_unpaired_calls_locked
        from solaris_agent.runtime.tools.records import call_change

        # ------------------------------------------------------------------
        # (A) P1-1: compactor.cancel_conversation & run_manual keep _in_flight[cid]
        #     until task.done(), so is_running(cid) stays True and concurrent close() waits!
        # ------------------------------------------------------------------
        p_root = define_profile(
            id="root",
            instructions="Root",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["pers"], "maxDepth": 2, "maxOpenChildren": 4},
            context={"compaction": {}},
        )
        p_pers = define_profile(
            id="pers",
            instructions="Pers",
            models={"default": "prov/fast"},
            context={"compaction": {}},
        )

        srv_a = create_agent_server(
            data_dir=tmp_path / "comp",
            profiles=[p_root, p_pers],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(),
        )
        try:
            sess_a = await srv_a.create_session(profile_id="root")
            h_c1 = await sess_a.create_conversation(profile_id="pers", parent_id="main", conversation_id="C1")
            h_c2 = await sess_a.create_conversation(profile_id="pers", parent_id="main", conversation_id="C2")

            comp_started = asyncio.Event()
            teardown_entered = asyncio.Event()
            release_teardown = asyncio.Event()

            orig_exec = sess_a.compactor._execute_once

            async def _slow_cancel_exec(host: Any, cid: str, **kwargs: Any) -> dict[str, Any] | None:
                if cid == "C1":
                    comp_started.set()
                    try:
                        await asyncio.sleep(60)
                    except asyncio.CancelledError:
                        teardown_entered.set()
                        await release_teardown.wait()
                        raise
                return await orig_exec(host, cid, **kwargs)

            sess_a.compactor._execute_once = _slow_cancel_exec  # type: ignore[method-assign]
            sess_a.compactor.trigger_background(sess_a, "C1")
            await asyncio.wait_for(comp_started.wait(), timeout=5.0)
            assert sess_a.compactor.is_running("C1") is True

            # Launch close("C1") #1 -> triggers cancel_conversation("C1") and blocks in teardown
            close1 = asyncio.create_task(sess_a.conversations.terminate("C1"))
            await asyncio.wait_for(teardown_entered.wait(), timeout=5.0)
            # Entry MUST remain in _in_flight while teardown is running!
            assert sess_a.compactor.is_running("C1") is True
            assert h_c1.record()["lifecycle"] != "closed"

            # Concurrent close("C1") #2 MUST ALSO see is_running("C1") == True and wait for teardown!
            close2 = asyncio.create_task(sess_a.conversations.terminate("C1"))
            await asyncio.sleep(0.05)
            assert not close1.done() and not close2.done()
            assert sess_a.compactor.is_running("C1") is True
            assert h_c1.record()["lifecycle"] != "closed"

            release_teardown.set()
            await asyncio.gather(close1, close2)
            assert sess_a.compactor.is_running("C1") is False
            assert h_c1.record()["lifecycle"] == "closed"

            # Also verify run_manual preemption keeps is_running("C2") True during background teardown!
            c2_bg_started = asyncio.Event()
            c2_td_entered = asyncio.Event()
            c2_td_release = asyncio.Event()
            c2_manual_ran = asyncio.Event()

            async def _preempt_exec(host: Any, cid: str, **kwargs: Any) -> dict[str, Any] | None:
                if cid == "C2" and kwargs.get("trigger") == "background":
                    c2_bg_started.set()
                    try:
                        await asyncio.sleep(60)
                    except asyncio.CancelledError:
                        c2_td_entered.set()
                        await c2_td_release.wait()
                        raise
                if cid == "C2" and kwargs.get("trigger") == "manual":
                    c2_manual_ran.set()
                    return None
                return None

            sess_a.compactor._execute_once = _preempt_exec  # type: ignore[method-assign]
            sess_a.compactor.trigger_background(sess_a, "C2")
            await asyncio.wait_for(c2_bg_started.wait(), timeout=5.0)
            manual_task = asyncio.create_task(sess_a.compact("C2", focus="keep recent"))
            await asyncio.wait_for(c2_td_entered.wait(), timeout=5.0)
            assert sess_a.compactor.is_running("C2") is True
            c2_td_release.set()
            await manual_task
            assert c2_manual_ran.is_set()
            assert sess_a.compactor.is_running("C2") is False

            await sess_a.close()
        finally:
            await srv_a.close()

        # ------------------------------------------------------------------
        # (B) P1-2: recover_session & pair_unpaired_calls_locked skip conversations
        #     held in _closing_conversations (even when driver is not running).
        # ------------------------------------------------------------------
        srv_b = create_agent_server(
            data_dir=tmp_path / "rec",
            profiles=[p_root, p_pers],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(),
        )
        try:
            sess_b = await srv_b.create_session(profile_id="root")
            h_rc = await sess_b.create_conversation(profile_id="pers", parent_id="main", conversation_id="RC1")
            stamp = now()
            rc_conv = dict(sess_b.get_conversation("RC1"))
            rc_conv["lifecycle"] = "active"
            rc_conv["messageCount"] = 1
            sess_b.commit_changes([
                conversation_change(rc_conv),
                turn_change({
                    "turnId": "t_rc1",
                    "conversationId": "RC1",
                    "requestId": "req_rc1",
                    "status": "running",
                    "createdAt": stamp,
                }),
                message_change("RC1", {
                    "index": 0,
                    "role": "assistant",
                    "content": "",
                    "toolCalls": [{"id": "tc_rc1", "callRef": "cref_rc1", "name": "dummy", "arguments": "{}"}],
                    "turnId": "t_rc1",
                    "requestId": "req_rc1",
                    "createdAt": stamp,
                }),
                call_change({
                    "callRef": "cref_rc1",
                    "callId": "tc_rc1",
                    "conversationId": "RC1",
                    "name": "dummy",
                    "status": "running",
                    "dispatchStarted": True,
                    "turnId": "t_rc1",
                    "requestId": "req_rc1",
                    "createdAt": stamp,
                }),
                attempt_change({
                    "requestRef": "req_att_rc1",
                    "number": 1,
                    "status": "pending",
                    "conversationId": "RC1",
                    "purpose": "turn",
                    "model": "prov/fast",
                    "createdAt": stamp,
                }),
            ])
            # Driver for RC1 is NOT running; hold RC1 inside _closing_conversations barrier!
            assert "RC1" not in sess_b.drivers or not sess_b.drivers["RC1"].is_running
            sess_b._closing_conversations["RC1"] = 1
            try:
                rec_res = await sess_b.recover()
                assert rec_res["recoveredConversations"] == []
                assert sess_b._journal.records["conv:RC1:turn:t_rc1"]["status"] == "running"
                assert sess_b._journal.records["call:cref_rc1"]["status"] == "running"
                assert sess_b._journal.records["attempt:req_att_rc1:1"]["status"] == "pending"
                assert sess_b.get_conversation("RC1")["messageCount"] == 1

                # Direct pair_unpaired_calls_locked MUST also be a no-op while closing!
                await sess_b.run_with_commit_lock(
                    lambda: pair_unpaired_calls_locked(sess_b, "RC1", "t_rc1", "req_rc1")
                )
                assert sess_b.get_conversation("RC1")["messageCount"] == 1
            finally:
                sess_b._closing_conversations.pop("RC1", None)

            # Once released, terminate("RC1") settles RC1 cleanly to cancelled (never interrupted-by-crash!)
            await h_rc.terminate()
            assert h_rc.record()["lifecycle"] == "closed"
            assert sess_b._journal.records["conv:RC1:turn:t_rc1"]["status"] == "cancelled"
            assert sess_b._journal.records["attempt:req_att_rc1:1"]["status"] == "cancelled"
            assert point_ready(sess_b._journal.records) is True
            await sess_b.close()
        finally:
            await srv_b.close()

        # ------------------------------------------------------------------
        # (C) P2-3 #1: ephemeral auto-close stops detached background tasks
        # ------------------------------------------------------------------
        eph_bg_started = asyncio.Event()
        eph_bg_cancelled = asyncio.Event()

        async def _eph_bg_exec(_a: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            eph_bg_started.set()
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                eph_bg_cancelled.set()
                raise
            return {"never": True}

        eph_bg_tool = define_tool(
            name="eph_bg_svc",
            description="Detached background service on ephemeral worker",
            parameters={"type": "object"},
            background={"foregroundTimeoutMs": 100, "maxLifetimeMs": 60_000, "allowDetach": True},
            execute=_eph_bg_exec,
        )

        class EphBgProto:
            async def stream(self, req: dict[str, Any]):
                msgs = req["payload"]["messages"]
                tool_msgs = [m for m in msgs if m["role"] == "tool"]
                if len(tool_msgs) == 0:
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{"id": "ebg1", "name": "eph_bg_svc", "arguments": "{}"}],
                        "usage": {"input": 5, "output": 5},
                    }
                    return
                if len(tool_msgs) == 1:
                    bg_rc = json.loads(tool_msgs[0]["content"])
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [
                            {
                                "id": "edt1",
                                "name": "background_task",
                                "arguments": json.dumps({"action": "detach", "taskId": bg_rc["taskId"]}),
                            }
                        ],
                        "usage": {"input": 5, "output": 5},
                    }
                    return
                yield {
                    "type": "result",
                    "text": "ephemeral complete",
                    "blocks": [{"type": "text", "text": "ephemeral complete"}],
                    "stop": "stop",
                    "usage": {"input": 5, "output": 5},
                }

        p_root_bg = define_profile(
            id="root",
            instructions="Root",
            models={"default": "prov/fast"},
            tools=["eph_bg_svc"],
            delegation={"allowedProfiles": ["eph_bg"], "maxDepth": 2, "maxOpenChildren": 2},
        )
        p_eph_bg = define_profile(
            id="eph_bg",
            instructions="Ephemeral with bg",
            models={"default": "prov/fast"},
            tools=["eph_bg_svc"],
            retention="ephemeral",
        )
        srv_c = create_agent_server(
            data_dir=tmp_path / "eph_bg",
            profiles=[p_root_bg, p_eph_bg],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[eph_bg_tool],
            protocol=EphBgProto(),
        )
        try:
            sess_c = await srv_c.create_session(profile_id="root")
            h_ebg = await sess_c.create_conversation(profile_id="eph_bg", parent_id="main", conversation_id="EBG1")
            await h_ebg.submit("start and detach then complete")
            await asyncio.wait_for(eph_bg_started.wait(), timeout=5.0)
            await sess_c.when_idle(timeout_s=5.0)
            assert h_ebg.record()["lifecycle"] == "closed"
            assert eph_bg_cancelled.is_set()
            assert sess_c.background_tasks.list_views("EBG1") == []
            await sess_c.close()
        finally:
            await srv_c.close()

        # ------------------------------------------------------------------
        # (D) P2-3 #2 & #3:
        #     - conversation_send targeting a conversation in _closing_conversations
        #       returns 409 target-closed with {conversationId, retention, canAsk: True}
        #       and NO closedAt / NO hint.
        #     - rewind() preserves session:meta.rootConversationId across branch fork.
        # ------------------------------------------------------------------
        class SendCallProto:
            async def stream(self, req: dict[str, Any]):
                msgs = req["payload"]["messages"]
                u_idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
                last_u = msgs[u_idx]["content"]
                tail_tools = [m for m in msgs[u_idx + 1 :] if m["role"] == "tool"]
                if tail_tools:
                    txt = tail_tools[-1]["content"]
                    yield {"type": "result", "text": txt, "blocks": [{"type": "text", "text": txt}], "stop": "stop", "usage": {"input": 5, "output": 5}}
                    return
                if last_u.startswith("SEND:"):
                    tid = last_u.split(":", 1)[1]
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{"id": "s1", "name": "conversation_send", "arguments": json.dumps({"targetId": tid, "content": "hi"})}],
                        "usage": {"input": 5, "output": 5},
                    }
                    return
                yield {"type": "result", "text": "ok", "blocks": [{"type": "text", "text": "ok"}], "stop": "stop", "usage": {"input": 5, "output": 5}}

        srv_d = create_agent_server(
            data_dir=tmp_path / "send_rewind",
            profiles=[p_root, p_pers],
            providers=[DEFAULT_PROVIDER],
            protocol=SendCallProto(),
        )
        try:
            sess_d = await srv_d.create_session(profile_id="root")
            await sess_d.create_conversation(profile_id="pers", parent_id="main", conversation_id="T_CLOSING")

            # Hold T_CLOSING inside _closing_conversations while lifecycle is still "idle" (no closedAt yet!)
            sess_d._closing_conversations["T_CLOSING"] = 1
            try:
                await sess_d.submit("SEND:T_CLOSING")
                main_task = sess_d.drivers["main"]._turn_task
                assert main_task is not None
                await asyncio.wait_for(asyncio.shield(main_task), timeout=5.0)
                send_err = json.loads(sess_d.turns("main")[-1]["output"])["error"]
                assert send_err["code"] == "target-closed"
                assert send_err["details"] == {
                    "conversationId": "T_CLOSING",
                    "retention": "persistent",
                    "canAsk": True,
                }
                assert "closedAt" not in send_err["details"]
                assert "hint" not in send_err["details"]
            finally:
                sess_d._closing_conversations.pop("T_CLOSING", None)
                sess_d.notify_state_change()

            # Rewind preserves session:meta.rootConversationId across branch fork (for both default "main" and custom root)!
            await sess_d.submit("turn 1")
            await sess_d.when_idle(timeout_s=5.0)
            sp_main = sess_d.safe_points()[-1]["pointId"]
            await sess_d.submit("turn 2")
            await sess_d.when_idle(timeout_s=5.0)
            rw_main = await sess_d.rewind(point_id=sp_main)
            assert rw_main["branchId"] != "main"
            assert sess_d._journal.records[SESSION_META_KEY]["rootConversationId"] == "main"
            assert sess_d.root_conversation_id() == "main"
            with pytest.raises(ServiceError) as exc_rw_main:
                await sess_d.conversations.terminate("main")
            assert exc_rw_main.value.code == "cannot-close-root"

            # Also verify a custom rootConversationId persisted before sp_custom survives rewind across branch fork!
            await sess_d.create_conversation(profile_id="pers", parent_id=None, conversation_id="custom_root")
            meta_custom = dict(sess_d._journal.records[SESSION_META_KEY])
            meta_custom["rootConversationId"] = "custom_root"
            sess_d.commit_with_timeline_point([session_meta_change(meta_custom)], kind="conversation-turn")
            sp_custom = sess_d.safe_points()[-1]["pointId"]
            await sess_d.submit("turn after custom root")
            await sess_d.when_idle(timeout_s=5.0)

            rw_custom = await sess_d.rewind(point_id=sp_custom)
            assert rw_custom["branchId"] != rw_main["branchId"]
            assert sess_d._journal.records[SESSION_META_KEY]["rootConversationId"] == "custom_root"
            assert sess_d.root_conversation_id() == "custom_root"
            with pytest.raises(ServiceError) as exc_rw_custom:
                await sess_d.conversations.terminate("custom_root")
            assert exc_rw_custom.value.code == "cannot-close-root"

            await sess_d.close()
        finally:
            await srv_d.close()

    asyncio.run(run())
