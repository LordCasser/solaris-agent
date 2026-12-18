"""Adversarial & contract tests for Solaris Agent v0.10.0:
- O(working_set) lazy prefix open, v6 derived index & SecondaryMetaIndex
- O(1) shallow responseRef hydration (<= 2 journal lines + <= 1 artifact, zero request.messages cascade)
- Indexed reads: messages_page (4 modes + compact UTF-8 JSON max_bytes + gapless around + 1-item floor),
  tool_facts_by_refs (max 256, dedup, scope, frozen branch, 503 artifact-unavailable),
  message_summaries (0 body preads, image-only contentBytes=0, tool.createdAt=None, Unicode scalar truncation)
- Tombstone rewind frozen-branch equivalence WITH and WITHOUT index/
- Non-blocking asyncio.to_thread lifecycle, concurrent idempotent open, strict CancelledError lock-release ordering,
  and fork_readers delete protection
- Fault-tolerant list_session_summaries() and 100% lock-free pinned-fd inspect_session() across both storage layouts.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
from pathlib import Path
import shutil
import threading
import time
from typing import Any
from unittest import mock

import pytest

from solaris_agent import (
    SESSION_SCHEMA_VERSION,
    ServiceError,
    SessionInspector,
    StorageOptions,
    ToolGroupUpdate,
    __version__,
    create_agent_server,
    define_profile,
    define_tool,
)
from solaris_agent.observation.views import project_last_response
from solaris_agent.runtime.tools.evidence import has_own_persisted_artifacts
from solaris_agent.storage import journal_index
from solaris_agent.storage.journal import Journal
from solaris_agent.surface.tool_pool import (
    derive_admitted_deferred_tools,
    find_last_announced_tool_pool,
)

DEFAULT_PROVIDER = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "k"},
    "models": [
        {
            "id": "fast",
            "contextTokens": 65536,
            "maxOutputTokens": 4096,
            "inputModalities": ["text", "image"],
        }
    ],
}


class ScriptProtocol:
    """Deterministic scripted mock protocol supporting dynamic response factories."""

    def __init__(self, script: list[dict[str, Any]] | Any) -> None:
        self._script = script
        self.calls = 0

    async def stream(self, req: dict[str, Any]):
        idx = self.calls
        self.calls += 1
        if callable(self._script):
            item = self._script(idx, req)
        else:
            item = self._script[idx] if idx < len(self._script) else {"text": f"ok-{idx}", "stop": "stop"}
        text = item.get("text", "")
        blocks = item.get("blocks")
        if blocks is None:
            blocks = [{"type": "text", "text": text}] if text else []
        yield {
            "type": "result",
            "text": text,
            "blocks": blocks,
            "stop": item.get("stop", "stop"),
            **({"toolCalls": item["toolCalls"]} if item.get("toolCalls") else {}),
            "usage": item.get("usage", {"input": 20, "output": 10}),
        }


def _make_evidence_tool(name: str = "emit_data") -> Any:
    return define_tool(
        name=name,
        description="Emit structured tool payload (small or large external artifact).",
        usage_prompt="Emit payload.",
        parameters={
            "type": "object",
            "properties": {
                "tag": {"type": "string"},
                "size": {"type": "integer"},
            },
            "required": ["tag"],
        },
        execute=lambda args, _ctx: {
            "tag": str(args["tag"]),
            "body": "E" * int(args.get("size", 16)),
        },
    )


def _compact_utf8_len(obj: Any) -> int:
    return len(json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


# ==============================================================================
# 1. 100+ Turn Warm Lazy Open, v6 Index Format, Shallow responseRef O(1) Pread,
#    Zero Full-History Scans, Cold Equivalence, Index Corruption & Mid-File Tamper
# ==============================================================================


def test_v0_10_0_warm_lazy_open_100_turns_response_ref_o1_pread_and_cold_equivalence(tmp_path: Path):
    assert __version__ == "2.0.0"
    assert SESSION_SCHEMA_VERSION == 8

    async def run() -> None:
        data_dir = tmp_path / "vol100"
        emit_tool = _make_evidence_tool("emit_data")
        deferred_tool = define_tool(
            name="deferred_echo",
            kind="mcp",
            description="Deferred echo tool.",
            usage_prompt="Echo text.",
            parameters={"type": "object", "properties": {"x": {"type": "string"}}},
            execute=lambda args, _ctx: {"x": args.get("x", "")},
        )
        profile = define_profile(
            id="main",
            instructions="Long history test.",
            models={"default": "prov/fast"},
            tools=["emit_data"],
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "deferred"},
        )

        # Build 102 turns:
        # Turn 0: search_tools (admits deferred_echo) + emit_data (large 20 KiB external evidence) -> large >9 KiB responseRef reply
        # Turns 1..101: every 5th turn has a >9 KiB response body (external responseRef artifact); all turns have responseRef
        big_reply_prefix = "BIG_REPLY_"

        def _script(call_idx: int, _req: dict[str, Any]) -> dict[str, Any]:
            if call_idx == 0:
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "st1", "name": "search_tools", "arguments": json.dumps({"query": "deferred_echo"})},
                        {"id": "ev1", "name": "emit_data", "arguments": json.dumps({"tag": "big-ev", "size": 20_000})},
                    ],
                }
            if call_idx == 1:
                return {"text": f"{big_reply_prefix}0_" + ("R" * 9500), "stop": "stop"}
            turn_no = call_idx - 1
            if turn_no % 5 == 0 or turn_no == 101:
                return {"text": f"{big_reply_prefix}{turn_no}_" + ("Z" * 9500), "stop": "stop"}
            return {"text": f"short-reply-{turn_no}", "stop": "stop"}

        big_provider = {
            **DEFAULT_PROVIDER,
            "models": [
                {**m, "contextTokens": 256_000} if m["id"] == "fast" else dict(m)
                for m in DEFAULT_PROVIDER["models"]
            ],
        }
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[profile],
            providers=[big_provider],
            registered_tools=[emit_tool],
            tool_groups={"mcp:ext": ToolGroupUpdate(tools=[deferred_tool], delivery="deferred")},
            protocol=ScriptProtocol(_script),
        )
        try:
            sess = await srv.create_session(session_id="S100", profile_id="main", metadata={"suite": "v010"})
            for i in range(102):
                await sess.submit(f"user prompt #{i}")
                await sess.when_idle(timeout_s=10.0)

            # Confirm an external evidence artifact was created in turn 0
            ev_ref = next(f["artifactRef"] for f in sess.tool_facts() if "artifactRef" in f)
            assert len(ev_ref) == 64

            # Trigger an explicit publish & close (multiple generations created during 102 turns!)
            await sess.close()

            s_dir = data_dir / "sessions" / "S100"
            idx_dir = s_dir / "index"
            manifest_path = idx_dir / "manifest.json"
            assert manifest_path.is_file()
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

            # Verify v7 unified manifest schema (NO dead v1 channel!)
            assert manifest["indexVersion"] == 10
            assert manifest["verification"]["family"] == "journal-v8-meta"
            assert manifest["session"]["sessionId"] == "S100"
            assert manifest["session"]["schemaVersion"] == 8
            assert "channel" not in manifest
            assert manifest["summary"]["foregroundConversationId"] == "main"
            assert manifest["summary"]["conversationMessageCounts"]["main"] >= 204
            assert isinstance(manifest["summary"]["updatedAt"], str) and manifest["summary"]["updatedAt"]

            # Verify cleanup_generations retained at most 2 generations (and 2 when >= 2 published)
            g_files = sorted((idx_dir / "g").glob("*.idx"))
            assert 1 <= len(g_files) <= 2

            # Verify g/<gen>.idx structure: ordered [[id, digest], ...] pairs & 4 logical meta kinds
            active_idx = idx_dir / "g" / f"{manifest['index']['generation']}.idx"
            idx_lines = [json.loads(ln) for ln in active_idx.read_text(encoding="utf-8").splitlines() if ln.strip()]
            assert len(idx_lines) == manifest["frontier"]["seq"]
            has_msg_meta = False
            has_att_meta = False
            has_call_meta = False
            has_req_meta = False
            for row in idx_lines:
                assert isinstance(row["ids"], list)
                for pair in row["ids"]:
                    assert isinstance(pair, list) and len(pair) == 2
                meta = row.get("meta") or {}
                if meta.get("messages"):
                    has_msg_meta = True
                if meta.get("attempts"):
                    has_att_meta = True
                if meta.get("calls"):
                    has_call_meta = True
                if meta.get("requests"):
                    has_req_meta = True
            assert has_msg_meta and has_att_meta and has_call_meta and has_req_meta

            # Verify Windows-safe stat_signals comparison ignores ctimeNs when os.name == "nt"
            obs_stat = {"size": 100, "mtimeNs": 12345, "ctimeNs": 111}
            fake_manifest = {"frontier": {"mtimeNs": "12345", "ctimeNs": "999"}}
            with mock.patch.object(journal_index.os, "name", "nt"):
                assert journal_index._stat_signals_reject_reason(obs_stat, fake_manifest) is None
                assert journal_index._stat_signals_reject_reason(
                    {**obs_stat, "mtimeNs": 12346}, fake_manifest
                ) == journal_index.MTIME_CHANGED

            # ------------------------------------------------------------------
            # Warm open with read spy: assert NO read_bytes() and 0 full-history prefix preads!
            # ------------------------------------------------------------------
            frontier_offset = manifest["frontier"]["offset"]
            pread_ranges: list[tuple[int, int]] = []
            real_pos_read = journal_index._positioned_read
            real_read_bytes = Path.read_bytes

            def _spy_pos_read(fd: int, size: int, offset: int, lock: Any = None) -> bytes:
                pread_ranges.append((offset, size))
                return real_pos_read(fd, size, offset, lock)

            def _forbid_journal_read_bytes(self_p: Path, *args: Any, **kwargs: Any) -> bytes:
                if self_p.name == "journal.jsonl":
                    raise AssertionError("warm open MUST NEVER call read_bytes() on journal.jsonl")
                return real_read_bytes(self_p, *args, **kwargs)

            with (
                mock.patch.object(journal_index, "_positioned_read", side_effect=_spy_pos_read),
                mock.patch.object(Path, "read_bytes", _forbid_journal_read_bytes),
            ):
                warm_s = await srv.open_session("S100")
                assert warm_s._journal.fast is not None

                # Reset counter after open so we can verify both open-time AND query-time preads
                open_prefix_preads = warm_s._journal._prefix_pread_count
                # Open MUST NOT scan all 100+ historical messages (only working set: session:meta, binding, conv, taskboard)
                assert open_prefix_preads <= 6, f"too many prefix preads on warm open: {open_prefix_preads}"

                # Verify ZERO full-table dict(journal.records) / items() materialization across ALL hot paths + commits!
                from solaris_agent.storage.journal_codec import _LazyRecords

                def _forbid_full_items(self_map: Any) -> Any:
                    raise AssertionError("hot path or incremental commit MUST NEVER call records.items() / dict(records)")

                with mock.patch.object(_LazyRecords, "items", _forbid_full_items):
                    warm_s._journal._prefix_pread_count = 0
                    warm_view = warm_s.view()
                    warm_usage = warm_s.usage()
                    warm_activity = warm_s.activity()
                    warm_sp = warm_s.list_safe_points()
                    warm_summaries = warm_s.message_summaries(limit=300)
                    assert warm_summaries["totalMessages"] >= 204
                    ws = warm_s.watch()
                    assert ws is not None
                    ws.close()
                    await warm_s.recover()
                    assert has_own_persisted_artifacts(warm_s._journal.records, "main") is True
                    admitted = derive_admitted_deferred_tools(warm_s._journal, "main", {"deferred_echo"})
                    assert "deferred_echo" in admitted
                    last_pool = find_last_announced_tool_pool(warm_s._journal.records, "main")
                    assert isinstance(last_pool, dict) and "mcp:ext" in last_pool.get("groups", {})
                    last_resp = project_last_response(warm_s._journal.records, "main")
                    assert last_resp is not None and str(last_resp["output"]).startswith(f"{big_reply_prefix}101_")
                    # Daily hot paths MUST perform <= 4 prefix preads (0 for usage/summaries/safe_points/admitted/has_artifacts,
                    # at most 1-2 shallow reads for last_pool/last_response) — NEVER O(N)!
                    assert warm_s._journal._prefix_pread_count <= 4, (
                        f"hot paths triggered unexpected prefix preads: {warm_s._journal._prefix_pread_count}"
                    )

                    # messages_page(mode="latest", limit=1) on a >9 KiB responseRef message -> O(1) preads (<= 2 lines)!
                    warm_s._journal._prefix_pread_count = 0
                    latest_page = warm_s.messages_page({"mode": "latest", "limit": 1})
                    assert len(latest_page["items"]) == 1
                    assert latest_page["items"][0]["role"] == "assistant"
                    assert latest_page["items"][0]["content"].startswith(f"{big_reply_prefix}101_")
                    assert len(latest_page["items"][0]["content"]) > 9500
                    # Shallow read: 1 msg line + 1 request line (<= 2 journal line preads, ZERO request.messages cascade!)
                    assert warm_s._journal._prefix_pread_count <= 2, (
                        f"messages_page(limit=1) cascaded too many preads: {warm_s._journal._prefix_pread_count}"
                    )

                    # post_event(artifact_refs=...) & set_overrides & update_surface -> 0 full-table copies & 0 history scans!
                    warm_s._journal._prefix_pread_count = 0
                    ev_res = await warm_s.post_to_inbox(
                        source="ci",
                        content="check artifact ref",
                        artifact_refs=[ev_ref],
                        wake="never",
                    )
                    assert ev_res["status"] == "queued"
                    await warm_s.set_overrides({"toolGroups": {"mcp:ext": "enabled"}}, scope="session")
                    upd = await srv.update_surface(workspace_instructions="Updated WS without full scan")
                    assert upd["changed"] is True
                    await upd["retired"]
                    assert warm_s._journal._prefix_pread_count <= 2

                # Next-turn sampling uses Overlay (no full-history copy) and succeeds cleanly
                await warm_s.submit("turn 102 after warm open")
                await warm_s.when_idle(timeout_s=5.0)

                # Snapshot warm query outputs before cold equivalence test
                snap_view = warm_s.view()
                snap_usage = warm_s.usage()
                snap_activity = warm_s.activity()
                snap_sp = warm_s.list_safe_points()
                snap_summaries = warm_s.message_summaries(limit=500)
                snap_latest = warm_s.messages_page(mode="latest", limit=10)
                snap_around = warm_s.messages_page(mode="around", index=50, before=3, after=3)
                snap_tfs = warm_s.tool_facts()
                snap_batch = warm_s.tool_facts_by_refs([t["callRef"] for t in snap_tfs])
                await warm_s.close()

            # ------------------------------------------------------------------
            # Delete index/ completely -> cold reopen MUST be byte-for-byte identical!
            # ------------------------------------------------------------------
            shutil.rmtree(idx_dir)
            assert not idx_dir.exists()

            cold_s = await srv.open_session("S100")
            assert cold_s.view() == snap_view
            assert cold_s.usage() == snap_usage
            assert cold_s.activity() == snap_activity
            assert cold_s.list_safe_points() == snap_sp
            assert cold_s.message_summaries(limit=500) == snap_summaries
            assert cold_s.messages_page(mode="latest", limit=10) == snap_latest
            assert cold_s.messages_page(mode="around", index=50, before=3, after=3) == snap_around
            assert cold_s.tool_facts() == snap_tfs
            assert cold_s.tool_facts_by_refs([t["callRef"] for t in snap_tfs]) == snap_batch
            # Closing cold session rebuilds index/ automatically
            await cold_s.close()
            assert (idx_dir / "manifest.json").is_file()

            # ------------------------------------------------------------------
            # Corrupt index/ -> silent fallback to cold replay & clean rebuild on close
            # ------------------------------------------------------------------
            (idx_dir / "manifest.json").write_text("{corrupt-json", encoding="utf-8")
            rec_s = await srv.open_session("S100")
            assert rec_s.view() == snap_view
            await rec_s.close()
            rebuilt = json.loads((idx_dir / "manifest.json").read_text(encoding="utf-8"))
            assert rebuilt["indexVersion"] == 10

            # ------------------------------------------------------------------
            # Mid-file tamper (same file length!) -> on-demand pread raises 503 corrupt-session!
            # ------------------------------------------------------------------
            s_tamper = await srv.open_session("S100")
            assert s_tamper._journal.fast is not None
            # Find a historical mid-file message line offset from the index and flip one byte on disk!
            j_path = s_dir / "journal.jsonl"
            raw_bytes = bytearray(j_path.read_bytes())
            target_needle = b"short-reply-21"
            pos = raw_bytes.find(target_needle)
            assert pos > 0 and pos < frontier_offset
            raw_bytes[pos] = ord("X")  # exact same byte length!
            j_path.write_bytes(bytes(raw_bytes))

            # Locate message index for short-reply-21 from summaries (in-memory, 0 pread)
            matching_idx = next(
                item["index"]
                for item in s_tamper.message_summaries(limit=500)["items"]
                if item["preview"].startswith("short-reply-21")
            )
            with pytest.raises(ServiceError) as exc_tamper:
                s_tamper.messages_page(mode="around", index=matching_idx, before=0, after=0)
            assert exc_tamper.value.code == "corrupt-session"
            assert exc_tamper.value.status == 503
            # Restore original byte before closing so delete test runs cleanly
            raw_bytes[pos] = ord("s")
            j_path.write_bytes(bytes(raw_bytes))
            await s_tamper.close()

            # ------------------------------------------------------------------
            # Cold delete_session uses warm read-only index + point_ready_fast (0 full-history preads!)
            # ------------------------------------------------------------------
            del_reads: list[tuple[int, int]] = []
            real_pos_read_2 = journal_index._positioned_read

            def _spy_del_read(fd: int, size: int, offset: int, lock: Any = None) -> bytes:
                del_reads.append((offset, size))
                return real_pos_read_2(fd, size, offset, lock)

            with mock.patch.object(journal_index, "_positioned_read", side_effect=_spy_del_read):
                await srv.delete_session("S100")
            assert not s_dir.exists()
            # Only first-line check + frontier line check + working set (NOT 200+ lines!)
            assert len(del_reads) <= 16, f"cold delete_session performed too many preads: {len(del_reads)}"
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 2. messages_page (4 Modes, max_bytes, Gapless Around, 1-Item Floor,
#    hasOlder/hasNewer, Tombstone Rewind Frozen Branch With & Without Index)
# ==============================================================================


def test_v0_10_0_messages_page_four_modes_max_bytes_gapless_around_and_rewind_frozen_branch(tmp_path: Path):
    async def run() -> None:
        data_dir = tmp_path / "vol_mp"
        emit_tool = _make_evidence_tool("emit_data")
        child_profile = define_profile(
            id="worker",
            instructions="Worker.",
            models={"default": "prov/fast"},
            tools=["emit_data"],
        )
        main_profile = define_profile(
            id="main",
            instructions="Main.",
            models={"default": "prov/fast"},
            tools=["emit_data"],
            delegation={"maxDepth": 1, "maxOpenChildren": 4, "allowedProfiles": ["worker"]},
        )

        # Turn 0 (main): user -> assistant (reply 0)
        # Turn 1 (main): user -> emit_data (call A) -> big >9.5 KiB responseRef reply A
        # Child conv (child_a) created & 1 turn -> foreground switched to child_a
        # Rewind to safePoint after Turn 0!
        # Turn 1' on new branch B (main): user -> emit_data (call B) -> big >9.5 KiB responseRef reply B
        # Plus extra turns for paging tests
        reply_a = "BRANCH_A_BODY_" + ("A" * 9500)
        reply_b = "BRANCH_B_BODY_" + ("B" * 9500)
        proto = ScriptProtocol([
            {"text": "turn-0-reply-你好🎉", "stop": "stop"},
            {"text": "", "stop": "tools", "toolCalls": [{"id": "c_a", "name": "emit_data", "arguments": '{"tag":"A","size":20000}'}]},
            {"text": reply_a, "stop": "stop"},
            {"text": "child-a-reply", "stop": "stop"},
            # After rewind:
            {"text": "", "stop": "tools", "toolCalls": [{"id": "c_b", "name": "emit_data", "arguments": '{"tag":"B","size":20000}'}]},
            {"text": reply_b, "stop": "stop"},
            {"text": "turn-2-short", "stop": "stop"},
            {"text": "turn-3-HUGE-" + ("M" * 600), "stop": "stop"},
            {"text": "turn-4-tiny", "stop": "stop"},
            {"text": "turn-5-tiny", "stop": "stop"},
        ])

        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[main_profile, child_profile],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[emit_tool],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(session_id="S_MP", profile_id="main")

            # Empty conversation boundary check (0 messages)
            empty_p = sess.messages_page({"mode": "latest", "limit": 10})
            assert empty_p["totalMessages"] == 0
            assert empty_p["items"] == []
            assert empty_p["hasOlder"] is False and empty_p["hasNewer"] is False

            # Invalid argument checks -> 400 invalid-arguments
            bad_queries = [
                {"mode": "bogus"},
                {"mode": "latest", "limit": 0},
                {"mode": "latest", "limit": 501},
                {"mode": "latest", "index": 0},
                {"mode": "before", "index": -1, "limit": 5},
                {"mode": "after", "index": -2, "limit": 5},
                {"mode": "around", "index": 0, "before": -1, "after": 1},
                {"mode": "around", "index": 0, "before": 501, "after": 1},
                {"mode": "around", "index": 0, "before": 1, "after": 501},
                {"mode": "around", "index": 0, "before": 1, "after": 1, "limit": 5},
                {"mode": "latest", "limit": 5, "maxBytes": 0},
                {"mode": "latest", "limit": 5, "maxBytes": -10},
                {"mode": "latest", "limit": 5, "unknownField": 1},
            ]
            for q in bad_queries:
                with pytest.raises(ServiceError) as exc_bad:
                    sess.messages_page(q)
                assert exc_bad.value.code == "invalid-arguments", f"query={q}"
                assert exc_bad.value.status == 400

            # Unknown branch_id -> 404 branch-not-found (including list_safe_points!)
            with pytest.raises(ServiceError) as exc_br1:
                sess.messages_page(branch_id="no-such-branch")
            assert exc_br1.value.code == "branch-not-found" and exc_br1.value.status == 404
            with pytest.raises(ServiceError) as exc_br2:
                sess.list_safe_points(branch_id="no-such-branch")
            assert exc_br2.value.code == "branch-not-found" and exc_br2.value.status == 404
            with pytest.raises(ServiceError) as exc_cv:
                sess.messages_page(conversation_id="no-such-conv")
            assert exc_cv.value.code == "conversation-not-found" and exc_cv.value.status == 404

            # Turn 0
            await sess.submit("u0")
            await sess.when_idle(timeout_s=5.0)
            sp_after_t0 = sess.list_safe_points()["items"][-1]["pointId"]

            # Turn 1 on Branch A (writes tool call c_a + responseRef reply_a)
            await sess.submit("u1-branch-A")
            await sess.when_idle(timeout_s=5.0)
            branch_a_id = sess.view()["branch"]["branchId"]
            call_a_ref = sess.tool_facts()[-1]["callRef"]

            # Create child_a on Branch A and switch foreground to child_a
            child_a = await sess.create_conversation(
                profile_id="worker",
                parent_id="main",
                conversation_id="child_a",
            )
            await child_a.submit("child-a prompt")
            await sess.when_idle(timeout_s=5.0)
            await sess.conversations.set_foreground("child_a")
            assert sess.view()["foregroundConversationId"] == "child_a"

            # Rewind to safe point after Turn 0 -> writes None tombstones for Branch A msgs, call_a, child_a!
            rw_res = await sess.rewind(point_id=sp_after_t0)
            branch_b_id = rw_res["branchId"]
            assert branch_b_id != branch_a_id
            assert sess.view()["foregroundConversationId"] == "main"

            # Turn 1' on Branch B (rewrites msg indices 2..5 with reply_b & call_b) + turns 2..5
            for prompt in ("u1-branch-B", "u2-short", "u3-huge", "u4-tiny", "u5-tiny"):
                await sess.submit(prompt)
                await sess.when_idle(timeout_s=5.0)
            call_b_ref = sess.tool_facts()[-1]["callRef"]

            # ------------------------------------------------------------------
            # Verify 4 paging modes + exact max_bytes + gapless around + 1-item floor
            # ------------------------------------------------------------------
            all_main = sess.messages("main")
            total = len(all_main)
            assert total >= 12

            # Full reverse walk via latest + repeated before MUST reconstruct exact all_main
            walked: list[dict[str, Any]] = []
            page = sess.messages_page(mode="latest", limit=3, conversation_id="main")
            assert page["branchId"] == branch_b_id
            assert page["totalMessages"] == total
            assert page["hasNewer"] is False
            assert page["hasOlder"] is True
            walked = list(page["items"])
            while page["hasOlder"]:
                first_idx = page["items"][0]["index"]
                page = sess.messages_page(mode="before", index=first_idx, limit=3, conversation_id="main")
                assert [m["index"] for m in page["items"]] == sorted(m["index"] for m in page["items"])
                walked = list(page["items"]) + walked
            assert walked == all_main

            # Forward walk via after from index 0
            fwd = [all_main[0]]
            ap = sess.messages_page(mode="after", index=0, limit=4, conversation_id="main")
            assert ap["hasOlder"] is True
            fwd.extend(ap["items"])
            while ap["hasNewer"]:
                ap = sess.messages_page(mode="after", index=ap["items"][-1]["index"], limit=4, conversation_id="main")
                fwd.extend(ap["items"])
            assert fwd == all_main

            # Saturating empty-window boundary formulas
            p_before_0 = sess.messages_page(mode="before", index=0, limit=5, conversation_id="main")
            assert p_before_0["items"] == [] and p_before_0["hasOlder"] is False and p_before_0["hasNewer"] is True
            max_idx = all_main[-1]["index"]
            p_after_max = sess.messages_page(mode="after", index=max_idx, limit=5, conversation_id="main")
            assert p_after_max["items"] == [] and p_after_max["hasOlder"] is True and p_after_max["hasNewer"] is False
            p_around_high = sess.messages_page(mode="around", index=max_idx + 100, before=2, after=2, conversation_id="main")
            assert p_around_high["items"] == [] and p_around_high["hasOlder"] is True and p_around_high["hasNewer"] is False

            # 1-item progress floor: single anchor exceeds max_bytes=1 -> MUST return 1 item!
            floor_p = sess.messages_page(mode="latest", limit=5, max_bytes=1, conversation_id="main")
            assert len(floor_p["items"]) == 1
            assert floor_p["items"][0]["index"] == max_idx
            assert floor_p["hasOlder"] is True and floor_p["hasNewer"] is False

            # Gapless around with max_bytes:
            # Find the HUGE assistant message ("turn-3-HUGE-...") and anchor at the tiny user message right after it!
            huge_msg = next(m for m in all_main if "turn-3-HUGE-" in str(m.get("content", "")))
            anchor_idx = huge_msg["index"] + 1  # "u4-tiny"
            anchor_msg = all_main[anchor_idx]
            next_msg = all_main[anchor_idx + 1]  # "turn-4-tiny" (tiny!)
            # Set max_bytes so anchor + next WOULD fit, EXCEPT left neighbor (huge_msg, dist=1 left) exceeds budget!
            # Immediate-stop rule MUST stop at huge_msg and NOT skip left to add anchor+1 (no gap / consistent spiral)!
            budget = _compact_utf8_len(anchor_msg) + _compact_utf8_len(next_msg) + 20
            assert _compact_utf8_len(anchor_msg) + _compact_utf8_len(huge_msg) > budget
            around_p = sess.messages_page(
                mode="around",
                index=anchor_idx,
                before=2,
                after=2,
                max_bytes=budget,
                conversation_id="main",
            )
            assert [m["index"] for m in around_p["items"]] == [anchor_idx]
            assert around_p["hasOlder"] is True and around_p["hasNewer"] is True

            # Verify ConversationHandle.messages_page matches Session.messages_page
            main_h = sess.conversations.get("main")
            assert main_h.messages_page(mode="latest", limit=4) == sess.messages_page(
                mode="latest", limit=4, conversation_id="main"
            )

            # ------------------------------------------------------------------
            # Tombstone rewind frozen-branch isolation assertions (live, warm index, cold no-index)
            # ------------------------------------------------------------------
            def _assert_branch_isolation(target: Any) -> dict[str, Any]:
                # Default conversationId on frozen Branch A MUST resolve to Branch A's foreground ("child_a")!
                fa_default = target.messages_page(mode="latest", limit=10, branch_id=branch_a_id)
                assert fa_default["conversationId"] == "child_a"
                assert fa_default["branchId"] == branch_a_id
                assert any(m.get("content") == "child-a-reply" for m in fa_default["items"])

                # Active Branch B does NOT have child_a -> 404 conversation-not-found!
                with pytest.raises(ServiceError) as exc_no_child:
                    target.messages_page(mode="latest", limit=5, conversation_id="child_a")
                assert exc_no_child.value.code == "conversation-not-found" and exc_no_child.value.status == 404

                # Active Branch B main vs Frozen Branch A main at overwritten indices (responseRef big replies!)
                fa_main = target.messages_page(mode="latest", limit=20, conversation_id="main", branch_id=branch_a_id)
                fb_main = target.messages_page(mode="latest", limit=20, conversation_id="main", branch_id=branch_b_id)
                assert any(m.get("content") == reply_a for m in fa_main["items"])
                assert not any(m.get("content") == reply_b for m in fa_main["items"])
                assert any(m.get("content") == reply_b for m in fb_main["items"])
                assert not any(m.get("content") == reply_a for m in fb_main["items"])

                # message_summaries on both branches
                fa_sum = target.message_summaries(conversation_id="main", branch_id=branch_a_id)
                fb_sum = target.message_summaries(conversation_id="main", branch_id=branch_b_id)
                assert any(it["preview"].startswith("BRANCH_A_BODY_") for it in fa_sum["items"])
                assert not any(it["preview"].startswith("BRANCH_B_BODY_") for it in fa_sum["items"])
                assert any(it["preview"].startswith("BRANCH_B_BODY_") for it in fb_sum["items"])

                # tool_facts_by_refs & tool_value on both branches
                tf_on_a = target.tool_facts_by_refs([call_a_ref, call_b_ref], branch_id=branch_a_id)
                assert [it["callRef"] for it in tf_on_a["items"]] == [call_a_ref]
                assert tf_on_a["missing"] == [call_b_ref]
                assert target.tool_value(call_a_ref, branch_id=branch_a_id)["tag"] == "A"
                assert target.tool_value(call_b_ref, branch_id=branch_a_id) is None

                tf_on_b = target.tool_facts_by_refs([call_a_ref, call_b_ref], branch_id=branch_b_id)
                assert [it["callRef"] for it in tf_on_b["items"]] == [call_b_ref]
                assert tf_on_b["missing"] == [call_a_ref]
                assert target.tool_value(call_b_ref, branch_id=branch_b_id)["tag"] == "B"
                assert target.tool_value(call_a_ref, branch_id=branch_b_id) is None

                return {
                    "fa_default": fa_default,
                    "fa_main": fa_main,
                    "fb_main": fb_main,
                    "fa_sum": fa_sum,
                    "fb_sum": fb_sum,
                    "tf_on_a": tf_on_a,
                    "tf_on_b": tf_on_b,
                }

            live_snap = _assert_branch_isolation(sess)

            # Check SessionInspector too!
            insp = await srv.inspect_session("S_MP")
            try:
                assert _assert_branch_isolation(insp) == live_snap
            finally:
                insp.close()

            await sess.close()
            idx_dir = data_dir / "sessions" / "S_MP" / "index"
            assert (idx_dir / "manifest.json").is_file()

            # Reopen WARM (with index/) -> identical!
            warm_s = await srv.open_session("S_MP")
            assert warm_s._journal.fast is not None
            assert _assert_branch_isolation(warm_s) == live_snap
            await warm_s.close()

            # Delete index/ -> reopen COLD (without index/) -> byte-for-byte identical!
            shutil.rmtree(idx_dir)
            cold_s = await srv.open_session("S_MP")
            assert _assert_branch_isolation(cold_s) == live_snap
            await cold_s.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 3. tool_facts_by_refs: Max 256, Dedup, Scope, Zero Artifact Reads by Default,
#    and 503 artifact-unavailable on Missing / Tampered / Corrupt Artifact
# ==============================================================================


def test_v0_10_0_tool_facts_by_refs_batch_dedup_scope_frozen_and_artifact_errors(tmp_path: Path):
    async def run() -> None:
        data_dir = tmp_path / "vol_tf"
        emit_tool = _make_evidence_tool("emit_data")
        child_prof = define_profile(id="worker", instructions="W.", models={"default": "prov/fast"}, tools=["emit_data"])
        main_prof = define_profile(
            id="main",
            instructions="M.",
            models={"default": "prov/fast"},
            tools=["emit_data"],
            delegation={"maxDepth": 1, "maxOpenChildren": 4, "allowedProfiles": ["worker"]},
        )
        proto = ScriptProtocol([
            {
                "text": "",
                "stop": "tools",
                "toolCalls": [
                    {"id": "tc1", "name": "emit_data", "arguments": '{"tag":"large1","size":20000}'},
                    {"id": "tc2", "name": "emit_data", "arguments": '{"tag":"small2","size":8}'},
                ],
            },
            {"text": "main-done", "stop": "stop"},
            {"text": "", "stop": "tools", "toolCalls": [{"id": "tc3", "name": "emit_data", "arguments": '{"tag":"child3","size":8}'}]},
            {"text": "child-done", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[main_prof, child_prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[emit_tool],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(session_id="S_TF", profile_id="main")
            await sess.submit("run tools")
            await sess.when_idle(timeout_s=5.0)
            child = await sess.create_conversation(profile_id="worker", parent_id="main", conversation_id="sub1")
            await child.submit("child tool")
            await sess.when_idle(timeout_s=5.0)

            all_facts = sess.tool_facts()
            assert len(all_facts) == 3
            c1 = next(f["callRef"] for f in all_facts if f["conversationId"] == "main" and "artifactRef" in f)
            c2 = next(f["callRef"] for f in all_facts if f["conversationId"] == "main" and "artifactRef" not in f)
            c3 = next(f["callRef"] for f in all_facts if f["conversationId"] == "sub1")

            # Empty list
            assert sess.tool_facts_by_refs([]) == {"items": [], "missing": [], "commitSeq": sess._journal.seq}

            # Validation limits (>256, non-str, empty str, invalid options)
            with pytest.raises(ServiceError) as exc_max:
                sess.tool_facts_by_refs([f"r{i}" for i in range(257)])
            assert exc_max.value.code == "invalid-arguments" and exc_max.value.status == 400
            for bad_refs in ([""], [123], "not-a-list"):
                with pytest.raises(ServiceError) as exc_el:
                    sess.tool_facts_by_refs(bad_refs)  # type: ignore[arg-type]
                assert exc_el.value.code == "invalid-arguments" and exc_el.value.status == 400
            with pytest.raises(ServiceError) as exc_br:
                sess.tool_facts_by_refs([c1], branch_id="no-such")
            assert exc_br.value.code == "branch-not-found" and exc_br.value.status == 404

            # Stable dedup + ConversationHandle scoping + ZERO artifacts/ reads when include_values=False!
            real_read_bytes = Path.read_bytes

            def _forbid_artifact_reads(self_p: Path, *args: Any, **kwargs: Any) -> bytes:
                if self_p.parent.name == "artifacts":
                    raise AssertionError("include_values=False MUST NOT read artifacts/")
                return real_read_bytes(self_p, *args, **kwargs)

            with mock.patch.object(Path, "read_bytes", _forbid_artifact_reads):
                main_res = sess.conversations.get("main").tool_facts_by_refs([c2, c1, c2, c3, "unknown"])
            assert [it["callRef"] for it in main_res["items"]] == [c2, c1]
            assert main_res["missing"] == [c3, "unknown"]
            assert all("value" not in it for it in main_res["items"])
            c1_fact = main_res["items"][1]
            assert isinstance(c1_fact["evidenceBytes"], int) and c1_fact["evidenceBytes"] > 16000
            assert isinstance(c1_fact["artifactRef"], str) and len(c1_fact["artifactRef"]) == 64

            # Session-level includes c3 too
            sess_res = sess.tool_facts_by_refs([c2, c1, c2, c3, "unknown"], include_values=True)
            assert [it["callRef"] for it in sess_res["items"]] == [c2, c1, c3]
            assert sess_res["missing"] == ["unknown"]
            assert sess_res["items"][1]["value"]["tag"] == "large1"

            # Tampered, corrupt JSON, and missing artifact file -> 503 artifact-unavailable!
            art_file = data_dir / "sessions" / "S_TF" / "artifacts" / f"{c1_fact['artifactRef']}.json"
            orig_art = art_file.read_bytes()

            # 1) SHA-256 mismatch (valid JSON, wrong digest)
            art_file.write_bytes(b'{"tampered":true}')
            with pytest.raises(ServiceError) as exc_sha:
                sess.tool_facts_by_refs([c1], include_values=True)
            assert exc_sha.value.code == "artifact-unavailable" and exc_sha.value.status == 503

            # 2) Corrupt JSON
            art_file.write_bytes(b"{not-json")
            with pytest.raises(ServiceError) as exc_json:
                sess.tool_facts_by_refs([c1], include_values=True)
            assert exc_json.value.code == "artifact-unavailable" and exc_json.value.status == 503

            # 3) Missing file
            art_file.unlink()
            with pytest.raises(ServiceError) as exc_miss:
                sess.tool_facts_by_refs([c1], include_values=True)
            assert exc_miss.value.code == "artifact-unavailable" and exc_miss.value.status == 503

            # Metadata-only still works even if artifact is missing!
            meta_only = sess.tool_facts_by_refs([c1], include_values=False)
            assert len(meta_only["items"]) == 1 and meta_only["items"][0]["callRef"] == c1

            # Restore artifact and verify inspector parity
            art_file.write_bytes(orig_art)
            insp = await srv.inspect_session("S_TF")
            try:
                assert insp.tool_facts_by_refs([c2, c1, c3], include_values=True) == sess.tool_facts_by_refs(
                    [c2, c1, c3], include_values=True
                )
            finally:
                insp.close()
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 4. message_summaries: 0 Body Preads, Image-Only contentBytes=0 + "[image]",
#    tool.createdAt=None, Unicode Scalar Truncation (0..=512), cursor >= total
# ==============================================================================


def test_v0_10_0_message_summaries_zero_pread_unicode_image_and_tool_null_created_at(tmp_path: Path):
    async def run() -> None:
        data_dir = tmp_path / "vol_ms"
        emit_tool = _make_evidence_tool("emit_data")
        prof = define_profile(id="main", instructions="M.", models={"default": "prov/fast"}, tools=["emit_data"])
        proto = ScriptProtocol([
            {"text": "", "stop": "tools", "toolCalls": [{"id": "t1", "name": "emit_data", "arguments": '{"tag":"x"}'}]},
            {"text": "回复🎉测试🚀内容", "stop": "stop"},
            {"text": "after-image-reply", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[emit_tool],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(session_id="S_MS", profile_id="main")
            # Turn 0: CJK + 4-byte emoji user prompt -> tool call -> assistant reply with emoji
            await sess.submit("你好🎉世界🚀ABC")
            await sess.when_idle(timeout_s=5.0)

            # Turn 1: image-only user message (tiny valid 1x1 PNG base64)
            tiny_png_b64 = (
                "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
            )
            await sess.submit([{"type": "image", "mediaType": "image/png", "data": tiny_png_b64}])
            await sess.when_idle(timeout_s=5.0)
            await sess.close()

            # Reopen WARM and verify ZERO message-body preads during message_summaries!
            warm = await srv.open_session("S_MS")
            assert warm._journal.fast is not None
            warm._journal._prefix_pread_count = 0

            full = warm.message_summaries()
            assert warm._journal._prefix_pread_count == 0, "warm message_summaries MUST perform 0 journal body preads!"
            items = full["items"]
            assert len(items) == 6  # user0, asst(toolCall), tool, asst0, user(image-only), asst1

            # Check Unicode scalar truncation & exact UTF-8 contentBytes
            u0_text = "你好🎉世界🚀ABC"
            u0 = items[0]
            assert u0["role"] == "user"
            assert u0["contentBytes"] == len(u0_text.encode("utf-8"))
            assert u0["preview"] == u0_text
            assert isinstance(u0["createdAt"], str)

            # Truncation to 5 Unicode scalar code points: "你好🎉世界" (never splits 4-byte emoji!)
            trunc5 = warm.message_summaries(roles=["user"], max_preview_chars=5)
            assert warm._journal._prefix_pread_count == 0
            assert trunc5["totalMatching"] == 2
            assert trunc5["items"][0]["preview"] == "你好🎉世界"
            assert len(trunc5["items"][0]["preview"]) == 5

            # Image-only user message: contentBytes == 0, preview == "[image]" (and truncates cleanly!)
            img_item = items[4]
            assert img_item["role"] == "user"
            assert img_item["contentBytes"] == 0
            assert img_item["preview"] == "[image]"
            assert trunc5["items"][1]["preview"] == "[imag"

            # max_preview_chars == 0 -> empty preview ""
            zero_prev = warm.message_summaries(max_preview_chars=0)
            assert all(it["preview"] == "" for it in zero_prev["items"])

            # role == "tool" -> createdAt is ALWAYS None, has callRef/name/isError
            tool_item = items[2]
            assert tool_item["role"] == "tool"
            assert tool_item["createdAt"] is None
            assert isinstance(tool_item["callRef"], str) and tool_item["name"] == "emit_data"
            assert tool_item["isError"] is False

            # Assistant tool-call message
            assert items[1]["hasToolCalls"] is True and items[1]["toolCallCount"] == 1

            # Empty roles=[] -> totalMatching=0, items=[], nextCursor=None
            empty_roles = warm.message_summaries(roles=[])
            assert empty_roles["totalMatching"] == 0 and empty_roles["items"] == [] and empty_roles["nextCursor"] is None

            # Pagination & cursor >= totalMatching -> legal empty page
            p1 = warm.message_summaries(roles=["user", "assistant", "user"], limit=2, cursor=0)
            assert p1["totalMatching"] == 5 and len(p1["items"]) == 2 and p1["nextCursor"] == 2
            p_beyond = warm.message_summaries(roles=["user", "assistant"], limit=10, cursor=999)
            assert p_beyond["items"] == [] and p_beyond["nextCursor"] is None and p_beyond["totalMatching"] == 5

            # Invalid arguments
            for bad_opts in (
                {"roles": ["bogus"]},
                {"limit": 0},
                {"limit": 1001},
                {"cursor": -1},
                {"maxPreviewChars": -1},
                {"maxPreviewChars": 513},
            ):
                with pytest.raises(ServiceError) as exc_bad:
                    warm.message_summaries(bad_opts)
                assert exc_bad.value.code == "invalid-arguments" and exc_bad.value.status == 400

            assert warm.conversations.foreground().message_summaries() == full
            assert warm._journal._prefix_pread_count == 0
            await warm.close()

            # Delete index/ -> cold reopen MUST match warm message_summaries byte-for-byte!
            shutil.rmtree(data_dir / "sessions" / "S_MS" / "index")
            cold = await srv.open_session("S_MS")
            assert cold.message_summaries() == full
            await cold.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 5. Non-Blocking Async Open, Concurrent Idempotency, Strict CancelledError
#    Lock-Release Ordering (Zero 409 session-already-open), Fork Protection
# ==============================================================================


def test_v0_10_0_non_blocking_async_open_idempotency_cancellation_and_fork_protection(tmp_path: Path):
    async def run() -> None:
        data_dir = tmp_path / "vol_async"
        prof = define_profile(id="main", instructions="Async.", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=data_dir,
            storage=StorageOptions(lock_scope="session", layout="per-session-dir"),
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol([]),
        )
        try:
            for sid in ("S_IDEM", "S_CANCEL", "S_PAR_A", "S_PAR_B", "S_FORK_SRC"):
                s = await srv.create_session(session_id=sid, profile_id="main")
                await s.close()

            # 1) Event-loop non-blocking + concurrent idempotent open_session(sid) + parallel different sessions
            orig_open_sync = srv._open_journal_sync
            par_a_entered = threading.Event()
            par_b_entered = threading.Event()
            par_both_seen = threading.Event()

            def _slow_open(paths, *, cancel_event=None):
                if paths.session_id == "S_PAR_A":
                    par_a_entered.set()
                    if par_b_entered.wait(timeout=2.0):
                        par_both_seen.set()
                elif paths.session_id == "S_PAR_B":
                    par_b_entered.set()
                    if par_a_entered.wait(timeout=2.0):
                        par_both_seen.set()
                elif paths.session_id == "S_IDEM":
                    time.sleep(0.08)
                return orig_open_sync(paths, cancel_event=cancel_event)

            ticks = 0

            async def _ticker(stop_ev: asyncio.Event) -> None:
                nonlocal ticks
                while not stop_ev.is_set():
                    ticks += 1
                    await asyncio.sleep(0.01)

            with mock.patch.object(srv, "_open_journal_sync", side_effect=_slow_open):
                stop_tick = asyncio.Event()
                tick_task = asyncio.create_task(_ticker(stop_tick))
                try:
                    # Different sessions MUST execute concurrently in threads!
                    sa, sb = await asyncio.gather(srv.open_session("S_PAR_A"), srv.open_session("S_PAR_B"))
                    assert par_both_seen.is_set(), "different sessions MUST open concurrently"

                    # Concurrent open_session on SAME sid MUST converge idempotently to one Session object!
                    r1, r2, r3 = await asyncio.gather(
                        srv.open_session("S_IDEM"),
                        srv.open_session("S_IDEM"),
                        srv.open_session("S_IDEM"),
                    )
                    assert r1 is r2 is r3
                finally:
                    stop_tick.set()
                    await tick_task
                assert ticks >= 2, "event loop MUST remain responsive during open_session disk I/O"
                await sa.close()
                await sb.close()
                await r1.close()

            # 2) STRICT CancelledError lock-release ordering:
            #    Cancel mid-open AFTER VolumeLock acquired -> immediately call open_session("S_CANCEL")
            #    -> MUST wait for worker's finally to close Journal & release VolumeLock -> ZERO 409!
            worker_has_lock = threading.Event()
            allow_worker_continue = threading.Event()
            cancel_injected = False

            def _gated_cancel_open(paths, *, cancel_event=None):
                nonlocal cancel_injected
                if paths.session_id == "S_CANCEL" and not cancel_injected:
                    cancel_injected = True
                    worker_has_lock.set()
                    # Block worker thread (holding VolumeLock!) until test cancels outer task & queues reopen
                    allow_worker_continue.wait(timeout=5.0)
                    # Sleep a tiny bit AFTER waking so if gate had been released prematurely, reopen would hit 409!
                    time.sleep(0.05)
                return orig_open_sync(paths, cancel_event=cancel_event)

            with mock.patch.object(srv, "_open_journal_sync", side_effect=_gated_cancel_open):
                t_cancel = asyncio.create_task(srv.open_session("S_CANCEL"))
                # Wait until worker thread actually holds VolumeLock!
                while not worker_has_lock.is_set():
                    await asyncio.sleep(0.005)
                t_cancel.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await t_cancel

                # IMMEDIATELY start reopen BEFORE worker releases VolumeLock!
                t_reopen = asyncio.create_task(srv.open_session("S_CANCEL"))
                await asyncio.sleep(0.02)
                assert not t_reopen.done(), "reopen MUST wait until cancelled worker finishes releasing lock"
                allow_worker_continue.set()

                s_reopened = await asyncio.wait_for(t_reopen, timeout=5.0)
                assert s_reopened.view()["sessionId"] == "S_CANCEL"
                await s_reopened.close()

            # 3) fork_readers protection: delete_session("S_FORK_SRC") waits for in-flight fork_session!
            from solaris_agent.server import session_lifecycle as srv_mod

            fork_reading = threading.Event()
            release_fork_read = threading.Event()
            real_cold_cut = srv_mod.read_cold_fork_cut

            def _gated_cold_cut(*args, **kwargs):
                fork_reading.set()
                release_fork_read.wait(timeout=5.0)
                return real_cold_cut(*args, **kwargs)

            with mock.patch.object(srv_mod, "read_cold_fork_cut", side_effect=_gated_cold_cut):
                t_fork = asyncio.create_task(srv.fork_session("S_FORK_SRC", new_session_id="S_FORK_DEST"))
                while not fork_reading.is_set():
                    await asyncio.sleep(0.005)
                t_del = asyncio.create_task(srv.delete_session("S_FORK_SRC"))
                await asyncio.sleep(0.03)
                assert not t_del.done(), "delete_session(source) MUST wait while fork_readers > 0"
                assert (data_dir / "sessions" / "S_FORK_SRC" / "journal.jsonl").is_file()

                release_fork_read.set()
                forked_sess, _ = await asyncio.gather(t_fork, t_del)
                assert forked_sess.view()["sessionId"] == "S_FORK_DEST"
                assert not (data_dir / "sessions" / "S_FORK_SRC").exists()
                await forked_sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 6. list_session_summaries(): Mixed Open / Warm / Tail setForeground / Tail Rewind /
#    Unindexed / v5 Unsupported / Corrupt / Concurrent ENOENT (per-session-dir & flat)
# ==============================================================================


@pytest.mark.parametrize("layout", ["per-session-dir", "flat"])
def test_v0_10_0_list_session_summaries_fault_tolerant_both_layouts(tmp_path: Path, layout: str):
    async def run() -> None:
        data_dir = tmp_path / f"vol_sum_{layout}"
        child_prof = define_profile(id="worker", instructions="W.", models={"default": "prov/fast"})
        main_prof = define_profile(
            id="main",
            instructions="M.",
            models={"default": "prov/fast"},
            delegation={"maxDepth": 1, "maxOpenChildren": 4, "allowedProfiles": ["worker"]},
        )
        srv = create_agent_server(
            data_dir=data_dir,
            storage=StorageOptions(lock_scope="session", layout=layout),
            profiles=[main_prof, child_prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol([]),
        )
        try:
            # 1) s_open: currently open in this server
            s_open = await srv.create_session(session_id="s_open", profile_id="main", metadata={"k": "open"})
            await s_open.submit("hello open")
            await s_open.when_idle(timeout_s=5.0)

            # 2) s_warm: closed with valid manifest.json and 0 tail bytes
            s_warm = await srv.create_session(session_id="s_warm", profile_id="main", metadata={"k": "warm"})
            await s_warm.submit("hello warm")
            await s_warm.when_idle(timeout_s=5.0)
            await s_warm.close()

            # 3) s_tail_fg: closed with manifest, then tail commit switches foreground without publishing new index!
            s_tfg = await srv.create_session(session_id="s_tail_fg", profile_id="main")
            await s_tfg.submit("main m1")
            await s_tfg.when_idle(timeout_s=5.0)
            sub_fg = await s_tfg.create_conversation(profile_id="worker", parent_id="main", conversation_id="sub_fg")
            await sub_fg.submit("sub m1")
            await s_tfg.when_idle(timeout_s=5.0)
            await s_tfg.close()
            # Reopen, switch foreground to sub_fg, suppress index publish on close so tail remains unindexed!
            s_tfg2 = await srv.open_session("s_tail_fg")
            await s_tfg2.conversations.set_foreground("sub_fg")
            s_tfg2._journal._derived["pending_batches"] = 0
            s_tfg2._journal._derived["force_publish"] = False
            await s_tfg2.close()

            # 4) s_tail_rw: closed with manifest, then tail rewind without publishing new index!
            s_trw = await srv.create_session(session_id="s_tail_rw", profile_id="main")
            await s_trw.submit("rw turn 0")
            await s_trw.when_idle(timeout_s=5.0)
            sp_rw = s_trw.list_safe_points()["items"][-1]["pointId"]
            await s_trw.submit("rw turn 1")
            await s_trw.when_idle(timeout_s=5.0)
            await s_trw.close()
            s_trw2 = await srv.open_session("s_tail_rw")
            await s_trw2.rewind(point_id=sp_rw)
            expected_rw_updated = s_trw2._journal.compute_active_summary()["updatedAt"]
            s_trw2._journal._derived["pending_batches"] = 0
            s_trw2._journal._derived["force_publish"] = False
            await s_trw2.close()

            # 5) s_noindex: closed with index/ removed & synthetic future mtime (updatedAt MUST NOT use mtime!)
            s_ni = await srv.create_session(session_id="s_noindex", profile_id="main", metadata={"k": "ni"})
            await s_ni.submit("no index msg")
            await s_ni.when_idle(timeout_s=5.0)
            expected_ni_updated = s_ni._journal.compute_active_summary()["updatedAt"]
            await s_ni.close()
            ni_paths = srv._paths_for("s_noindex")
            shutil.rmtree(ni_paths.index_dir)
            future_t = time.time() + 86400 * 365
            os.utime(ni_paths.journal_path, (future_t, future_t))

            # 6) s_v5: unsupported schemaVersion = 5
            v5_paths = srv._paths_for("s_v5")
            v5_paths.journal_path.parent.mkdir(parents=True, exist_ok=True)
            v5_row = {
                "version": 1,
                "seq": 1,
                "changes": [
                    {
                        "id": "session:meta",
                        "value": {
                            "schemaVersion": 5,
                            "sessionId": "s_v5",
                            "rootProfileId": "main",
                            "foregroundConversationId": "main",
                            "createdAt": "2026-01-01T00:00:00.000Z",
                            "updatedAt": "2026-01-01T00:00:00.000Z",
                        },
                    }
                ],
            }
            v5_paths.journal_path.write_text(json.dumps(v5_row) + "\n", encoding="utf-8")

            # 7) s_corrupt_json: malformed JSON
            cj_paths = srv._paths_for("s_corrupt_json")
            cj_paths.journal_path.parent.mkdir(parents=True, exist_ok=True)
            cj_paths.journal_path.write_text("{corrupt-line\n", encoding="utf-8")

            # 8) s_corrupt_sid: valid v6 JSON, mismatched sessionId
            cs_paths = srv._paths_for("s_corrupt_sid")
            cs_paths.journal_path.parent.mkdir(parents=True, exist_ok=True)
            cs_row = {
                "version": 1,
                "seq": 1,
                "changes": [
                    {
                        "id": "session:meta",
                        "value": {
                            "schemaVersion": 8,
                            "sessionId": "WRONG_ID",
                            "rootProfileId": "main",
                            "foregroundConversationId": "main",
                            "createdAt": "2026-01-01T00:00:00.000Z",
                            "updatedAt": "2026-01-01T00:00:00.000Z",
                        },
                    }
                ],
            }
            cs_paths.journal_path.write_text(json.dumps(cs_row) + "\n", encoding="utf-8")

            # Record absence of lock files & index dir for closed sessions before scanning
            assert not ni_paths.index_dir.exists()
            assert not v5_paths.lock_path.exists()

            summaries = await srv.list_session_summaries()
            by_id = {item["sessionId"]: item for item in summaries}
            assert [item["sessionId"] for item in summaries] == sorted(by_id.keys())

            assert by_id["s_open"]["status"] == "ok" and by_id["s_open"]["isOpen"] is True
            assert by_id["s_open"]["messageCount"] == 2 and by_id["s_open"]["metadata"] == {"k": "open"}

            assert by_id["s_warm"]["status"] == "ok" and by_id["s_warm"]["isOpen"] is False
            assert by_id["s_warm"]["messageCount"] == 2 and by_id["s_warm"]["metadata"] == {"k": "warm"}

            assert by_id["s_tail_fg"]["status"] == "ok" and by_id["s_tail_fg"]["isOpen"] is False
            assert by_id["s_tail_fg"]["foregroundConversationId"] == "sub_fg"
            assert by_id["s_tail_fg"]["messageCount"] == 2
            assert by_id["s_tail_fg"]["conversationCount"] == 2

            assert by_id["s_tail_rw"]["status"] == "ok" and by_id["s_tail_rw"]["isOpen"] is False
            assert by_id["s_tail_rw"]["messageCount"] == 2  # rewound from 4 back to 2!
            assert by_id["s_tail_rw"]["updatedAt"] == expected_rw_updated

            assert by_id["s_noindex"]["status"] == "ok" and by_id["s_noindex"]["isOpen"] is False
            assert by_id["s_noindex"]["messageCount"] == 2
            assert by_id["s_noindex"]["updatedAt"] == expected_ni_updated  # deterministic, NOT mtime!

            assert by_id["s_v5"] == {
                "sessionId": "s_v5",
                "status": "unsupported_schema",
                "isOpen": False,
                "schemaVersion": 5,
                "errorCode": "session-schema-unsupported",
            }
            assert by_id["s_corrupt_json"] == {
                "sessionId": "s_corrupt_json",
                "status": "corrupt",
                "isOpen": False,
                "errorCode": "corrupt-session",
            }
            assert by_id["s_corrupt_sid"] == {
                "sessionId": "s_corrupt_sid",
                "status": "corrupt",
                "isOpen": False,
                "errorCode": "corrupt-session",
            }

            # Zero side effects: no lock created, no index created for s_noindex!
            assert not ni_paths.index_dir.exists()
            assert not v5_paths.lock_path.exists()

            # Concurrent ENOENT disappearance mid-scan is silently skipped!
            from solaris_agent.server import session_readonly as srv_mod

            real_list = srv_mod.list_stored_session_ids

            def _with_ghost(*args, **kwargs):
                return sorted([*real_list(*args, **kwargs), "s_ghost_vanished"])

            with mock.patch.object(srv_mod, "list_stored_session_ids", side_effect=_with_ghost):
                res_ghost = await srv.list_session_summaries()
            assert "s_ghost_vanished" not in {x["sessionId"] for x in res_ghost}

            await s_open.close()
        finally:
            await srv.close()

        # After close -> 503 server-closed
        with pytest.raises(ServiceError) as exc_closed:
            await srv.list_session_summaries()
        assert exc_closed.value.code == "server-closed" and exc_closed.value.status == 503

    asyncio.run(run())


# ==============================================================================
# 7. inspect_session(): 100% Lock-Free Live Writer, Torn Tail Tolerance,
#    Generation Rotation + 1-Retry, Pinned-fd Snapshot Isolation, APFS Case Alias
# ==============================================================================


@pytest.mark.parametrize("layout", ["per-session-dir", "flat"])
def test_v0_10_0_inspect_session_lock_free_live_writer_torn_tail_generation_rotation_and_pinning(
    tmp_path: Path, layout: str
):
    async def run() -> None:
        data_dir = tmp_path / f"vol_insp_{layout}"
        storage = StorageOptions(lock_scope="session", layout=layout)
        emit_tool = _make_evidence_tool("emit_data")
        prof = define_profile(id="main", instructions="Insp.", models={"default": "prov/fast"}, tools=["emit_data"])

        srv_writer = create_agent_server(
            data_dir=data_dir,
            storage=storage,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[emit_tool],
            protocol=ScriptProtocol([
                {"text": "", "stop": "tools", "toolCalls": [{"id": "c1", "name": "emit_data", "arguments": '{"tag":"live1","size":18000}'}]},
                {"text": "live-turn-0-reply", "stop": "stop"},
                {"text": "live-turn-1-reply", "stop": "stop"},
                {"text": "live-turn-2-reply", "stop": "stop"},
                {"text": "recreated-session-reply", "stop": "stop"},
            ]),
        )
        srv_reader = create_agent_server(
            data_dir=data_dir,
            storage=storage,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[emit_tool],
            protocol=ScriptProtocol([]),
        )
        try:
            # Writer opens & holds exclusive session lock on S_LIVE, writes turns & rotates index generations
            s_live = await srv_writer.create_session(session_id="S_LIVE", profile_id="main", metadata={"gen": 1})
            await s_live.submit("prompt 0")
            await s_live.when_idle(timeout_s=5.0)
            s_live._journal._derived["force_publish"] = True
            s_live._journal._publish_derived()
            await s_live.submit("prompt 1")
            await s_live.when_idle(timeout_s=5.0)
            s_live._journal._derived["force_publish"] = True
            s_live._journal._publish_derived()

            live_paths = srv_writer._paths_for("S_LIVE")
            assert live_paths.lock_path.is_file()
            g_files_before = sorted((live_paths.index_dir / "g").glob("*.idx"))
            assert len(g_files_before) == 2  # latest 2 generations retained!

            # Reader cannot open writable (409), MUST succeed with lock-free inspect_session!
            with pytest.raises(ServiceError) as exc_lock:
                await srv_reader.open_session("S_LIVE")
            assert exc_lock.value.code == "session-already-open" and exc_lock.value.status == 409

            # Append a simulated torn incomplete tail (no trailing newline) while writer holds lock!
            torn_bytes = b'{"version":1,"seq":9999,"changes":[{"id":"torn_partial'
            orig_complete_size = live_paths.journal_path.stat().st_size
            with live_paths.journal_path.open("ab") as fh:
                fh.write(torn_bytes)
            torn_size = live_paths.journal_path.stat().st_size
            assert torn_size == orig_complete_size + len(torn_bytes)

            # Simulate generationMissing race once during inspect_session to prove bounded 1-retry!
            real_classify_once = journal_index._classify_once
            miss_injected = False

            def _inject_one_gen_missing(*args, **kwargs):
                nonlocal miss_injected
                if not miss_injected:
                    miss_injected = True
                    return {"kind": "reject", "reason": journal_index.GENERATION_MISSING}
                return real_classify_once(*args, **kwargs)

            with mock.patch.object(journal_index, "_classify_once", side_effect=_inject_one_gen_missing):
                insp = await srv_reader.inspect_session("S_LIVE")
            assert miss_injected is True
            assert isinstance(insp, SessionInspector)
            # Inspector MUST NOT truncate torn tail, MUST NOT register in _open_sessions!
            assert live_paths.journal_path.stat().st_size == torn_size
            assert "S_LIVE" not in srv_reader._open_sessions

            # Verify dedicated 11-field InspectorSessionView (omits implementation!)
            iview = insp.view()
            expected_keys = {
                "sessionId",
                "schemaVersion",
                "rootProfileId",
                "foregroundConversationId",
                "createdAt",
                "updatedAt",
                "commitSeq",
                "branch",
                "metadata",
                "conversations",
                "pendingInteractionCount",
            }
            assert set(iview.keys()) == expected_keys
            assert "implementation" not in iview
            assert iview["sessionId"] == "S_LIVE" and iview["schemaVersion"] == 8
            assert iview["metadata"] == {"gen": 1}
            assert insp.conversations() == iview["conversations"]

            # Verify all sync read methods on inspector match writer's committed state
            assert insp.messages_page(mode="latest", limit=10)["items"] == s_live.messages("main")
            assert insp.message_summaries()["totalMessages"] == len(s_live.messages("main"))
            tf_list = insp.tool_facts()
            assert len(tf_list) == 1
            cref = tf_list[0]["callRef"]
            assert insp.tool_facts_by_refs([cref])["items"][0]["callRef"] == cref
            assert insp.tool_value(cref)["tag"] == "live1"
            assert insp.usage() == s_live.usage()
            assert insp.list_safe_points() == s_live.list_safe_points()

            # ------------------------------------------------------------------
            # Pinned (fd, snapshot_limit_offset) isolation:
            # Truncate torn tail back, close writer, DELETE S_LIVE, RECREATE brand-new S_LIVE!
            # Existing inspector MUST continue reading ONLY original pinned snapshot!
            # ------------------------------------------------------------------
            with live_paths.journal_path.open("r+b") as fh:
                fh.truncate(orig_complete_size)
            await s_live.close()
            await srv_writer.delete_session("S_LIVE")
            s_new = await srv_writer.create_session(session_id="S_LIVE", profile_id="main", metadata={"gen": 2})
            await s_new.submit("brand new session prompt")
            await s_new.when_idle(timeout_s=5.0)

            assert insp.view()["metadata"] == {"gen": 1}
            assert insp.messages_page(mode="latest", limit=10)["totalMessages"] == 6
            assert any(m.get("content") == "live-turn-1-reply" for m in insp.messages_page(mode="latest", limit=10)["items"])
            assert not any(
                m.get("content") == "recreated-session-reply" for m in insp.messages_page(mode="latest", limit=10)["items"]
            )

            # Error cases on inspect_session
            with pytest.raises(ServiceError) as exc_inv:
                await srv_reader.inspect_session("bad/id")
            assert exc_inv.value.code == "invalid-session-id" and exc_inv.value.status == 400
            with pytest.raises(ServiceError) as exc_nf:
                await srv_reader.inspect_session("NO_SUCH")
            assert exc_nf.value.code == "session-not-found" and exc_nf.value.status == 404

            # APFS / case-insensitive filesystem alias check -> 404 session-not-found!
            probe = tmp_path / f"_ci_{layout}"
            probe.write_text("x", encoding="utf-8")
            if (tmp_path / f"_CI_{layout.upper()}").exists():
                with pytest.raises(ServiceError) as exc_alias:
                    await srv_reader.inspect_session("s_live")
                assert exc_alias.value.code == "session-not-found" and exc_alias.value.status == 404

            # Unsupported schemaVersion = 5 -> 409 session-schema-unsupported { found: 5, supported: 6 }
            v5_p = srv_reader._paths_for("S_OLD_V5")
            v5_p.journal_path.parent.mkdir(parents=True, exist_ok=True)
            v5_p.journal_path.write_text(
                json.dumps({
                    "version": 1,
                    "seq": 1,
                    "changes": [{"id": "session:meta", "value": {"schemaVersion": 5, "sessionId": "S_OLD_V5"}}],
                }) + "\n",
                encoding="utf-8",
            )
            with pytest.raises(ServiceError) as exc_v5:
                await srv_reader.inspect_session("S_OLD_V5")
            assert exc_v5.value.code == "session-schema-unsupported" and exc_v5.value.status == 409
            assert exc_v5.value.details == {"found": 5, "supported": 8}

            # Corrupt committed prefix -> 503 corrupt-session
            bad_p = srv_reader._paths_for("S_BAD")
            bad_p.journal_path.parent.mkdir(parents=True, exist_ok=True)
            bad_p.journal_path.write_text("{corrupt\n", encoding="utf-8")
            with pytest.raises(ServiceError) as exc_bad:
                await srv_reader.inspect_session("S_BAD")
            assert exc_bad.value.code == "corrupt-session" and exc_bad.value.status == 503

            # server.close() does NOT invalidate already-returned independent inspector!
            await s_new.close()
            await srv_reader.close()
            assert insp.view()["sessionId"] == "S_LIVE"

            # Closed server rejects new inspect_session with 503 server-closed
            with pytest.raises(ServiceError) as exc_srv_closed:
                await srv_reader.inspect_session("S_LIVE")
            assert exc_srv_closed.value.code == "server-closed" and exc_srv_closed.value.status == 503

            # Inspector close is idempotent; subsequent reads raise 503 session-closed
            insp.close()
            insp.close()
            assert insp.closed is True
            for fn in (
                lambda: insp.view(),
                lambda: insp.conversations(),
                lambda: insp.messages_page(),
                lambda: insp.message_summaries(),
                lambda: insp.tool_facts(),
                lambda: insp.tool_facts_by_refs([]),
                lambda: insp.tool_value(cref),
                lambda: insp.usage(),
                lambda: insp.list_safe_points(),
            ):
                with pytest.raises(ServiceError) as exc_ic:
                    fn()
                assert exc_ic.value.code == "session-closed" and exc_ic.value.status == 503
        finally:
            await srv_reader.close()
            await srv_writer.close()

    asyncio.run(run())


# ==============================================================================
# 8. Round 1 Independent Architecture Review Regressions
#    (P0-1, P0-2, P0-3, P1-1, P1-2, P1-3, P2-1, P2-2, P2-3)
# ==============================================================================


def test_v0_10_0_r1_p0_1_attach_phase_cancellation_zero_leak_open_and_fork(tmp_path: Path):
    """[P0-1] Cancelling open_session / fork_session right at attach `async with _state_cond:` MUST leak 0 locks/fds/gates."""

    async def run() -> None:
        data_dir = tmp_path / "vol_p01"
        prof = define_profile(id="main", instructions="P0-1.", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=data_dir,
            storage=StorageOptions(lock_scope="session", layout="per-session-dir"),
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol([]),
        )
        try:
            s0 = await srv.create_session(session_id="S_P01", profile_id="main")
            await s0.submit("hello p01")
            await s0.when_idle(timeout_s=5.0)
            await s0.close()

            # 1) open_session cancelled right at attach `async with self._state_cond:`
            orig_open_sync = srv._open_journal_sync
            open_worker_returning = threading.Event()
            allow_open_worker_return = threading.Event()

            def _wrapped_open_sync(paths, *, cancel_event=None):
                res = orig_open_sync(paths, cancel_event=cancel_event)
                open_worker_returning.set()
                allow_open_worker_return.wait(timeout=5.0)
                return res

            with mock.patch.object(srv, "_open_journal_sync", side_effect=_wrapped_open_sync):
                open_task = asyncio.create_task(srv.open_session("S_P01"))
                while not open_worker_returning.is_set():
                    await asyncio.sleep(0.005)
                # Hold _state_cond BEFORE worker returns so open_task suspends at attach `async with self._state_cond:`!
                async with srv._state_cond:
                    allow_open_worker_return.set()
                    await asyncio.sleep(0.05)  # worker finishes & open_task parks on _state_cond!
                    open_task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await open_task
                # Yield so strongly-referenced bg gate-release task completes
                await asyncio.sleep(0.02)

            assert srv._opening_sessions == 0
            assert srv._exclusive_ops == {}
            assert srv._session_locks == {}
            assert "S_P01" not in srv._open_sessions
            # Immediate reopen + update_surface MUST succeed without 409 or hang!
            s_ok = await asyncio.wait_for(srv.open_session("S_P01"), timeout=3.0)
            upd = await asyncio.wait_for(srv.update_surface(workspace_instructions="after-p01-open"), timeout=3.0)
            await upd["retired"]
            await s_ok.close()

            # 2) fork_session cancelled right at attach `async with self._state_cond:`
            fork_worker_returning = threading.Event()
            allow_fork_worker_return = threading.Event()

            def _wrapped_fork_open_sync(paths, *, cancel_event=None):
                res = orig_open_sync(paths, cancel_event=cancel_event)
                if paths.session_id == "S_P01_FORK":
                    fork_worker_returning.set()
                    allow_fork_worker_return.wait(timeout=5.0)
                return res

            with mock.patch.object(srv, "_open_journal_sync", side_effect=_wrapped_fork_open_sync):
                fork_task = asyncio.create_task(srv.fork_session("S_P01", new_session_id="S_P01_FORK"))
                while not fork_worker_returning.is_set():
                    await asyncio.sleep(0.005)
                async with srv._state_cond:
                    allow_fork_worker_return.set()
                    await asyncio.sleep(0.05)
                    fork_task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await fork_task
                await asyncio.sleep(0.02)

            assert srv._opening_sessions == 0
            assert srv._exclusive_ops == {}
            assert srv._fork_readers == {}
            assert "S_P01_FORK" not in srv._open_sessions
            assert not (data_dir / "sessions" / "S_P01_FORK").exists()

            # Immediate retry of same fork destination + update_surface + server.close() MUST succeed!
            f_ok = await asyncio.wait_for(
                srv.fork_session("S_P01", new_session_id="S_P01_FORK"), timeout=3.0
            )
            upd2 = await asyncio.wait_for(srv.update_surface(workspace_instructions="after-p01-fork"), timeout=3.0)
            await upd2["retired"]
            await f_ok.close()
        finally:
            await asyncio.wait_for(srv.close(), timeout=3.0)

    asyncio.run(run())


def test_v0_10_0_r1_p0_2_digest_drift_fallback_returns_values_and_heals_index_on_close(tmp_path: Path):
    """[P0-2] _DigestDrift fallback in records.get() & read_record_at_seq() MUST return real data and heal index/ on close."""

    async def run() -> None:
        data_dir = tmp_path / "vol_p02"
        prof = define_profile(id="main", instructions="P0-2.", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol([{"text": "reply-one", "stop": "stop"}, {"text": "reply-two", "stop": "stop"}]),
        )
        try:
            s = await srv.create_session(session_id="S_DRIFT", profile_id="main")
            await s.submit("msg-one")
            await s.when_idle(timeout_s=5.0)
            await s.submit("msg-two")
            await s.when_idle(timeout_s=5.0)
            expected_msgs = s.messages("main")
            await s.close()

            idx_dir = data_dir / "sessions" / "S_DRIFT" / "index"
            manifest_path = idx_dir / "manifest.json"

            def _inject_logical_digest_drift() -> None:
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                old_gen = manifest["index"]["generation"]
                idx_file = idx_dir / "g" / f"{old_gen}.idx"
                rows = [json.loads(ln) for ln in idx_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
                drifted = False
                for row in rows:
                    for pair in row["ids"]:
                        if pair[0] == "conv:main:msg:1":
                            pair[1] = "f" * 64
                            drifted = True
                assert drifted is True
                new_bytes = journal_index.serialize_rows(rows)
                new_gen = hashlib.sha256(new_bytes).hexdigest()
                (idx_dir / "g" / f"{new_gen}.idx").write_bytes(new_bytes)
                if new_gen != old_gen:
                    idx_file.unlink(missing_ok=True)
                manifest["index"]["generation"] = new_gen
                manifest["index"]["sha256"] = new_gen
                manifest["index"]["bytes"] = len(new_bytes)
                manifest["verification"]["stateDigest"] = journal_index.fold_rows_latest(
                    rows, manifest["frontier"]["seq"]
                )
                manifest_path.write_text(journal_index.canonical_json(manifest), encoding="utf-8")

            # Case 1: records.get("conv:main:msg:1") triggers _DigestDrift -> MUST return exact message, NOT None!
            _inject_logical_digest_drift()
            s1 = await srv.open_session("S_DRIFT")
            assert s1._journal.fast is not None
            msg1 = s1._journal.records.get("conv:main:msg:1")
            assert isinstance(msg1, dict) and msg1["content"] == "reply-one"
            assert s1._journal.fast is None
            await s1.close()  # MUST heal index/!

            # Reopen after close -> index MUST be healed (fast path succeeds without drift!)
            s1_healed = await srv.open_session("S_DRIFT")
            assert s1_healed._journal.fast is not None
            assert s1_healed._journal.records.get("conv:main:msg:1")["content"] == "reply-one"
            assert s1_healed._journal.fast is not None, "index/ MUST have been healed on close()"
            await s1_healed.close()

            # Case 2: messages_page() -> read_record_at_seq() triggers _DigestDrift -> MUST return real page, NOT 503!
            _inject_logical_digest_drift()
            s2 = await srv.open_session("S_DRIFT")
            assert s2._journal.fast is not None
            page = s2.messages_page(mode="latest", limit=10)
            assert page["items"] == expected_msgs
            assert s2._journal.fast is None
            await s2.close()

            # Verify healed again!
            s2_healed = await srv.open_session("S_DRIFT")
            assert s2_healed._journal.fast is not None
            assert s2_healed.messages_page(mode="latest", limit=10)["items"] == expected_msgs
            assert s2_healed._journal.fast is not None
            await s2_healed.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_v0_10_0_r1_p0_3_non_codec_record_with_response_ref_field_warm_cold_parity(tmp_path: Path):
    """[P0-3] Arbitrary non-codec records containing a 'responseRef' key MUST NOT trigger shallow hydration or 503."""
    j_path = tmp_path / "opaque.jsonl"
    idx_dir = tmp_path / "opaque.index"
    val = {"responseRef": "unresolved-non-request-id", "foo": "bar"}
    j1 = Journal(j_path, session_id="S_OP", index_dir=idx_dir)
    j1.append([
        {
            "id": "session:meta",
            "value": {
                "schemaVersion": 8,
                "sessionId": "S_OP",
                "rootProfileId": "main",
                "foregroundConversationId": "main",
                "createdAt": "2026-01-01T00:00:00.000Z",
                "updatedAt": "2026-01-01T00:00:00.000Z",
            },
        }
    ])
    j1.append([{"id": "custom:opaque", "value": val}])
    j1.close()
    assert (idx_dir / "manifest.json").is_file()

    # Warm open with index -> MUST stay in fast path and return exact value on both records.get() and read_record_at_seq()
    j_warm = Journal(j_path, session_id="S_OP", index_dir=idx_dir)
    try:
        assert j_warm.fast is not None
        assert j_warm.records.get("custom:opaque") == val
        assert j_warm.read_record_at_seq("custom:opaque", 2) == val
        assert j_warm.fast is not None
    finally:
        j_warm.close()

    # Cold open without index -> identical
    shutil.rmtree(idx_dir)
    j_cold = Journal(j_path, session_id="S_OP", index_dir=idx_dir)
    try:
        assert j_cold.records.get("custom:opaque") == val
        assert j_cold.read_record_at_seq("custom:opaque", 2) == val
    finally:
        j_cold.close()


def test_v0_10_0_r1_p1_1_fork_session_50_turns_zero_turn_pread_inside_commit_lock(tmp_path: Path):
    """[P1-1] Warm fork_session on 55+ turn session (head & frozen point_id) MUST do <= 6 prefix preads in _commit_lock."""

    async def run() -> None:
        data_dir = tmp_path / "vol_p11"
        prof = define_profile(id="main", instructions="P1-1.", models={"default": "prov/fast"})

        def _script(idx: int, _req: dict[str, Any]) -> dict[str, Any]:
            if idx % 10 == 0:
                return {"text": f"BIG_TURN_{idx}_" + ("Q" * 9500), "stop": "stop"}
            return {"text": f"reply-{idx}", "stop": "stop"}

        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol(_script),
        )
        try:
            s = await srv.create_session(session_id="S55", profile_id="main")
            sp_mid: str | None = None
            sp_frozen: str | None = None
            for i in range(52):
                await s.submit(f"u-{i}")
                await s.when_idle(timeout_s=5.0)
                if i == 25:
                    sp_mid = s.list_safe_points()["items"][-1]["pointId"]
                if i == 30:
                    sp_frozen = s.list_safe_points()["items"][-1]["pointId"]
            assert sp_mid is not None and sp_frozen is not None
            # Rewind to turn 25, then run 30 more turns on new branch B so sp_frozen is on frozen branch A!
            await s.rewind(point_id=sp_mid)
            for i in range(30):
                await s.submit(f"branch-b-{i}")
                await s.when_idle(timeout_s=5.0)
            await s.close()

            warm_s = await srv.open_session("S55")
            assert warm_s._journal.fast is not None

            from solaris_agent.server import session_lifecycle as srv_mod

            real_extract = srv_mod.extract_fork_plan
            plan_pread_deltas: list[int] = []

            def _spy_extract(*args, **kwargs):
                before = warm_s._journal._prefix_pread_count
                plan = real_extract(*args, **kwargs)
                plan_pread_deltas.append(warm_s._journal._prefix_pread_count - before)
                return plan

            with mock.patch.object(srv_mod, "extract_fork_plan", side_effect=_spy_extract):
                # 1) Head fork of 55+ turn warm session -> ZERO turn-record preads!
                f_head = await srv.fork_session("S55", new_session_id="S55_HEAD")
                assert plan_pread_deltas[-1] <= 6, f"head extract_fork_plan pread count too high: {plan_pread_deltas[-1]}"
                assert f_head.messages_page(mode="latest", limit=1)["items"][0]["content"] == "reply-81"
                await f_head.close()

                # 2) Frozen-branch point_id fork -> <= 6 prefix preads!
                f_frz = await srv.fork_session("S55", point_id=sp_frozen, new_session_id="S55_FROZEN")
                assert plan_pread_deltas[-1] <= 6, f"frozen extract_fork_plan pread count too high: {plan_pread_deltas[-1]}"
                assert f_frz.messages_page(mode="latest", limit=1)["items"][0]["content"].startswith("BIG_TURN_30_")
                await f_frz.close()

            await warm_s.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_v0_10_0_r1_p1_2_inspect_session_mid_worker_cancellation_closes_fd_and_blocks_server_close(tmp_path: Path):
    """[P1-2] Mid-worker cancel of inspect_session MUST close Journal fd and delay server.close() until worker exits."""

    async def run() -> None:
        data_dir = tmp_path / "vol_p12"
        prof = define_profile(id="main", instructions="P1-2.", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=data_dir,
            storage=StorageOptions(lock_scope="session", layout="per-session-dir"),
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol([]),
        )
        s = await srv.create_session(session_id="S_INSP_C", profile_id="main")
        await s.submit("hello inspect cancel")
        await s.when_idle(timeout_s=5.0)
        await s.close()

        from solaris_agent.server import session_readonly as srv_mod

        real_open_insp = srv_mod.open_session_inspector_sync
        worker_opened_insp = threading.Event()
        release_worker = threading.Event()
        opened_box: list[SessionInspector] = []

        def _gated_open_insp(paths, *, cancel_event=None):
            # Open real SessionInspector (real OS fd!), THEN block before returning so cancel arrives mid-worker!
            insp = real_open_insp(paths, cancel_event=None)
            opened_box.append(insp)
            worker_opened_insp.set()
            release_worker.wait(timeout=5.0)
            return insp

        with mock.patch.object(srv_mod, "open_session_inspector_sync", side_effect=_gated_open_insp):
            insp_task = asyncio.create_task(srv.inspect_session("S_INSP_C"))
            while not worker_opened_insp.is_set():
                await asyncio.sleep(0.005)
            insp_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await insp_task

            # Worker thread is STILL blocked -> server.close() MUST NOT finish before worker exits!
            close_task = asyncio.create_task(srv.close())
            await asyncio.sleep(0.04)
            assert not close_task.done(), "server.close() MUST wait for cancelled inspect_session worker to exit"
            assert srv._inflight_readonly_ops == 1

            # Release worker -> worker's finally closes inspector/Journal fd & schedules dec_readonly!
            release_worker.set()
            await asyncio.wait_for(close_task, timeout=3.0)

        assert len(opened_box) == 1
        assert opened_box[0].closed is True
        assert opened_box[0]._journal.closed is True
        assert srv._inflight_readonly_ops == 0

    asyncio.run(run())


def test_v0_10_0_r1_p1_3_concurrent_open_and_head_fork_zero_spurious_409_or_503(tmp_path: Path):
    """[P1-3] Concurrent open_session(src) & head fork_session(src) MUST serialize cleanly in BOTH directions."""

    async def run() -> None:
        data_dir = tmp_path / "vol_p13"
        prof = define_profile(id="main", instructions="P1-3.", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=data_dir,
            storage=StorageOptions(lock_scope="session", layout="per-session-dir"),
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol([]),
        )
        try:
            for sid in ("SRC_A", "SRC_B"):
                s = await srv.create_session(session_id=sid, profile_id="main")
                await s.submit(f"seed {sid}")
                await s.when_idle(timeout_s=5.0)
                await s.close()

            # Direction A: open_session("SRC_A") starts first (holding _exclusive_ops["SRC_A"]),
            # concurrent head fork_session("SRC_A") waits and succeeds without spurious 409!
            orig_open_sync = srv._open_journal_sync
            open_entered = threading.Event()
            release_open = threading.Event()

            def _slow_open_a(paths, *, cancel_event=None):
                if paths.session_id == "SRC_A":
                    open_entered.set()
                    release_open.wait(timeout=5.0)
                return orig_open_sync(paths, cancel_event=cancel_event)

            with mock.patch.object(srv, "_open_journal_sync", side_effect=_slow_open_a):
                t_open_a = asyncio.create_task(srv.open_session("SRC_A"))
                while not open_entered.is_set():
                    await asyncio.sleep(0.005)
                t_fork_a = asyncio.create_task(srv.fork_session("SRC_A", new_session_id="DEST_A"))
                await asyncio.sleep(0.03)
                assert not t_fork_a.done()
                release_open.set()
                sa, da = await asyncio.wait_for(asyncio.gather(t_open_a, t_fork_a), timeout=5.0)
                assert sa.view()["sessionId"] == "SRC_A" and da.view()["sessionId"] == "DEST_A"
                await sa.close()
                await da.close()

            # Direction B: head fork_session("SRC_B") starts first (holding _exclusive_ops["SRC_B"] = "fork_source"),
            # concurrent open_session("SRC_B") waits until fork completes & releases source_lock, then succeeds!
            from solaris_agent.server import session_lifecycle as srv_mod

            real_cold_cut = srv_mod.read_cold_fork_cut
            fork_entered = threading.Event()
            release_fork = threading.Event()

            def _slow_fork_b(*args, **kwargs):
                fork_entered.set()
                release_fork.wait(timeout=5.0)
                return real_cold_cut(*args, **kwargs)

            with mock.patch.object(srv_mod, "read_cold_fork_cut", side_effect=_slow_fork_b):
                t_fork_b = asyncio.create_task(srv.fork_session("SRC_B", new_session_id="DEST_B"))
                while not fork_entered.is_set():
                    await asyncio.sleep(0.005)
                t_open_b = asyncio.create_task(srv.open_session("SRC_B"))
                await asyncio.sleep(0.03)
                assert not t_open_b.done(), "open_session(source) MUST wait while cold head fork holds fork_source"
                release_fork.set()
                db, sb = await asyncio.wait_for(asyncio.gather(t_fork_b, t_open_b), timeout=5.0)
                assert db.view()["sessionId"] == "DEST_B" and sb.view()["sessionId"] == "SRC_B"
                await db.close()
                await sb.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_v0_10_0_r1_p2_1_p2_2_p2_3_hardening(tmp_path: Path):
    """[P2-1, P2-2, P2-3] Shallow request candidate, _rows_aligned row0 digest, explicit metadata:None tail, and _truncate republish."""

    async def run() -> None:
        data_dir = tmp_path / "vol_p2"
        prof = define_profile(id="main", instructions="P2.", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol([{"text": f"resp-{i}-" + ("P" * 9000), "stop": "stop"} for i in range(12)]),
        )
        try:
            s = await srv.create_session(session_id="S_P2", profile_id="main", metadata={"initial": True})
            for i in range(12):
                await s.submit(f"prompt-{i}")
                await s.when_idle(timeout_s=5.0)
            await s.close()

            s_dir = data_dir / "sessions" / "S_P2"
            j_path = s_dir / "journal.jsonl"
            idx_dir = s_dir / "index"

            # [P2-1] Direct read of latest request:<ref> on warm session uses shallow candidate for prior requests (bounded preads!)
            s_warm = await srv.open_session("S_P2")
            assert s_warm._journal.fast is not None
            latest_req_key = max(
                (k for k in s_warm._journal.secondary_meta.key_order if k.startswith("request:")),
                key=lambda k: s_warm._journal.secondary_meta.latest_seq[k],
            )
            s_warm._journal._prefix_pread_count = 0
            req_val = s_warm._journal.records.get(latest_req_key)
            assert isinstance(req_val, dict) and isinstance(req_val.get("result"), dict)
            # Shallow request candidate reads each referenced msg/req line O(1) without cascading prior request.messages!
            # (12 turns = 12 msg lines + 12 req lines + 1 target req line; deep cascade would be O(N^2)!)
            assert s_warm._journal._prefix_pread_count <= 28
            await s_warm.close()

            # [P2-2a] _rows_aligned MUST reject rows[0]["digest"] != manifest.session.initializationCommitDigest
            manifest_path = idx_dir / "manifest.json"
            orig_manifest_bytes = manifest_path.read_bytes()
            manifest = json.loads(orig_manifest_bytes.decode("utf-8"))
            orig_gen = manifest["index"]["generation"]
            orig_idx_file = idx_dir / "g" / f"{orig_gen}.idx"
            orig_idx_bytes = orig_idx_file.read_bytes()
            rows = [json.loads(ln) for ln in orig_idx_bytes.decode("utf-8").splitlines() if ln.strip()]
            rows[0]["digest"] = "0" * 64
            tampered_bytes = journal_index.serialize_rows(rows)
            tampered_gen = hashlib.sha256(tampered_bytes).hexdigest()
            tampered_idx_file = idx_dir / "g" / f"{tampered_gen}.idx"
            tampered_idx_file.write_bytes(tampered_bytes)
            tampered_manifest = json.loads(orig_manifest_bytes.decode("utf-8"))
            tampered_manifest["index"]["generation"] = tampered_gen
            tampered_manifest["index"]["sha256"] = tampered_gen
            tampered_manifest["index"]["bytes"] = len(tampered_bytes)
            manifest_path.write_text(journal_index.canonical_json(tampered_manifest), encoding="utf-8")

            obs = journal_index.observe_source(j_path)
            verdict = journal_index.classify_source(
                j_path, obs["stat"], verify_index=True, index_dir=idx_dir, session_id="S_P2"
            )
            assert verdict["kind"] == "reject" and verdict["reason"] == journal_index.GENERATION_MALFORMED
            # Restore original index files
            manifest_path.write_bytes(orig_manifest_bytes)
            tampered_idx_file.unlink(missing_ok=True)

            # [P2-3] Warm open with trailing torn garbage -> _truncate() arms force_publish -> close() updates mtimeNs -> next open stays FAST!
            with j_path.open("ab") as fh:
                fh.write(b'{"version":1,"seq":9999,"changes":[{"id":"partial_garbage')
            s_torn = await srv.open_session("S_P2")
            assert s_torn._journal.fast is not None
            await s_torn.close()
            # Reopen with stat_signals check -> MUST STILL hit fast path!
            s_after_trunc = await srv.open_session("S_P2")
            assert s_after_trunc._journal.fast is not None, "_truncate() MUST trigger manifest republish on close()"
            await s_after_trunc.close()

            # [P2-2b] _try_advance_summary_tail clears metadata when tail session:meta sets explicit `"metadata": None`
            next_seq = json.loads(manifest_path.read_text(encoding="utf-8"))["frontier"]["seq"] + 1
            meta_clear_row = {
                "version": 1,
                "seq": next_seq,
                "changes": [
                    {
                        "id": "session:meta",
                        "value": {
                            "schemaVersion": 6,
                            "sessionId": "S_P2",
                            "rootProfileId": "main",
                            "foregroundConversationId": "main",
                            "createdAt": "2026-01-01T00:00:00.000Z",
                            "updatedAt": "2099-01-01T00:00:00.000Z",
                            "metadata": None,
                        },
                    }
                ],
            }
            with j_path.open("ab") as fh:
                fh.write((json.dumps(meta_clear_row, separators=(",", ":")) + "\n").encode("utf-8"))
            sums = await srv.list_session_summaries()
            s_p2_sum = next(x for x in sums if x["sessionId"] == "S_P2")
            assert s_p2_sum["status"] == "ok"
            assert "metadata" not in s_p2_sum, "explicit metadata:None in tail MUST clear cached metadata"
            assert s_p2_sum["updatedAt"] == "2099-01-01T00:00:00.000Z"
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# 9. Round 2 Independent Architecture Review Regressions
#    (P0-1, P0-2, P1-1, P1-2 + write_generation_file tamper self-heal)
# ==============================================================================


def test_v0_10_0_r2_p0_1_mid_tail_and_torn_tail_digest_drift_no_duplicate_and_self_heal(tmp_path: Path):
    """[R2 P0-1] Mid-tail & torn-tail _DigestDrift MUST NOT duplicate rows/version_seqs or clobber _derived['published']."""

    async def run() -> None:
        data_dir = tmp_path / "vol_r2_p01"
        prof = define_profile(id="main", instructions="R2 P0-1.", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol([
                {"text": "turn0-" + ("A" * 9500), "stop": "stop"},
                {"text": "turn0-torn-" + ("B" * 9500), "stop": "stop"},
            ]),
        )
        try:
            # Helper: inject logical digest drift on conv:main:msg:1 in g/<gen>.idx with valid accepted manifest
            def _inject_prefix_msg1_drift(target_idx_dir: Path) -> None:
                m_path = target_idx_dir / "manifest.json"
                manifest = json.loads(m_path.read_text(encoding="utf-8"))
                old_gen = manifest["index"]["generation"]
                old_file = target_idx_dir / "g" / f"{old_gen}.idx"
                rows = [json.loads(ln) for ln in old_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
                changed = False
                for row in rows:
                    for pair in row["ids"]:
                        if pair[0] == "conv:main:msg:1":
                            pair[1] = "e" * 64
                            changed = True
                assert changed is True
                drifted_bytes = journal_index.serialize_rows(rows)
                new_gen = hashlib.sha256(drifted_bytes).hexdigest()
                (target_idx_dir / "g" / f"{new_gen}.idx").write_bytes(drifted_bytes)
                if new_gen != old_gen:
                    old_file.unlink(missing_ok=True)
                manifest["index"]["generation"] = new_gen
                manifest["index"]["sha256"] = new_gen
                manifest["index"]["bytes"] = len(drifted_bytes)
                manifest["verification"]["stateDigest"] = journal_index.fold_rows_latest(
                    rows, manifest["frontier"]["seq"]
                )
                m_path.write_text(journal_index.canonical_json(manifest), encoding="utf-8")

            # (a) Mid-tail _DigestDrift with >= 2 tail lines (tail line 1 codec-references prefix conv:main:msg:1!)
            s = await srv.create_session(session_id="S_R2_TAIL", profile_id="main")
            await s.submit("u0")
            await s.when_idle(timeout_s=5.0)
            msg1 = s.messages("main")[1]
            assert isinstance(msg1.get("responseRef"), str) and msg1["responseRef"]
            await s.close()

            s_dir = data_dir / "sessions" / "S_R2_TAIL"
            j_path = s_dir / "journal.jsonl"
            idx_dir = s_dir / "index"
            assert (idx_dir / "manifest.json").is_file()

            # Append 2 real codec tail lines without republishing index:
            #   seq N+1: request:r-tail-ref whose `messages` embeds msg1 (encoded via response.encode -> refs conv:main:msg:1!)
            #   seq N+2: note:tail-after
            j_append = Journal(
                j_path,
                session_id="S_R2_TAIL",
                response_artifacts_dir=s_dir / "artifacts",
                index_dir=idx_dir,
            )
            j_append.suppress_derived_publication()
            j_append.append([
                {
                    "id": "request:r-tail-ref",
                    "value": {
                        "requestRef": "r-tail-ref",
                        "owner": {"conversationId": "main"},
                        "messages": [msg1],
                    },
                }
            ])
            j_append.append([{"id": "note:tail-after", "value": {"ok": True}}])
            expected_seq = j_append.seq
            j_append.close()

            _inject_prefix_msg1_drift(idx_dir)
            s_open = await srv.open_session("S_R2_TAIL")
            assert s_open._journal.fast is None, "mid-tail drift MUST fall back to dense"
            assert s_open._journal.seq == expected_seq
            assert len(s_open._journal._rows) == expected_seq
            assert [r["seq"] for r in s_open._journal._rows] == list(range(1, expected_seq + 1))
            for k, seqs in s_open._journal.secondary_meta.version_seqs.items():
                assert len(seqs) == len(set(seqs)), f"duplicate version_seqs for {k}: {seqs}"
            assert s_open._journal._derived["published"] is None
            assert s_open._journal._derived["force_publish"] is True
            assert s_open._journal.records.get("request:r-tail-ref")["messages"][0] == msg1
            assert s_open._journal.records.get("note:tail-after") == {"ok": True}
            await s_open.close()  # self-heals index/!

            # Reopen after close -> healed fast path!
            s_healed = await srv.open_session("S_R2_TAIL")
            assert s_healed._journal.fast is not None
            assert s_healed._journal.seq == expected_seq
            assert s_healed.messages("main")[1] == msg1
            await s_healed.close()

            # (b) Valid torn-tail _DigestDrift (last line lacks '\n' AND codec-references drifted prefix conv:main:msg:1)
            s_t = await srv.create_session(session_id="S_R2_TORN", profile_id="main")
            await s_t.submit("u0-torn")
            await s_t.when_idle(timeout_s=5.0)
            torn_msg1 = s_t.messages("main")[1]
            await s_t.close()

            torn_dir = data_dir / "sessions" / "S_R2_TORN"
            torn_j = torn_dir / "journal.jsonl"
            torn_idx = torn_dir / "index"
            j_t_append = Journal(
                torn_j,
                session_id="S_R2_TORN",
                response_artifacts_dir=torn_dir / "artifacts",
                index_dir=torn_idx,
            )
            j_t_append.suppress_derived_publication()
            j_t_append.append([
                {
                    "id": "request:r-torn-ref",
                    "value": {
                        "requestRef": "r-torn-ref",
                        "owner": {"conversationId": "main"},
                        "messages": [torn_msg1],
                    },
                }
            ])
            expected_torn_seq = j_t_append.seq
            j_t_append.close()

            # Strip trailing '\n' from final committed line to create a valid torn tail!
            raw_t = torn_j.read_bytes()
            assert raw_t.endswith(b"\n")
            torn_j.write_bytes(raw_t[:-1])

            _inject_prefix_msg1_drift(torn_idx)
            j_torn = Journal(
                torn_j,
                session_id="S_R2_TORN",
                response_artifacts_dir=torn_dir / "artifacts",
                index_dir=torn_idx,
            )
            assert j_torn.fast is None, "torn-tail drift MUST fall back to dense"
            assert j_torn.seq == expected_torn_seq
            assert len(j_torn._rows) == expected_torn_seq
            assert [r["seq"] for r in j_torn._rows] == list(range(1, expected_torn_seq + 1))
            for k, seqs in j_torn.secondary_meta.version_seqs.items():
                assert len(seqs) == len(set(seqs)), f"duplicate version_seqs for {k}: {seqs}"
            assert j_torn._derived["published"] is None
            assert j_torn._derived["force_publish"] is True
            assert j_torn.records.get("request:r-torn-ref")["messages"][0] == torn_msg1
            j_torn.close()  # self-heals index/!

            j_torn_healed = Journal(
                torn_j,
                session_id="S_R2_TORN",
                response_artifacts_dir=torn_dir / "artifacts",
                index_dir=torn_idx,
            )
            try:
                assert j_torn_healed.fast is not None
                assert j_torn_healed.seq == expected_torn_seq
            finally:
                j_torn_healed.close()

            # (c) write_generation_file MUST detect and atomically replace a tampered same-name .idx file
            healed_manifest = json.loads((torn_idx / "manifest.json").read_text(encoding="utf-8"))
            gen = healed_manifest["index"]["generation"]
            gen_path = torn_idx / "g" / f"{gen}.idx"
            orig_gen_bytes = gen_path.read_bytes()
            gen_path.write_bytes(b"TAMPERED_BYTES")
            journal_index.write_generation_file(str(torn_idx), gen, orig_gen_bytes)
            assert gen_path.read_bytes() == orig_gen_bytes
        finally:
            await srv.close()

    asyncio.run(run())


def test_v0_10_0_r2_p0_2_list_session_summaries_tampered_manifest_frontier_seq_falls_back(tmp_path: Path):
    """[R2 P0-2] Tampered manifest.json frontier.seq MUST fall back to authoritative journal.jsonl (ok), while real tail corruption stays corrupt."""

    async def run() -> None:
        data_dir = tmp_path / "vol_r2_p02"
        prof = define_profile(id="main", instructions="R2 P0-2.", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol([]),
        )
        try:
            s = await srv.create_session(session_id="S_MSEQ", profile_id="main", metadata={"k": "v"})
            await s.submit("turn 0")
            await s.when_idle(timeout_s=5.0)
            await s.close()

            # Add Turn 1 without republishing index so tail exists beyond frontierOffset
            s2 = await srv.open_session("S_MSEQ")
            await s2.submit("turn 1")
            await s2.when_idle(timeout_s=5.0)
            expected_updated = s2._journal.compute_active_summary()["updatedAt"]
            s2._journal.suppress_derived_publication()
            await s2.close()

            s_dir = data_dir / "sessions" / "S_MSEQ"
            m_path = s_dir / "index" / "manifest.json"
            manifest = json.loads(m_path.read_text(encoding="utf-8"))
            manifest["frontier"]["seq"] = 999  # tampered frontier.seq!
            tampered_raw = journal_index.canonical_json(manifest).encode("utf-8")
            m_path.write_bytes(tampered_raw)

            # (a) Tampered manifest.json frontier.seq with intact journal.jsonl -> MUST return status == "ok", 0 writes!
            sums = await srv.list_session_summaries()
            item = next(x for x in sums if x["sessionId"] == "S_MSEQ")
            assert item["status"] == "ok"
            assert item["messageCount"] == 4
            assert item["updatedAt"] == expected_updated
            assert item["metadata"] == {"k": "v"}
            assert m_path.read_bytes() == tampered_raw, "list_session_summaries MUST NOT mutate manifest.json"

            # (b) Genuinely corrupted tail line in journal.jsonl -> MUST still return status == "corrupt"!
            with (s_dir / "journal.jsonl").open("ab") as fh:
                fh.write(b"{genuinely-corrupt-tail-json\n")
            sums_bad = await srv.list_session_summaries()
            item_bad = next(x for x in sums_bad if x["sessionId"] == "S_MSEQ")
            assert item_bad == {
                "sessionId": "S_MSEQ",
                "status": "corrupt",
                "isOpen": False,
                "errorCode": "corrupt-session",
            }
        finally:
            await srv.close()

    asyncio.run(run())


def test_v0_10_0_r2_p1_1_cold_delete_cancellation_and_open_delete_skips_index_publish(tmp_path: Path):
    """[R2 P1-1] Cancelled cold delete_session holds gate until worker exits; open delete skips index publish."""

    async def run() -> None:
        data_dir = tmp_path / "vol_r2_p11"
        prof = define_profile(id="main", instructions="R2 P1-1.", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=data_dir,
            storage=StorageOptions(lock_scope="session", layout="per-session-dir"),
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol([]),
        )
        try:
            # (a) Cold delete_session cancelled mid-worker (after acquiring VolumeLock)
            s = await srv.create_session(session_id="S_COLD_DEL", profile_id="main")
            await s.submit("hello cold del")
            await s.when_idle(timeout_s=5.0)
            await s.close()

            from solaris_agent.server import session_lifecycle as srv_mod

            real_first_meta = srv_mod.first_line_meta_info
            worker_has_lock = threading.Event()
            release_worker = threading.Event()

            def _gated_first_meta(path):
                worker_has_lock.set()
                release_worker.wait(timeout=5.0)
                return real_first_meta(path)

            with mock.patch.object(srv_mod, "first_line_meta_info", side_effect=_gated_first_meta):
                del_task = asyncio.create_task(srv.delete_session("S_COLD_DEL"))
                while not worker_has_lock.is_set():
                    await asyncio.sleep(0.005)
                del_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await del_task

                # Gate MUST remain held while worker still holds cold_lock!
                assert "S_COLD_DEL" in srv._deleting_sessions
                assert srv._exclusive_ops.get("S_COLD_DEL") == "delete"
                with pytest.raises(ServiceError) as exc_busy:
                    await srv.open_session("S_COLD_DEL")
                assert exc_busy.value.code == "session-busy" and exc_busy.value.status == 409

                release_worker.set()
                # Wait briefly for worker's finally to release lock & gate
                for _ in range(100):
                    if "S_COLD_DEL" not in srv._deleting_sessions:
                        break
                    await asyncio.sleep(0.01)
                assert "S_COLD_DEL" not in srv._deleting_sessions
                assert "S_COLD_DEL" not in srv._exclusive_ops

            # Worker aborted before _atomic_cleanup_session_files -> session intact & immediately openable (0 409!)
            reopened = await srv.open_session("S_COLD_DEL")
            assert reopened.view()["sessionId"] == "S_COLD_DEL"
            await reopened.close()

            # (b) Open delete_session skips unnecessary index publication on close
            s_open_del = await srv.create_session(session_id="S_OPEN_DEL", profile_id="main")
            await s_open_del.submit("turn before delete")
            await s_open_del.when_idle(timeout_s=5.0)
            publish_calls = 0
            orig_build = s_open_del._journal._build_publication

            def _spy_build():
                nonlocal publish_calls
                publish_calls += 1
                return orig_build()

            with mock.patch.object(s_open_del._journal, "_build_publication", side_effect=_spy_build):
                await srv.delete_session("S_OPEN_DEL")
            assert publish_calls == 0, "delete_session on open session MUST skip index publication on close"
            assert not (data_dir / "sessions" / "S_OPEN_DEL").exists()
        finally:
            await asyncio.wait_for(srv.close(), timeout=3.0)

    asyncio.run(run())


def test_v0_10_0_r2_p1_2_worker_error_plus_concurrent_cancel_during_lock_close_zero_409(tmp_path: Path):
    """[R2 P1-2] Worker error (local_ok=False) + concurrent cancel during VolumeLock.close() MUST NOT release gate early."""

    async def run() -> None:
        data_dir = tmp_path / "vol_r2_p12"
        prof = define_profile(id="main", instructions="R2 P1-2.", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=data_dir,
            storage=StorageOptions(lock_scope="session", layout="per-session-dir"),
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol([]),
        )
        try:
            s = await srv.create_session(session_id="S_ERR_CAN", profile_id="main")
            await s.close()

            from solaris_agent.storage.lock import VolumeLock

            lock_close_started = threading.Event()
            allow_lock_close = threading.Event()
            orig_lock_close = VolumeLock.close
            gate_armed = True

            def _slow_lock_close(self_lk):
                nonlocal gate_armed
                if gate_armed and self_lk.path.parent.name == "S_ERR_CAN":
                    gate_armed = False
                    lock_close_started.set()
                    allow_lock_close.wait(timeout=5.0)
                return orig_lock_close(self_lk)

            def _fail_after_lock(paths, *, cancel_event=None):
                raise ServiceError("corrupt-session", 503)

            with (
                mock.patch.object(srv, "_open_journal_sync", side_effect=_fail_after_lock),
                mock.patch.object(VolumeLock, "close", _slow_lock_close),
            ):
                t_open = asyncio.create_task(srv.open_session("S_ERR_CAN"))
                # Wait until worker hit error (local_ok=False) AND entered acquired_lock.close()!
                while not lock_close_started.is_set():
                    await asyncio.sleep(0.005)
                # Cancel outer open_session RIGHT WHILE worker is mid-cleanup inside VolumeLock.close()!
                t_open.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await t_open

            # Immediately launch real reopen BEFORE worker exits VolumeLock.close()!
            t_reopen = asyncio.create_task(srv.open_session("S_ERR_CAN"))
            await asyncio.sleep(0.03)
            assert not t_reopen.done(), "reopen MUST wait until worker finishes VolumeLock.close()!"

            allow_lock_close.set()
            s_ok = await asyncio.wait_for(t_reopen, timeout=5.0)
            assert s_ok.view()["sessionId"] == "S_ERR_CAN"
            await s_ok.close()
        finally:
            await asyncio.wait_for(srv.close(), timeout=3.0)

    asyncio.run(run())
