#!/usr/bin/env python3
"""Verify that the built ``solaris-agent`` wheel is self-contained and consumable out-of-tree.

Builds a wheel from an isolated temporary copy of ``pyproject.toml``, ``README.md``,
``LICENSE``, and ``src/``, verifies all 8 packaged prompt assets and zero runtime
dependencies, installs the wheel into a fresh virtual environment, and exercises
Layers 1–5 + v0.6.0 SettleGate, TaskBoard, fork_session + v0.7.0 StorageOptions
and session-scoped locking + v0.8.0 dynamic HostSurface, ToolPool, 3-layer
overrides, list_tools, and sideband tools_mode + v0.9.0 Agent Skills discovery,
resolve_spawn, load_skill, read_artifact, and Schema v6 + v0.10.0 lazy session open,
indexed reads (messages_page, message_summaries, tool_facts_by_refs),
list_session_summaries, and lock-free inspect_session + v0.11.0 unified in-memory
SkillLoader, Session.update_metadata, branches, turns, tool_facts, and read_artifact +
v0.12.0 binding-only followUp drain, tool callId/arguments/schedule inspection,
zero-disk-I/O artifact_source, and 16th WatchStream usage event + v0.13.0
Profile.limits.modelRetry in-step backoff retry, 17th WatchStream attempt_retry
event, aligned delta fields, bounded prose-free Error.details, and read-time
retryable projection + v0.14.0 multi-protocol provider per-model overrides and
resolve_effective_provider + v0.15.0 tool call arguments integrity, Anthropic
replay hardening, and context-percentage-aware tool output limits + v0.17.0
shared L2 wire projection, built-in conversation_terminate, convergent subtree terminate,
and root survival invariant (409 cannot-close-root) + v0.18.0 model/effort full
lifecycle, conversations.configure(), built-in conversation_configure, 18th WatchEvent
conversation_binding, cross-protocol/same-key gateway hardening (route_handoff),
1M compaction recovery loop, O(1) upward token calibration, and narrowed update_surface +
v0.19.0 Schema v7, native role="event" runtime events, built-in conversation_delegate &
delegated turns, usage-statistics@0.4.0, and confirmed maxSessionTokens quota +
v0.20.0 Pre-1.0 Public API Freeze (terminate/post_to_inbox/resume_all/maxOpenChildren,
structured configure() receipt, private _journal/_surface, deep-cloned catalog isolation,
REASONING_EFFORTS export, and strict 6-layer AST DAG)
strictly through the public ``solaris_agent`` root exports.

Run from ``python/``:
    .venv/bin/python scripts/check-package.py
    .venv/bin/python scripts/check-package.py --mcp
"""

import argparse
import email
import importlib.util
import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
EXPECTED_VERSION = re.search(
    r'^version = "([^"]+)"',
    (PROJECT_ROOT / "pyproject.toml").read_text(encoding="utf-8"),
    re.M,
).group(1)
EXPECTED_PROMPTS = {
    "solaris_agent/runtime/prompts/compaction/selective-plan.md",
    "solaris_agent/runtime/prompts/foundation/baseline.md",
    "solaris_agent/runtime/prompts/foundation/guard.md",
    "solaris_agent/runtime/prompts/interaction/ask-user.md",
    "solaris_agent/runtime/prompts/runtime/delegation.md",
    "solaris_agent/runtime/prompts/runtime/submit-output.md",
    "solaris_agent/runtime/prompts/runtime/task-board.md",
    "solaris_agent/runtime/prompts/scheduling/base.md",
}
EXTRA_MARKER = re.compile(r'extra\s*==\s*["\']([^"\']+)["\']')

CONSUMER = r'''
import asyncio
import importlib
import json
import sys
import tempfile
from pathlib import Path

import solaris_agent
from solaris_agent import (
    BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES,
    DEFAULT_BINDING_FALLBACK,
    DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
    DEFAULT_MODEL_ERROR_POLICY,
    DEFAULT_RECALL_MAX_PAGE_BYTES,
    DEFAULT_RECALL_SPINE_MAX_BYTES,
    DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO,
    DEFAULT_WATCH_QUEUE_BYTES,
    DEFAULT_WATCH_QUEUE_ITEMS,
    DefaultModelErrorDecision,
    DefaultProtocol,
    ERROR_CONTENT_MAX_BYTES,
    MAX_CONFIGURED_WATCH_QUEUE_BYTES,
    MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
    MAX_PARTIAL_OUTPUT_BLOCKS,
    MAX_PARTIAL_OUTPUT_REASONING_BYTES,
    MAX_PARTIAL_OUTPUT_TEXT_BYTES,
    MAX_RECALL_MAX_PAGE_BYTES,
    MAX_RECALL_SPINE_MAX_BYTES,
    MAX_TOOL_OUTPUT_BYTES,
    MAX_TOOL_OUTPUT_CONTEXT_RATIO,
    MIN_BATCH_PER_CALL_OUTPUT_BYTES,
    MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES,
    MIN_RECALL_MAX_PAGE_BYTES,
    MIN_TOOL_OUTPUT_BYTES,
    MIN_WATCH_QUEUE_BYTES,
    MIN_WATCH_QUEUE_ITEMS,
    MODEL_ERROR_PURPOSES,
    McpToolSource,
    ModelError,
    ModelErrorContext,
    ModelErrorDecision,
    ModelErrorSnapshot,
    PERSISTENT_RUNTIME_EVENT_KINDS,
    ProxyConfig,
    REASONING_EFFORTS,
    RESERVED_TOOL_NAMES,
    RUNTIME_EVENT_KINDS,
    SESSION_SCHEMA_VERSION,
    ServiceError,
    SessionInspector,
    SidebandCommit,
    SkillLoader,
    SpawnResolution,
    StorageOptions,
    TOOL_OUTPUT_BYTES_PER_TOKEN,
    TRANSIENT_RUNTIME_EVENT_KINDS,
    ToolGroupUpdate,
    UpstreamRawError,
    WATCH_EVENT_TYPES,
    WatchOptions,
    WatchServerOptions,
    WatchStream,
    __version__,
    create_agent_server,
    create_skill_loader,
    define_profile,
    define_tool,
    discover_skills,
    intersect_group_patterns,
    parse_skill_markdown,
    resolve_effective_provider,
    resolve_single_tool_output_limit,
    resolve_tool_output_limit,
)
from solaris_agent.definitions import resolve_effective_provider as def_resolve_effective_provider
assert resolve_effective_provider is def_resolve_effective_provider

MODE = sys.argv[1] if len(sys.argv) > 1 else "default"
PACKAGE_FILE = Path(solaris_agent.__file__).resolve()
PREFIX = Path(sys.prefix).resolve()
assert PREFIX in PACKAGE_FILE.parents and "site-packages" in PACKAGE_FILE.parts, f"wrong import: {PACKAGE_FILE}"

if MODE == "default":
    try:
        importlib.import_module("mcp")
        raise SystemExit("mcp should be absent in default wheel")
    except ImportError:
        pass
else:
    importlib.import_module("mcp")
    from solaris_agent import define_mcp_tools
    src = define_mcp_tools(command=["python3", "-m", "mcp_stub"], name_prefix="ext_")
    assert src.name_prefix == "ext_"

PROV = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://api.example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "k"},
    "models": [{"id": "fast", "contextTokens": 32000, "maxOutputTokens": 4000}],
}

class OfflineProto:
    def __init__(self, script):
        self._script = script
        self._i = 0

    async def stream(self, req):
        item = self._script[self._i] if self._i < len(self._script) else {"text": "ok", "stop": "stop"}
        self._i += 1
        yield {
            "type": "result",
            "text": item.get("text", ""),
            "blocks": [{"type": "text", "text": item.get("text", "")}] if item.get("text") else [],
            "stop": item.get("stop", "stop"),
            **({"toolCalls": item["toolCalls"]} if item.get("toolCalls") else {}),
            "usage": {"input": 10, "output": 5},
            "finalFields": ["input", "output"],
        }

async def main():
    with tempfile.TemporaryDirectory() as td:
        assert callable(getattr(DefaultProtocol(), "stream", None))
        echo = define_tool(
            name="echo",
            description="Echo",
            usage_prompt="Echo back text.",
            parameters={"type": "object", "required": ["v"], "properties": {"v": {"type": "string"}}},
            execute=lambda args, ctx: {"echoed": args["v"], "meta": ctx.conversation_metadata},
        )
        prof = define_profile(
            id="main",
            instructions="Consumer check",
            models={"default": "prov/fast"},
            tools=["echo"],
            deferred_tools=["echo"],
            completion={
                "mode": "strict",
                "outputSchema": {"type": "object", "required": ["result"], "properties": {"result": {"type": "string"}}},
                "onBeforeSettle": lambda ctx: {"action": "settle"},
            },
            tool_scheduling={"maxConcurrentTools": 2},
            human_interaction={"allowAskUser": True, "askTimeoutMs": 5000},
            task_board={"requireCleanOnSettle": False},
        )
        session_box = []
        srv = create_agent_server(
            data_dir=Path(td),
            profiles=[prof],
            providers=[PROV],
            registered_tools=[echo],
            protocol=OfflineProto([
                {"stop": "tools", "toolCalls": [{
                    "id": "discover", "name": "search_tools", "arguments": json.dumps({"query": "ech"})
                }]},
                {"stop": "tools", "toolCalls": [{
                    "id": "admit", "name": "search_tools", "arguments": json.dumps({"names": ["echo"]})
                }]},
                {"text": "", "stop": "tools", "toolCalls": [{"id": "e1", "name": "echo", "arguments": json.dumps({"v": "hi"})}]},
                {"text": "", "stop": "tools", "toolCalls": [{"id": "a1", "name": "ask_user", "arguments": json.dumps({"question": "ok?"})}]},
                {"text": "", "stop": "tools", "toolCalls": [{"id": "s1", "name": "submit_turn_output", "arguments": json.dumps({"result": "PASS"})}]},
                {"text": "probe-ok", "stop": "stop"},
            ]),
            on_interaction=lambda r: session_box and asyncio.create_task(
                session_box[0].interactions.resolve(r["interactionId"], {"answer": "yes"})
            ),
            resolve_spawn=lambda ctx: SpawnResolution(metadata=ctx.parent_metadata),
        )
        try:
            sess = await srv.create_session(
                session_id="pkg-s1",
                profile_id="main",
                metadata={"env": "wheel-test"},
                initial_tasks=[{"id": "t1", "title": "Consumer task", "status": "done"}],
            )
            session_box.append(sess)
            await sess.submit("run end-to-end")
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["output"] == {"result": "PASS"}
            assert sess.task_board()["rev"] == 1
            facts = {fact["callId"]: fact["callRef"] for fact in sess.tool_facts()}
            assert sess.tool_value(facts["discover"]) == {
                "tools": [{"name": "echo", "description": "Echo", "group": "default", "kind": "custom"}],
                "admitted": [],
                "totalMatched": 1,
            }
            assert sess.tool_value(facts["admit"])["admitted"] == ["echo"]
            assert sess.tool_value(facts["e1"])["echoed"] == "hi"
            pr = await sess.conversations.foreground().probe(prompt="status?")
            assert pr["text"] == "probe-ok"

            assert (Path(td) / ".lock").is_file()
            assert not (Path(td) / ".solaris-agent.lock").exists()
            assert (Path(td) / "sessions" / "pkg-s1" / "journal.jsonl").is_file()

            forked = await srv.fork_session("pkg-s1", new_session_id="pkg-fork-1")
            assert forked.turns("main")[-1]["output"] == {"result": "PASS"}
            assert forked.task_board()["rev"] == 1
            assert (Path(td) / "sessions" / "pkg-fork-1" / "journal.jsonl").is_file()
            await forked.close()
            await sess.close()

            reopened = await srv.open_session("pkg-s1")
            assert reopened.turns("main")[-1]["output"] == {"result": "PASS"}
            assert next(tool for tool in reopened.list_tools() if tool["name"] == "echo")["admitted"]
            await reopened.close()
        finally:
            await srv.close()

        # v0.7.0 StorageOptions & lock_scope="session" out-of-tree check
        sess_dir = Path(td) / "session_scope"
        sess_storage = StorageOptions(
            lock_scope="session",
            lock_file=".pkg.lock",
            layout="per-session-dir",
            sessions_dir="",
            journal_file="events.jsonl",
        )
        p_simple = define_profile(id="main", instructions="Simple", models={"default": "prov/fast"})
        srv_a = create_agent_server(
            data_dir=sess_dir,
            storage=sess_storage,
            profiles=[p_simple],
            providers=[PROV],
            protocol=OfflineProto([{"text": "a-ok", "stop": "stop"}]),
        )
        srv_b = create_agent_server(
            data_dir=sess_dir,
            storage=sess_storage,
            profiles=[p_simple],
            providers=[PROV],
            protocol=OfflineProto([{"text": "b-ok", "stop": "stop"}]),
        )
        try:
            sa = await srv_a.create_session(session_id="S_A", profile_id="main")
            sb = await srv_b.create_session(session_id="S_B", profile_id="main")
            assert (sess_dir / "S_A" / "events.jsonl").is_file()
            assert (sess_dir / "S_A" / ".pkg.lock").is_file()
            assert (sess_dir / "S_B" / "events.jsonl").is_file()
            try:
                await srv_b.open_session("S_A")
                raise SystemExit("expected 409 session-already-open")
            except ServiceError as exc:
                assert exc.code == "session-already-open" and exc.status == 409
            await sa.close()
            await sb.close()
        finally:
            await srv_b.close()
            await srv_a.close()

        # v0.8.0 .. v0.20.0 Dynamic HostSurface, ToolPool, 3-layer overrides,
        # list_tools, sideband tools_mode, live SkillLoader (zero .skill-blobs / skills.json), update_metadata,
        # branches(), turns(branch_id=...), read_artifact(), artifact_source(), include_arguments, usage & attempt_retry
        # WatchEvents, modelRetry, lazy index v9, list_session_summaries, inspect_session, multi-protocol provider overrides,
        # tool arguments integrity, context-aware output limits, conversation_terminate, conversation_configure,
        # conversation_delegate, route_handoff, Schema v7 & usage-statistics@0.4.0, Pre-1.0 API Freeze
        assert __version__ == "2.0.0"
        assert DEFAULT_RECALL_MAX_PAGE_BYTES == 16_384
        assert MIN_RECALL_MAX_PAGE_BYTES == 2_048
        assert MAX_RECALL_MAX_PAGE_BYTES == 65_536
        assert DEFAULT_RECALL_SPINE_MAX_BYTES == 2_048
        assert MAX_RECALL_SPINE_MAX_BYTES == 8_192
        assert MODEL_ERROR_PURPOSES == ("turn", "sideband", "probe", "compaction")
        assert MAX_PARTIAL_OUTPUT_TEXT_BYTES == 65_536
        assert MAX_PARTIAL_OUTPUT_REASONING_BYTES == 32_768
        assert MAX_PARTIAL_OUTPUT_BLOCKS == 64
        assert REASONING_EFFORTS == ("none", "minimal", "low", "medium", "high", "xhigh", "max")
        assert "conversation_terminate" in RESERVED_TOOL_NAMES
        assert "conversation_close" not in RESERVED_TOOL_NAMES
        assert "conversation_configure" in RESERVED_TOOL_NAMES
        assert "conversation_delegate" in RESERVED_TOOL_NAMES
        assert "route_handoff" in RESERVED_TOOL_NAMES
        assert SESSION_SCHEMA_VERSION == 8
        assert intersect_group_patterns(["mcp:*"], ["mcp:gh*", "other:*"]) == ["mcp:gh*"]

        parsed_md = parse_skill_markdown("---\nname: wheel-sk\ndescription: Wheel test skill\n---\nWheel skill body\n")
        assert parsed_md.skill is not None and parsed_md.skill.name == "wheel-sk"

        skills_root = Path(td) / "wheel_skills"
        (skills_root / "domain" / "demo").mkdir(parents=True)
        (skills_root / "domain" / "demo" / "SKILL.md").write_text(
            "---\nname: demo\ndescription: Demo skill\n---\nDemo body text\n",
            encoding="utf-8",
        )
        disc = discover_skills([skills_root])
        assert [s.id for s in disc.skills] == ["domain/demo"]

        loader = create_skill_loader(roots=[skills_root])
        assert isinstance(loader, SkillLoader)
        assert [s["id"] for s in loader.skills(prefix="domain/")] == ["domain/demo"]
        assert loader.get("domain/demo") is not None

        dyn_dir = Path(td) / "v0110_surface"
        big_tool = define_tool(
            name="big_echo",
            description="Returns large JSON evidence",
            parameters={"type": "object", "properties": {}},
            execute=lambda _a, _c: {"blob": "X" * 20000},
        )
        dyn_prof = define_profile(
            id="dyn",
            instructions="Dynamic consumer",
            models={"default": "prov/fast"},
            tools=["big_echo"],
            tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "eager"},
            knowledge={"allowedSkills": ["domain/*"]},
        )
        dyn_tool = define_tool(
            name="gh_ping",
            kind="mcp",
            description="Ping GH",
            parameters={"type": "object", "properties": {}},
            execute=lambda _a, _c: {"pong": True},
        )
        srv_dyn = create_agent_server(
            data_dir=dyn_dir,
            profiles=[dyn_prof],
            providers=[PROV],
            registered_tools=[big_tool],
            skill_loader=loader,
            protocol=OfflineProto([
                {"text": "", "stop": "tools", "toolCalls": [
                    {"id": "ls1", "name": "load_skill", "arguments": json.dumps({"id": "domain/demo"})},
                    {"id": "bg1", "name": "big_echo", "arguments": "{}"},
                ]},
                {"text": "loaded-ok", "stop": "stop"},
                {"text": "probe-disabled-ok", "stop": "stop"},
            ]),
        )
        try:
            listed_skills = srv_dyn.list_skills(prefix="domain/")
            assert [s["id"] for s in listed_skills] == ["domain/demo"]
            assert "body" not in listed_skills[0] and "filePath" not in listed_skills[0]

            sd = await srv_dyn.create_session(session_id="S_DYN", profile_id="dyn", metadata={"k": "v1"})
            assert not (dyn_dir / ".skill-blobs").exists()
            assert not (dyn_dir / "sessions" / "S_DYN" / "skills.json").exists()
            watch_stream = sd.watch()
            snap_ev = await watch_stream.__anext__()
            assert snap_ev["type"] == "snapshot"
            await sd.submit("load demo")
            # v0.12.0: binding-only followUp while active must be absorbed after turn without ghost turn!
            await sd.directive("followUp", [{"type": "maxOutputTokens", "maxOutputTokens": 2048}])
            await sd.when_idle(timeout_s=5.0)
            assert len(sd.turns("main")) == 1
            assert sd.turns("main")[-1]["output"] == "loaded-ok"
            assert sd.conversations.foreground().record()["activeBinding"]["maxOutputTokens"] == 2048
            # KV-cache safe: load_skill does NOT mutate activeBinding.loadedSkills
            assert sd.conversations.foreground().record()["activeBinding"]["loadedSkills"] == []
            watch_events = []
            while watch_stream._queue:
                watch_events.append(await watch_stream.__anext__())
            await watch_stream.aclose()
            tool_evs = [ev for ev in watch_events if ev.get("type") == "tool"]
            usage_evs = [ev for ev in watch_events if ev.get("type") == "usage"]
            assert any(ev.get("callId") == "ls1" and "rawArguments" in ev for ev in tool_evs)
            assert len(usage_evs) >= 2 and usage_evs[0].get("finalFields") == ["input", "output"]
            assert usage_evs[0]["usage"] == {"input": 10, "output": 5}

            # v0.11.0 update_metadata + Session.view() + branches() + turns() + read_artifact()
            updated_meta = await sd.update_metadata({"k": "v2", "nested": {"keep": None}}, touch_updated_at=True)
            assert updated_meta == {"k": "v2", "nested": {"keep": None}}
            assert sd.view()["metadata"] == updated_meta and isinstance(sd.view()["updatedAt"], str)
            assert sd.conversations.foreground().record()["metadata"] == {"k": "v1"}

            upd = await srv_dyn.update_surface(
                tool_groups={"mcp:github": ToolGroupUpdate(tools=[dyn_tool], delivery="eager")},
                workspace_instructions="Wheel WS",
            )
            assert upd["changed"] is True
            await upd["retired"]
            assert [t["name"] for t in srv_dyn.list_tools(kind="mcp")] == ["gh_ping"]
            assert srv_dyn.list_tools(owner="system") == []

            await sd.set_overrides({"toolGroups": {"mcp:github": "disabled"}}, scope="session")
            gh_item = next(t for t in sd.list_tools(kind="mcp") if t["name"] == "gh_ping")
            assert gh_item["status"] == "disabled_by_session" and gh_item["overrideScope"] == "session"

            pr_dis = await sd.conversations.foreground().probe(prompt="status", tools_mode="disabled")
            assert pr_dis["text"] == "probe-disabled-ok"

            # v0.10.0 / v0.11.0 indexed reads, branches, turns, read_artifact, list_session_summaries, SessionInspector
            page = sd.messages_page({"mode": "latest", "limit": 2})
            assert page["conversationId"] == "main" and len(page["items"]) == 2
            sums = sd.message_summaries(roles=["user", "assistant"], max_preview_chars=16)
            assert sums["totalMatching"] >= 2 and all(len(it["preview"]) <= 16 for it in sums["items"])
            tf_all = sd.tool_facts()
            assert len(tf_all) == 2
            assert all("callId" in f and "rawArguments" not in f for f in tf_all)
            tf_with_args = sd.tool_facts(include_arguments=True)
            ls_fact = next(f for f in tf_with_args if f["name"] == "load_skill")
            assert ls_fact["callId"] == "ls1" and "domain/demo" in ls_fact["rawArguments"]
            ev_ref = next(f["artifactRef"] for f in tf_all if f["name"] == "big_echo")
            ev_src = sd.artifact_source(ev_ref)
            assert ev_src is not None and ev_src["kind"] == "tool_evidence" and ev_src["toolName"] == "big_echo"
            art_slice = sd.read_artifact(ev_ref, offset=0, limit=128)
            assert art_slice["kind"] == "json" and len(art_slice["bytes"]) == 128 and art_slice["done"] is False
            assert art_slice["source"] == ev_src
            batch_tf = sd.tool_facts_by_refs([tf_all[0]["callRef"], "missing-ref"], include_arguments=True)
            assert len(batch_tf["items"]) == 1 and batch_tf["missing"] == ["missing-ref"]
            assert "rawArguments" in batch_tf["items"][0]

            branches = sd.branches()
            assert len(branches) == 1 and branches[0]["isCurrent"] is True and branches[0]["frozen"] is False
            b_id = branches[0]["branchId"]
            assert sd.turns(branch_id=b_id)[-1]["output"] == "loaded-ok"

            # Lock-free inspect_session while S_DYN is still open and locked!
            insp = await srv_dyn.inspect_session("S_DYN")
            assert isinstance(insp, SessionInspector)
            try:
                iview = insp.view()
                assert iview["sessionId"] == "S_DYN" and "implementation" not in iview
                assert iview["metadata"] == updated_meta
                assert insp.branches() == branches
                assert insp.turns(branch_id=b_id) == sd.turns(branch_id=b_id)
                assert insp.artifact_source(ev_ref) == ev_src
                assert insp.read_artifact(ev_ref, offset=0, limit=128) == art_slice
                assert insp.tool_facts(include_arguments=True) == tf_with_args
                assert insp.messages_page(mode="latest", limit=2)["items"] == page["items"]
                assert insp.message_summaries(roles=["user", "assistant"], max_preview_chars=16)["items"] == sums["items"]
                assert insp.tool_facts_by_refs([tf_all[0]["callRef"]], include_arguments=True)["items"][0]["rawArguments"] == batch_tf["items"][0]["rawArguments"]
                assert insp.usage() == sd.usage()
                assert set(insp.usage().keys()) == {"scope", "snapshot", "totals", "byModel", "byConversation", "byPurpose"}
                assert insp.usage()["totals"]["tokens"]["total"] > 0
                assert len(insp.list_safe_points()["items"]) >= 1
            finally:
                insp.close()
                insp.close()  # idempotent
            try:
                insp.view()
                raise SystemExit("expected 503 session-closed after inspector.close()")
            except ServiceError as exc:
                assert exc.code == "session-closed" and exc.status == 503

            open_summaries = await srv_dyn.list_session_summaries()
            assert len(open_summaries) == 1 and open_summaries[0]["status"] == "ok" and open_summaries[0]["isOpen"] is True
            assert open_summaries[0]["metadata"] == updated_meta
            await sd.close()
            assert (dyn_dir / "sessions" / "S_DYN" / "index" / "manifest.json").is_file()
            closed_summaries = await srv_dyn.list_session_summaries()
            assert len(closed_summaries) == 1 and closed_summaries[0]["status"] == "ok" and closed_summaries[0]["isOpen"] is False
            assert closed_summaries[0]["metadata"] == updated_meta
        finally:
            await srv_dyn.close()
            await loader.close()

        # v0.13.0 out-of-tree check: modelRetry in-step recovery, attempt_retry, aligned delta,
        # read-time retryable + details on failed turns(), and update_limits rejecting modelRetry
        class RetryProto:
            def __init__(self):
                self._n = 0

            async def stream(self, _req):
                self._n += 1
                if self._n == 1:
                    yield {"type": "delta", "kind": "text", "text": "partial"}
                    yield {"type": "usage", "usage": {"input": 12}, "finalFields": ["input"]}
                    raise ModelError(
                        "transport",
                        retryable=True,
                        details={"transport": {"source": "stream-read-exception", "elapsedMs": 15, "bytes": 128}},
                    )
                if self._n == 2:
                    yield {"type": "delta", "kind": "text", "text": "recovered"}
                    yield {
                        "type": "result",
                        "text": "recovered",
                        "blocks": [{"type": "text", "text": "recovered"}],
                        "stop": "stop",
                        "usage": {"input": 20, "output": 8},
                        "finalFields": ["input", "output"],
                    }
                    return
                raise ModelError(
                    "transport",
                    retryable=True,
                    details={"transport": {"source": "http-response-5xx", "elapsedMs": 7, "status": 503}},
                )

        retry_dir = Path(td) / "v0130_retry"
        p_retry = define_profile(
            id="ret",
            instructions="Retry consumer",
            models={"default": "prov/fast"},
            limits={"modelRetry": {"maxAttempts": 2, "initialDelayMs": 0, "maxDelayMs": 0, "retryOnMidStream": True}},
        )
        srv_ret = create_agent_server(
            data_dir=retry_dir,
            profiles=[p_retry],
            providers=[PROV],
            protocol=RetryProto(),
        )
        try:
            sr = await srv_ret.create_session(session_id="S_RET", profile_id="ret")
            try:
                await sr.update_limits({"modelRetry": {"maxAttempts": 1}})
                raise SystemExit("expected 400 invalid-limits for modelRetry")
            except ServiceError as exc:
                assert exc.code == "invalid-limits" and exc.status == 400
            ws = sr.watch()
            await ws.__anext__()
            await sr.submit("recover please")
            await sr.when_idle(timeout_s=5.0)
            assert sr.turns("main")[-1]["status"] == "completed"
            assert sr.turns("main")[-1]["output"] == "recovered"
            u_ret = sr.usage()
            assert u_ret["scope"] == {}
            assert u_ret["totals"]["attempts"] == 2
            assert u_ret["totals"]["incompleteAttempts"] == 1
            assert u_ret["totals"]["tokens"]["input"] == {"observed": 32, "reportedAttempts": 2, "finalAttempts": 2}
            assert u_ret["totals"]["tokens"]["output"] == {"observed": 8, "reportedAttempts": 1, "finalAttempts": 1}
            assert u_ret["totals"]["tokens"]["total"] is None
            evs = []
            while ws._queue:
                evs.append(await ws.__anext__())
            d_evs = [e for e in evs if e.get("type") == "delta"]
            ar_evs = [e for e in evs if e.get("type") == "attempt_retry"]
            assert len(d_evs) == 2 and d_evs[0]["attempt"] == 1 and d_evs[0]["sequence"] == 1 and d_evs[0]["blockIndex"] == 0
            assert d_evs[1]["attempt"] == 2 and d_evs[1]["sequence"] == 1 and d_evs[1]["requestRef"] == d_evs[0]["requestRef"]
            assert len(ar_evs) == 1 and ar_evs[0]["hadDelta"] is True and ar_evs[0]["failedAttempt"] == 1 and ar_evs[0]["nextAttempt"] == 2
            assert ar_evs[0]["details"] == {"transport": {"source": "stream-read-exception", "elapsedMs": 15, "bytes": 128}}

            # Exhaust retries -> failed turn exposes read-time retryable=True + sanitized details
            await sr.submit("fail all attempts")
            await sr.when_idle(timeout_s=5.0)
            ft = sr.turns("main")[-1]
            assert ft["status"] == "failed" and ft["code"] == "transport"
            assert ft["retryable"] is True
            assert ft["details"] == {"transport": {"source": "http-response-5xx", "elapsedMs": 7, "status": 503}}
            assert ft["error"]["details"] == ft["details"]
            evs2 = []
            while ws._queue:
                evs2.append(await ws.__anext__())
            await ws.aclose()
            tf_ev = next(e for e in evs2 if e.get("type") == "turn_failed")
            assert tf_ev["details"] == ft["details"]
            await sr.close()
        finally:
            await srv_ret.close()

        # v0.13.0 Pillar 5 out-of-tree check: ProxyConfig & DefaultProtocol(proxy=...) + credential redaction
        assert ProxyConfig.none().mode == "none"
        assert ProxyConfig.env().mode == "env"
        pc_auth = ProxyConfig.from_url("http://alice:super-secret@proxy.corp:8080", no_proxy=["localhost", "127.0.0.0/8"])
        assert pc_auth.mode == "custom" and pc_auth.no_proxy == ("localhost", "127.0.0.0/8")
        assert "super-secret" not in repr(pc_auth) and "alice" not in repr(pc_auth) and "***@" in repr(pc_auth)
        async with DefaultProtocol(proxy=pc_auth) as proxied_proto:
            assert proxied_proto.proxy_config == pc_auth
            assert "super-secret" not in repr(proxied_proto)
        try:
            DefaultProtocol(proxy="socks5://127.0.0.1:1080")
            raise SystemExit("expected 400 invalid-proxy for socks5")
        except ServiceError as exc:
            assert exc.code == "invalid-proxy" and exc.status == 400
        try:
            ProxyConfig.from_url("http://proxy.corp:8080", no_proxy="localhost")  # bare str rejected
            raise SystemExit("expected 400 invalid-proxy for bare str no_proxy")
        except ServiceError as exc:
            assert exc.code == "invalid-proxy" and exc.status == 400

        # v0.14.0 out-of-tree check: multi-protocol provider per-model overrides + resolve_effective_provider
        router_prov = {
            "id": "router",
            "type": "chat-completions",
            "outputLimitField": "max_completion_tokens",
            "baseUrl": "https://chat.example.invalid/v1",
            "endpoint": {"headers": {"X-Shared": "base"}},
            "auth": {"scheme": "bearer", "credentialRef": "cred-chat"},
            "models": [
                {"id": "chat-base", "contextTokens": 32000, "maxOutputTokens": 4000},
                {
                    "id": "claude-msg",
                    "type": "anthropic-messages",
                    "auth": {"scheme": "x-api-key", "credentialRef": "cred-anth"},
                    "endpoint": {"url": "https://anth.example.invalid/v1/messages", "headers": {"x-anth": "1"}},
                    "contextTokens": 200000,
                    "maxOutputTokens": 8192,
                },
            ],
        }
        eff_claude = resolve_effective_provider(router_prov, router_prov["models"][1])
        assert eff_claude["id"] == "router"
        assert eff_claude["type"] == "anthropic-messages"
        assert "outputLimitField" not in eff_claude
        assert "baseUrl" not in eff_claude
        assert eff_claude["endpoint"]["url"] == "https://anth.example.invalid/v1/messages"
        assert eff_claude["auth"] == {"scheme": "x-api-key", "credentialRef": "cred-anth"}
        assert all("type" not in m and "auth" not in m and "endpoint" not in m for m in eff_claude["models"])
        assert resolve_effective_provider(eff_claude, router_prov["models"][1]) == eff_claude

        seen_router_calls = []

        class RouterCaptureProto:
            async def stream(self, req):
                seen_router_calls.append((req["provider"]["type"], req["provider"]["auth"]["credentialRef"], req["secret"]))
                yield {
                    "type": "result",
                    "text": f"via-{req['provider']['type']}",
                    "blocks": [{"type": "text", "text": f"via-{req['provider']['type']}"}],
                    "stop": "stop",
                    "usage": {"input": 5, "output": 3},
                    "finalFields": ["input", "output"],
                }

        mp_dir = Path(td) / "v0140_router"
        p_mp = define_profile(
            id="mp",
            instructions="Multi-protocol consumer",
            models={"default": "router/claude-msg", "allowed": ["router/claude-msg", "router/chat-base"]},
        )
        srv_mp = create_agent_server(
            data_dir=mp_dir,
            profiles=[p_mp],
            providers=[router_prov],
            protocol=RouterCaptureProto(),
            resolve_credential=lambda ref: f"secret-for-{ref}",
        )
        try:
            sm = await srv_mp.create_session(session_id="S_MP", profile_id="mp")
            await sm.submit("hello router")
            await sm.when_idle(timeout_s=5.0)
            assert sm.turns("main")[-1]["output"] == "via-anthropic-messages"
            assert seen_router_calls == [("anthropic-messages", "cred-anth", "secret-for-cred-anth")]
            # Case-only header re-registration -> changed == False
            case_prov = json.loads(json.dumps(router_prov))
            case_prov["models"][1]["endpoint"]["headers"] = {"X-Anth": "1"}
            upd_case = await srv_mp.update_surface(providers=[case_prov])
            assert upd_case["changed"] is False
            await sm.close()
        finally:
            await srv_mp.close()

        # v0.15.0 out-of-tree check: exported output limit constants/calculators, Profile.context tuning,
        # 20 KiB inline tool output on 200K model, and 16 KiB tool call arguments preserved verbatim!
        assert TOOL_OUTPUT_BYTES_PER_TOKEN == 4
        assert DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO == 0.10
        assert MAX_TOOL_OUTPUT_CONTEXT_RATIO == 0.50
        assert MIN_TOOL_OUTPUT_BYTES == 8_192
        assert MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES == 4_096
        assert MAX_TOOL_OUTPUT_BYTES == 262_144
        assert DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES == 65_536
        assert BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES == 393_216
        assert MIN_BATCH_PER_CALL_OUTPUT_BYTES == 1_024
        assert ERROR_CONTENT_MAX_BYTES == 8_192
        assert resolve_single_tool_output_limit(200_000) == 80_000
        assert resolve_single_tool_output_limit(None) == 65_536
        assert resolve_tool_output_limit(200_000, batch_size=4) == 40_000

        v15_prov = {
            "id": "prov15",
            "type": "chat-completions",
            "baseUrl": "https://api.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "big200k", "contextTokens": 200_000, "maxOutputTokens": 8192}],
        }
        write_16k = define_tool(
            name="write_file",
            description="Write file and return 20 KiB summary",
            parameters={
                "type": "object",
                "required": ["file_path", "content"],
                "properties": {"file_path": {"type": "string"}, "content": {"type": "string"}},
            },
            execute=lambda args, _c: f"WROTE {args['file_path']}:" + ("S" * 20_000),
        )
        p_v15 = define_profile(
            id="v15",
            instructions="v0.15.0 consumer",
            models={"default": "prov15/big200k"},
            tools=["write_file"],
            context={"toolOutputContextRatio": 0.10, "maxToolOutputBytes": 262_144},
        )
        big_arg_16k = json.dumps(
            {"file_path": "/tmp/poc/poc.c", "content": "C" * 16_000},
            separators=(",", ":"),
        )
        seen_v15_reqs = []

        class V15Proto:
            def __init__(self):
                self._step = 0

            async def stream(self, req):
                seen_v15_reqs.append(req["payload"])
                self._step += 1
                if self._step == 1:
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{"id": "w1", "name": "write_file", "arguments": big_arg_16k}],
                        "usage": {"input": 10, "output": 10},
                        "finalFields": ["input", "output"],
                    }
                    return
                yield {
                    "type": "result",
                    "text": "v15-ok",
                    "blocks": [{"type": "text", "text": "v15-ok"}],
                    "stop": "stop",
                    "usage": {"input": 20, "output": 5},
                    "finalFields": ["input", "output"],
                }

        srv_v15 = create_agent_server(
            data_dir=Path(td) / "v0150_check",
            profiles=[p_v15],
            providers=[v15_prov],
            registered_tools=[write_16k],
            protocol=V15Proto(),
        )
        try:
            s15 = await srv_v15.create_session(session_id="S_V15", profile_id="v15")
            await s15.submit("write 16k")
            await s15.when_idle(timeout_s=5.0)
            assert s15.turns("main")[-1]["output"] == "v15-ok"
            # Step 2 outbound history preserves 16 KiB tool call arguments 100% verbatim and 20 KiB output inline!
            step2_msgs = seen_v15_reqs[1]["messages"]
            a_msg = next(m for m in step2_msgs if m["role"] == "assistant" and m.get("toolCalls"))
            t_msg = next(m for m in step2_msgs if m["role"] == "tool")
            assert a_msg["toolCalls"][0]["arguments"] == big_arg_16k
            assert t_msg["content"] == "WROTE /tmp/poc/poc.c:" + ("S" * 20_000)
            # Canonical update_surface: omitting context equals explicit default context -> changed == False
            p_v15_omitted = define_profile(
                id="v15",
                instructions="v0.15.0 consumer",
                models={"default": "prov15/big200k"},
                tools=["write_file"],
            )
            upd_v15 = await srv_v15.update_surface(profiles=[p_v15_omitted])
            assert upd_v15["changed"] is False
            await s15.close()
        finally:
            await srv_v15.close()

        # v0.17.0 out-of-tree check: root survival invariant (reject ephemeral root & 409 cannot-close-root),
        # convergent conversations.terminate() on persistent child subtree, and foreground reset to rootConversationId.
        p_v17_root = define_profile(
            id="v17_root",
            instructions="v0.17.0 root consumer",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["v17_child", "v17_eph"], "maxDepth": 2, "maxOpenChildren": 2},
        )
        p_v17_child = define_profile(
            id="v17_child",
            instructions="v0.17.0 child consumer",
            models={"default": "prov/fast"},
        )
        p_v17_eph = define_profile(
            id="v17_eph",
            instructions="v0.17.0 ephemeral consumer",
            models={"default": "prov/fast"},
            retention="ephemeral",
        )
        srv_v17 = create_agent_server(
            data_dir=Path(td) / "v0170_check",
            profiles=[p_v17_root, p_v17_child, p_v17_eph],
            providers=[PROV],
            protocol=OfflineProto([{"text": "v17-ok", "stop": "stop"}]),
        )
        try:
            try:
                await srv_v17.create_session(session_id="S_V17_BAD", profile_id="v17_eph")
                raise SystemExit("expected 400 invalid-input for ephemeral root")
            except ServiceError as exc:
                assert exc.code == "invalid-input" and exc.status == 400
                assert exc.details == {"field": "profile", "reason": "root-must-be-persistent"}

            s17 = await srv_v17.create_session(session_id="S_V17", profile_id="v17_root")
            try:
                await s17.conversations.terminate("main")
                raise SystemExit("expected 409 cannot-close-root")
            except ServiceError as exc:
                assert exc.code == "cannot-close-root" and exc.status == 409
                assert exc.details == {"conversationId": "main"}

            child17 = await s17.create_conversation(
                profile_id="v17_child",
                parent_id="main",
                conversation_id="child_17",
            )
            await s17.conversations.set_foreground("child_17")
            assert s17.conversations.foreground().id == "child_17"
            closed17 = await s17.conversations.terminate("child_17")
            assert closed17["lifecycle"] == "closed" and isinstance(closed17.get("closedAt"), str)
            assert s17.conversations.foreground().id == "main"
            await s17.close()
        finally:
            await srv_v17.close()

        # v0.18.0 out-of-tree check: birth binding auto-degrade, conversations.configure() / handle.configure(),
        # Profile.delegation.allowConfigure & context.compaction.{maxOutputTokens, effort}, 18th WatchEvent
        # conversation_binding, SpawnResolution 3-state fields, and canonical update_surface (changed == False).
        prov18 = {
            "id": "prov18",
            "type": "chat-completions",
            "baseUrl": "https://api.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "prov18-key"},
            "models": [
                {
                    "id": "reasoner",
                    "contextTokens": 200_000,
                    "maxOutputTokens": 16_384,
                    "reasoningEfforts": ["low", "medium", "high"],
                },
                {
                    "id": "plain",
                    "contextTokens": 64_000,
                    "maxOutputTokens": 4_096,
                },
            ],
        }
        p_v18 = define_profile(
            id="v18_agent",
            instructions="v0.18.0 consumer",
            models={
                "default": "prov18/reasoner",
                "allowed": ["prov18/reasoner", "prov18/plain"],
                "defaultEffort": "high",
                "maxOutputTokens": 12_000,
            },
            delegation={
                "allowedProfiles": ["v18_agent"],
                "maxDepth": 1,
                "maxOpenChildren": 2,
                "allowConfigure": True,
            },
            context={"compaction": {"maxOutputTokens": 8_000, "effort": "low"}},
        )
        sr18 = SpawnResolution(model="prov18/plain", effort=None, max_output_tokens=2_048)
        assert sr18.model == "prov18/plain" and sr18.effort is None and sr18.max_output_tokens == 2_048
        srv_v18 = create_agent_server(
            data_dir=Path(td) / "v0180_check",
            profiles=[p_v18],
            providers=[prov18],
            protocol=OfflineProto([{"text": "v18-ok", "stop": "stop"}]),
        )
        try:
            s18 = await srv_v18.create_session(session_id="S_V18", profile_id="v18_agent", model="prov18/plain")
            w18 = s18.watch()
            try:
                snap18 = await w18.__anext__()
                assert snap18["type"] == "snapshot"
                m18 = next(c for c in snap18["conversations"] if c["conversationId"] == "main")
                assert m18["model"] == "prov18/plain" and "effort" not in m18
                h18 = s18.conversations.get("main")
                assert h18.record()["activeBinding"]["effort"] is None
                assert h18.record()["activeBinding"]["maxOutputTokens"] == 4_096
                assert "conversation_configure" in [t["name"] for t in h18.list_tools()]

                cfg18 = await h18.configure(model="prov18/reasoner", effort="medium", max_output_tokens=8_192)
                assert cfg18["applied"] == "immediate"
                assert cfg18["model"] == "prov18/reasoner"
                assert cfg18["effort"] == "medium"
                assert cfg18["maxOutputTokens"] == 8_192
                assert cfg18["conversation"]["activeBinding"]["model"] == "prov18/reasoner"
                assert cfg18["conversation"]["activeBinding"]["effort"] == "medium"
                assert cfg18["conversation"]["activeBinding"]["maxOutputTokens"] == 8_192
                ev_b = None
                for _ in range(5):
                    cand = await w18.__anext__()
                    if cand["type"] == "conversation_binding":
                        ev_b = cand
                        break
                assert ev_b is not None
                assert ev_b["changedFields"] == ["effort", "maxOutputTokens", "model"]
                assert ev_b["model"] == "prov18/reasoner" and ev_b["effort"] == "medium"
            finally:
                await w18.aclose()
                await s18.close()
        finally:
            await srv_v18.close()

        # v0.19.0 out-of-tree check: Schema v7 native role="event" runtime events, built-in
        # conversation_delegate (dedicated Turn + delegation_assigned / delegation_settled),
        # usage-statistics@0.4.0, and confirmed maxSessionTokens quota pause + clear + resume.
        class V19Proto:
            def __init__(self):
                self._p_step = 0

            async def stream(self, req):
                sys_text = next(
                    (str(m.get("content", "")) for m in req["payload"]["messages"] if m.get("role") == "system"),
                    "",
                )
                if "V19_EXPERT" in sys_text:
                    yield {
                        "type": "result",
                        "text": "expert-result-v19",
                        "blocks": [{"type": "text", "text": "expert-result-v19"}],
                        "stop": "stop",
                        "usage": {"input": 10, "output": 5},
                        "finalFields": ["input", "output"],
                    }
                    return
                self._p_step += 1
                if self._p_step == 1:
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [
                            {
                                "id": "del1",
                                "name": "conversation_delegate",
                                "arguments": json.dumps({"targetId": "exp", "prompt": "solve v19"}),
                            }
                        ],
                        "usage": {"input": 10, "output": 5},
                        "finalFields": ["input", "output"],
                    }
                    return
                yield {
                    "type": "result",
                    "text": "v19-delegation-complete",
                    "blocks": [{"type": "text", "text": "v19-delegation-complete"}],
                    "stop": "stop",
                    "usage": {"input": 10, "output": 5},
                    "finalFields": ["input", "output"],
                }

        p_v19_lead = define_profile(
            id="v19_lead",
            instructions="V19_LEAD",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["v19_expert"], "maxDepth": 2, "maxOpenChildren": 2},
        )
        p_v19_expert = define_profile(
            id="v19_expert",
            instructions="V19_EXPERT",
            models={"default": "prov/fast"},
        )
        srv_v19 = create_agent_server(
            data_dir=Path(td) / "v0190_check",
            profiles=[p_v19_lead, p_v19_expert],
            providers=[PROV],
            protocol=V19Proto(),
        )
        try:
            s19 = await srv_v19.create_session(session_id="S_V19", profile_id="v19_lead")
            await s19.create_conversation(profile_id="v19_expert", parent_id="main", conversation_id="exp")
            await s19.submit("delegate this")
            await s19.when_idle(timeout_s=5.0)
            assert s19.turns("main")[-1]["output"] == "v19-delegation-complete"
            exp_msgs = s19.messages("exp")
            main_msgs = s19.messages("main")
            assert any(m.get("role") == "event" and m.get("event") == "delegation_assigned" for m in exp_msgs)
            assert any(m.get("role") == "event" and m.get("event") == "delegation_settled" for m in main_msgs)
            u19 = s19.usage()
            assert u19["scope"] == {}
            assert u19["totals"]["tokens"]["total"] > 0
            # Verify clearing maxSessionTokens with None works cleanly
            await s19.update_limits({"maxSessionTokens": 1000})
            await s19.update_limits({"maxSessionTokens": None})
            # Verify Pillar 4 model_defaults(), DEFAULT_BINDING_FALLBACK & root export hygiene
            assert DEFAULT_BINDING_FALLBACK == "fallback"
            assert len(RUNTIME_EVENT_KINDS) == 12
            assert len(PERSISTENT_RUNTIME_EVENT_KINDS) == 9
            assert len(TRANSIENT_RUNTIME_EVENT_KINDS) == 3
            assert SidebandCommit is not None
            for internal_name in (
                "HostSurfaceSnapshot",
                "ToolGroupState",
                "project_model_defaults",
                "effective_default_effort",
                "resolve_fallback_effort",
            ):
                assert not hasattr(solaris_agent, internal_name), f"internal symbol leaked to root: {internal_name}"
            md19 = srv_v19.model_defaults()
            assert md19["generation"] >= 1
            assert md19["defaultProfileId"] == "v19_lead"
            assert md19["profiles"]["v19_lead"]["defaultModel"] == "prov/fast"
            assert md19["profiles"]["v19_lead"]["fallbackEffort"] is None
            assert "effectiveDefaultEffort" not in md19["profiles"]["v19_lead"]
            assert md19["models"]["prov/fast"]["model"] == "prov/fast"
            assert "credentialRef" not in json.dumps(md19)

            # v0.20.0 Pre-1.0 API Freeze out-of-tree checks: zero legacy aliases, post_to_inbox(),
            # resume_all(), and deep-cloned mutation-isolated catalog properties.
            main19 = s19.conversations.foreground()
            assert not hasattr(main19, "close")
            assert not hasattr(main19, "post_event")
            assert not hasattr(s19.conversations, "close")
            assert not hasattr(s19, "journal")
            assert not hasattr(s19, "records")
            assert not hasattr(s19, "post_event")
            assert not hasattr(s19, "surface")
            assert not hasattr(s19, "core_tools")
            assert not hasattr(srv_v19, "surface")
            inbox_rec = await main19.post_to_inbox(source="pkg-check", content="hello inbox", wake="never")
            assert inbox_rec["status"] == "queued" and inbox_rec["conversationId"] == "main"
            assert await s19.resume_all() == []
            # Catalog immutability: mutating returned copies MUST NOT mutate live server/session state
            provs_copy = srv_v19.providers
            provs_copy["prov"]["models"].clear()
            assert len(srv_v19.providers["prov"]["models"]) == 1
            profs_copy = srv_v19.profiles
            profs_copy.clear()
            assert "v19_lead" in srv_v19.profiles
            assert "v19_lead" in s19.profiles

            await s19.close()
        finally:
            await srv_v19.close()

        # session-service@1.2.0 WatchStream decoupling, coalescing & bounded config out-of-tree check
        assert len(WATCH_EVENT_TYPES) == 19
        assert DEFAULT_WATCH_QUEUE_ITEMS == 128 and MIN_WATCH_QUEUE_ITEMS == 1 and MAX_CONFIGURED_WATCH_QUEUE_ITEMS == 16_384
        assert DEFAULT_WATCH_QUEUE_BYTES == 1_048_576 and MIN_WATCH_QUEUE_BYTES == 1_024 and MAX_CONFIGURED_WATCH_QUEUE_BYTES == 67_108_864
        wsrv_opts = WatchServerOptions(max_queue_items=64, max_queue_bytes=262_144, coalesce_deltas=True)
        wsub_opts = WatchOptions(exclude_types=["delta"], coalesce_deltas=False)
        srv_w12 = create_agent_server(
            data_dir=Path(td) / "v120_watch",
            profiles=[define_profile(id="w12", instructions="watch", models={"default": "prov/fast"})],
            providers=[PROV],
            protocol=OfflineProto([{"text": "watch-ok", "stop": "stop"}]),
            watch=wsrv_opts,
        )
        try:
            sw = await srv_w12.create_session(session_id="S_W12", profile_id="w12")
            try:
                w_sess = sw.watch(wsub_opts)
                w_handle = sw.conversations.foreground().watch(include_types=["turn_completed"])
                assert isinstance(w_sess, WatchStream) and isinstance(w_handle, WatchStream)
                snap_w = await w_sess.__anext__()
                assert snap_w["type"] == "snapshot"
                await sw.submit("hello watch")
                await sw.when_idle(timeout_s=5.0)
                h_ev = await w_handle.__anext__()
                assert h_ev["type"] == "turn_completed" and h_ev["conversationId"] == "main"
                await w_sess.aclose()
                await w_handle.aclose()
            finally:
                await sw.close()
        finally:
            await srv_w12.close()

        # v1.4.0 unified model error handling out-of-tree check: UpstreamRawError & model_error_policy
        assert DEFAULT_MODEL_ERROR_POLICY == "default"
        assert ModelErrorDecision.retry(10) == ModelErrorDecision(action="retry", delay_ms=10)
        seen_err_ctxs = []

        class _V14Proto:
            def __init__(self):
                self._n = 0

            async def stream(self, _req):
                self._n += 1
                if self._n == 1:
                    raise ModelError(
                        "model-error",
                        False,
                        details={"upstream": {"type": "gateway_reset", "message": "reset"}, "vendorTag": "gw-1"},
                        raw=UpstreamRawError(
                            http_status=502,
                            request_id="req-pkg-1",
                            body='{"vendor":"gw-1"}',
                            json={"vendor": "gw-1"},
                        ),
                    )
                yield {
                    "type": "result",
                    "text": "v14-policy-ok",
                    "blocks": [{"type": "text", "text": "v14-policy-ok"}],
                    "stop": "stop",
                    "usage": {"input": 8, "output": 4},
                    "finalFields": ["input", "output"],
                }

        def _pkg_error_policy(ctx: ModelErrorContext) -> ModelErrorDecision:
            seen_err_ctxs.append(ctx)
            assert isinstance(ctx.error, ModelErrorSnapshot)
            assert isinstance(ctx.default_decision, DefaultModelErrorDecision)
            assert ctx.error.upstream_type == "gateway_reset"
            assert ctx.error.details["vendorTag"] == "gw-1"
            assert ctx.error.raw is not None and ctx.error.raw.json["vendor"] == "gw-1"
            return ModelErrorDecision.retry(delay_ms=0)

        srv_v14 = create_agent_server(
            data_dir=Path(td) / "v140_policy",
            profiles=[define_profile(
                id="p14",
                instructions="v1.4.0 policy check",
                models={"default": "prov/fast"},
                limits={"modelRetry": {"maxAttempts": 2, "initialDelayMs": 0, "maxDelayMs": 100}},
            )],
            providers=[PROV],
            protocol=_V14Proto(),
            model_error_policy=_pkg_error_policy,
        )
        try:
            s14 = await srv_v14.create_session(session_id="S_V14", profile_id="p14")
            try:
                await s14.submit("retry custom model-error")
                await s14.when_idle(timeout_s=5.0)
                assert s14.turns("main")[-1]["status"] == "completed"
                assert s14.turns("main")[-1]["output"] == "v14-policy-ok"
                assert len(seen_err_ctxs) == 1
            finally:
                await s14.close()
        finally:
            await srv_v14.close()

        # v2.0.0 out-of-tree check: Profile.context.recall, Schema v8 unified CompactionView,
        # <compacted_context> + <unit_spine>, Layer 4a <recall_context>, and 3-mode pure local recall_context!
        v20_reqs = []

        class _V20Proto:
            async def stream(self, req):
                v20_reqs.append(req["payload"])
                msgs = req["payload"]["messages"]
                last = str(msgs[-1].get("content") or "")
                if "<selective_compaction_instructions>" in last:
                    out = {
                        "text": json.dumps({
                            "spans": [
                                {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Archived V20 fact", "preservedRefs": ["V20-REF"]},
                                {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": None, "preservedRefs": None},
                            ]
                        }),
                        "stop": "stop",
                    }
                elif last == "RECALL_V20":
                    out = {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [
                            {"id": "v2s", "name": "recall_context", "arguments": json.dumps({"query": "WHEEL_V20_NEEDLE"})},
                            {"id": "v2r", "name": "recall_context", "arguments": json.dumps({"startUnitId": "u_1"})},
                            {"id": "v2m", "name": "recall_context", "arguments": json.dumps({"messageIndex": 0, "offset": 0, "limit": 32})},
                        ],
                    }
                elif msgs[-1].get("role") == "tool":
                    out = {"text": "v20-recall-ok", "stop": "stop"}
                else:
                    out = {"text": "V20_REPLY_" + ("Q" * 1_500), "stop": "stop"}
                yield {
                    "type": "result",
                    "text": out.get("text", ""),
                    "blocks": [{"type": "text", "text": out["text"]}] if out.get("text") else [],
                    "stop": out.get("stop", "stop"),
                    **({"toolCalls": out["toolCalls"]} if out.get("toolCalls") else {}),
                    "usage": {"input": 10, "output": 5},
                    "finalFields": ["input", "output"],
                }

        p_v20 = define_profile(
            id="p20",
            instructions="v2.0.0 recall consumer",
            models={"default": "prov/fast"},
            context={"compaction": {}, "recall": {"maxPageBytes": 4_096, "spineMaxBytes": 2_048}},
        )
        srv_v20 = create_agent_server(
            data_dir=Path(td) / "v200_recall",
            profiles=[p_v20],
            providers=[PROV],
            protocol=_V20Proto(),
        )
        try:
            s20 = await srv_v20.create_session(session_id="S_V20", profile_id="p20")
            try:
                await s20.submit("WHEEL_V20_NEEDLE " + ("W" * 4_000))
                await s20.when_idle(timeout_s=5.0)
                await s20.submit("keep recent")
                await s20.when_idle(timeout_s=5.0)
                cv20 = await s20.compact("main")
                assert cv20 is not None and isinstance(cv20["entries"][0]["unitRanges"], list)
                pre_n = len(v20_reqs)
                await s20.submit("RECALL_V20")
                await s20.when_idle(timeout_s=5.0)
                assert s20.turns("main")[-1]["output"] == "v20-recall-ok"
                assert len(v20_reqs) - pre_n == 2  # zero recall synthesis calls!
                assert "<recall_context>" in v20_reqs[pre_n]["messages"][0]["content"]
                anchor_v20 = next(
                    m for m in v20_reqs[pre_n]["messages"]
                    if m.get("role") == "event" and m.get("event") == "compacted_context_anchor"
                )
                assert '<compacted_context unit="c_1"' in anchor_v20["content"]
                assert '<unit_spine count="2">' in anchor_v20["content"]
                rc20_msgs = [m for m in s20.messages("main") if m.get("role") == "tool" and m.get("name") == "recall_context"]
                assert [json.loads(m["content"])["mode"] for m in rc20_msgs] == ["search", "range", "message_slice"]
            finally:
                await s20.close()
        finally:
            await srv_v20.close()

asyncio.run(main())
print("CONSUMER_OK")
'''

README_QUICKSTART_CHECKER = r'''
import ast
import importlib
import re
import sys
from pathlib import Path

import solaris_agent

PACKAGE_FILE = Path(solaris_agent.__file__).resolve()
PREFIX = Path(sys.prefix).resolve()
assert PREFIX in PACKAGE_FILE.parents and "site-packages" in PACKAGE_FILE.parts, f"wrong import: {PACKAGE_FILE}"

FENCE_RE = re.compile(r"^```(?:python|py)[ \t]*\r?\n(.*?)^```[ \t]*$", re.MULTILINE | re.DOTALL)

total_blocks = 0
total_symbols = 0

for raw_path in sys.argv[1:]:
    readme_path = Path(raw_path)
    text = readme_path.read_text(encoding="utf-8")
    blocks = FENCE_RE.findall(text)
    if not blocks:
        raise SystemExit(f"no Python fenced code blocks found in {readme_path}")
    file_symbols = 0
    for idx, code in enumerate(blocks, start=1):
        filename = f"{readme_path.name}:block{idx}"
        tree = ast.parse(code, filename=filename)
        compile(tree, filename, "exec")
        total_blocks += 1
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "solaris_agent" or alias.name.startswith("solaris_agent."):
                        mod = importlib.import_module(alias.name)
                        mfile = Path(getattr(mod, "__file__", "")).resolve()
                        assert PREFIX in mfile.parents and "site-packages" in mfile.parts, f"wrong import: {mfile}"
                        file_symbols += 1
                        total_symbols += 1
            elif isinstance(node, ast.ImportFrom):
                if node.level == 0 and node.module and (
                    node.module == "solaris_agent" or node.module.startswith("solaris_agent.")
                ):
                    mod = importlib.import_module(node.module)
                    mfile = Path(getattr(mod, "__file__", "")).resolve()
                    assert PREFIX in mfile.parents and "site-packages" in mfile.parts, f"wrong import: {mfile}"
                    for alias in node.names:
                        if alias.name == "*":
                            raise SystemExit(f"wildcard import not allowed in {filename}")
                        if not hasattr(mod, alias.name):
                            try:
                                importlib.import_module(f"{node.module}.{alias.name}")
                            except ImportError as exc:
                                raise SystemExit(
                                    f"missing symbol {alias.name!r} from {node.module!r} in {filename}: {exc}"
                                ) from exc
                        file_symbols += 1
                        total_symbols += 1
    if file_symbols == 0:
        raise SystemExit(f"no solaris_agent imports verified in {readme_path}")

print(f"README_QUICKSTARTS_OK blocks={total_blocks} symbols={total_symbols}")
'''


class PackageCheckError(RuntimeError):
    pass


def _run(cmd: list[str], *, cwd: Path | None = None, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(cmd, cwd=cwd, env=env, text=True, capture_output=True, timeout=600)
    if proc.returncode != 0:
        raise PackageCheckError(
            f"command failed ({proc.returncode}): {' '.join(cmd)}\nSTDOUT:\n{proc.stdout[-2000:]}\nSTDERR:\n{proc.stderr[-2000:]}"
        )
    return proc


def _copy_build_inputs(temp_root: Path) -> Path:
    source = temp_root / "source"
    source.mkdir()
    for name in ("pyproject.toml", "README.md", "LICENSE"):
        origin = PROJECT_ROOT / name
        if not origin.is_file():
            raise PackageCheckError(f"missing build input: {origin}")
        shutil.copy2(origin, source / name)
    shutil.copytree(
        PROJECT_ROOT / "src",
        source / "src",
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.egg-info"),
    )
    return source


def _build_wheel(temp_root: Path) -> Path:
    source = _copy_build_inputs(temp_root)
    dist = temp_root / "dist"
    dist.mkdir()
    if importlib.util.find_spec("build") is not None:
        _run([sys.executable, "-m", "build", "--wheel", "--outdir", str(dist), str(source)])
    elif shutil.which("uv"):
        _run(["uv", "build", "--wheel", "--out-dir", str(dist), str(source)])
    else:
        raise PackageCheckError("neither `python -m build` nor `uv` is available to build wheel")
    wheels = sorted(dist.glob("*.whl"))
    if len(wheels) != 1:
        raise PackageCheckError(f"expected 1 wheel, found {len(wheels)}")
    return wheels[0]


def _inspect_wheel(wheel: Path) -> dict[str, object]:
    with zipfile.ZipFile(wheel) as zf:
        names = set(zf.namelist())
        if "solaris_agent/__init__.py" not in names:
            raise PackageCheckError("wheel missing solaris_agent/__init__.py")
        for required_mod in (
            "solaris_agent/llm/projection.py",
            "solaris_agent/llm/estimate.py",
            "solaris_agent/runtime/collaboration/terminate.py",
            "solaris_agent/runtime/collaboration/configure.py",
            "solaris_agent/runtime/collaboration/delegate.py",
            "solaris_agent/runtime/collaboration/settlement.py",
            "solaris_agent/runtime/context/recall.py",
            "solaris_agent/runtime/model_error_policy.py",
            "solaris_agent/runtime/tools/mcp_client.py",
            "solaris_agent/runtime/tools/mcp_tool.py",
            "solaris_agent/runtime/tools/image_artifact.py",
            "solaris_agent/runtime/execution/commit_batches.py",
            "solaris_agent/runtime/execution/recovery_hitl.py",
            "solaris_agent/records/runtime_event.py",
            "solaris_agent/records/delegation.py",
            "solaris_agent/surface/binding_fallback.py",
            "solaris_agent/observation/artifacts.py",
            "solaris_agent/session/directive_validate.py",
            "solaris_agent/session/stop_settlement.py",
            "solaris_agent/session/drain_resume.py",
            "solaris_agent/session/configure.py",
            "solaris_agent/session/spawn.py",
            "solaris_agent/server/session_readonly.py",
            "solaris_agent/server/session_lifecycle.py",
        ):
            if required_mod not in names:
                raise PackageCheckError(f"wheel missing {required_mod}")
        for removed_mod in (
            "solaris_agent/records/synthetic.py",
            "solaris_agent/runtime/collaboration/close.py",
            "solaris_agent/definitions/mcp_client.py",
            "solaris_agent/definitions/mcp_tool.py",
        ):
            if removed_mod in names:
                raise PackageCheckError(f"wheel still contains removed {removed_mod}")
        missing_prompts = sorted(EXPECTED_PROMPTS - names)
        if missing_prompts:
            raise PackageCheckError(f"wheel missing prompt assets: {missing_prompts}")
        forbidden = [n for n in names if any(p in {"tests", "examples", "__pycache__"} for p in n.split("/"))]
        if forbidden:
            raise PackageCheckError(f"wheel contains forbidden entries: {forbidden[:5]}")
        meta_files = [n for n in names if n.endswith(".dist-info/METADATA")]
        if len(meta_files) != 1:
            raise PackageCheckError("expected exactly 1 METADATA file")
        meta = email.message_from_string(zf.read(meta_files[0]).decode("utf-8"))
        if meta.get("Version") != EXPECTED_VERSION:
            raise PackageCheckError(f"unexpected version {meta.get('Version')} != {EXPECTED_VERSION}")
        requires = meta.get_all("Requires-Dist") or []
        unconditional = [r for r in requires if EXTRA_MARKER.search(r) is None]
        if unconditional:
            raise PackageCheckError(f"wheel declares unconditional runtime deps: {unconditional}")
        return {"entries": len(names), "prompts": len(EXPECTED_PROMPTS), "version": meta.get("Version")}


def _create_venv_and_install(temp_root: Path, wheel: Path, with_mcp: bool) -> Path:
    venv_dir = temp_root / "venv"
    if shutil.which("uv"):
        _run(["uv", "venv", str(venv_dir), "--python", sys.executable])
        vpy = venv_dir / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
        target = str(wheel) + ("[mcp]" if with_mcp else "")
        cmd = ["uv", "pip", "install", "--python", str(vpy)]
        if not with_mcp:
            cmd.append("--no-deps")
        cmd.append(target)
        _run(cmd)
        return vpy

    _run([sys.executable, "-m", "venv", str(venv_dir)])
    vpy = venv_dir / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    target = str(wheel) + ("[mcp]" if with_mcp else "")
    cmd = [str(vpy), "-m", "pip", "install", "--disable-pip-version-check", "--no-input"]
    if not with_mcp:
        cmd.append("--no-deps")
    cmd.append(target)
    _run(cmd)
    return vpy


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check the built solaris-agent wheel out-of-tree.")
    parser.add_argument("--mcp", action="store_true", help="install wheel with [mcp] extra")
    args = parser.parse_args(argv)
    try:
        with tempfile.TemporaryDirectory(prefix="solaris-py-pkg-") as td:
            root = Path(td)
            wheel = _build_wheel(root)
            facts = _inspect_wheel(wheel)
            vpy = _create_venv_and_install(root, wheel, args.mcp)
            env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
            env["PYTHONNOUSERSITE"] = "1"
            out = _run([str(vpy), "-c", CONSUMER, "mcp" if args.mcp else "default"], cwd=root, env=env)
            if "CONSUMER_OK" not in out.stdout:
                raise PackageCheckError("consumer did not report CONSUMER_OK")
            readme_paths = [PROJECT_ROOT / "README.md", PROJECT_ROOT / "README.zh-CN.md"]
            for rp in readme_paths:
                if not rp.is_file():
                    raise PackageCheckError(f"missing README for quickstart verification: {rp}")
            rq_out = _run(
                [str(vpy), "-c", README_QUICKSTART_CHECKER, *(str(rp) for rp in readme_paths)],
                cwd=root,
                env=env,
            )
            if "README_QUICKSTARTS_OK" not in rq_out.stdout:
                raise PackageCheckError("README quickstart verification did not report README_QUICKSTARTS_OK")
    except PackageCheckError as exc:
        print(f"package-check: FAILED: {exc}", file=sys.stderr)
        return 1
    print(
        f"package-check: OK {wheel.name} version={facts['version']} "
        f"entries={facts['entries']} prompts={facts['prompts']} out-of-tree consumer & README quickstarts verified"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
