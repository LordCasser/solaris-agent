"""Adversarial test suite for Solaris Agent Python SDK v0.19.0 (Schema v7).

Covers all three pillars of v0.19.0 end-to-end:
- Pillar 1: Schema v7 (`SESSION_SCHEMA_VERSION = 7`, `INDEX_VERSION = 9`, `journal-v7-meta`),
  closed 12-kind native `role: "event"` runtime event taxonomy, `SidebandCommit.record_event`,
  global `lifecycle == "idle" => len(stagedEvents) == 0` invariant, L2 wire projection across
  all 3 built-in protocols (incl. Anthropic `last_pure_user_idx` strict rule), atomic `ContextUnit`
  event units, `recall_context`, `MessageSummary`, `artifact_source`, `completion_settle_feedback`
  JSON, `task_board_settle_reminder`, and `<task_board_notice reason="stale">`.
- Pillar 2: Persistent `delegation:<callRef>`, `conversation_spawn(prompt?)` atomic birth,
  built-in `conversation_delegate` (`1 delegation = 1 dedicated Turn`, FIFO queuing, multi-hop
  artifact transfer), `conversation_send(autoWake)` persistent `wake`, `ObserveItem.lastTurnId` +
  `observe(wait=True)` wakeup & strict `PairReceipts` `observedByDelegator` dedup, Golden
  Interleaved Scenarios A/B/C/D (Peer & non-idle target, multi-delegator FIFO + abnormal sibling
  preemption, POSIX `WUNTRACED` pause & selective queued reclaim, POSIX `SIGTTIN` 1-hop & 2-hop
  HITL clock freeze, QNX late-reply isolation, OTP `DOWN`, `reclaimQueuedInputs`, `reparent`),
  all 4 `recover()` delegation cases, and unified `DependencyWaitGraph` deadlock detection.
- Pillar 3: `usage-statistics@0.4.0` (empty/all-unknown/mixed/purpose-filter/7-field cache/null
  top-level vs inner null/form conflict/safe-int overflow/ASCII sort/warm-vs-cold parity),
  `maxSessionTokens` confirmed lower bound + 5-state `resume()` matrix + `directive()` `quota_paused`
  preflight, unified error codes/HTTP statuses, and unified crash recovery + live cancel/close
  `attempt` & `call` (`effectUncertain`) semantics.
"""

from __future__ import annotations

import ast
import asyncio
import json
import shutil
import tomllib
from pathlib import Path
from typing import Any

import pytest

import solaris_agent
from solaris_agent import (
    RESERVED_TOOL_NAMES,
    SESSION_SCHEMA_VERSION,
    ServiceError,
    __version__,
    create_agent_server,
    define_profile,
    define_tool,
)
from solaris_agent.llm.anthropic_messages import _wire_input as anthropic_wire_input
from solaris_agent.llm.chat_completions import _wire_input as chat_wire_input
from solaris_agent.llm.openai_responses import _wire_input as responses_wire_input
from solaris_agent.observation.usage import (
    confirmed_session_tokens_lower_bound,
    project_usage as summarize_session_usage,
)

SAFE_MAX_INT = 9_007_199_254_740_991
from solaris_agent.records.attempt import attempt_change
from solaris_agent.records.closure import point_ready
from solaris_agent.records.conversation import (
    conversation_change,
    inbox_change,
    load_pending_directives,
    message_change,
    pending_directive_change,
)
from solaris_agent.records.delegation import (
    DELEGATION_OUTPUT_MAX_BYTES,
    DELEGATION_SUMMARY_MAX_BYTES,
    build_completed_delegation_outcome,
    delegation_change,
    delegation_key,
    load_all_delegations as load_delegations,
)
from solaris_agent.records.runtime_event import (
    FORBIDDEN_EVENT_FIELDS,
    PERSISTENT_RUNTIME_EVENT_KINDS,
    RUNTIME_EVENT_KINDS,
    TRANSIENT_RUNTIME_EVENT_KINDS,
    validate_persistent_runtime_event,
)
from solaris_agent.records.task_board import format_task_board_stale_notice_xml
from solaris_agent.runtime.context.units import segment_raw_units
from solaris_agent.runtime.sideband import SidebandCommit
from solaris_agent.storage.journal_index import INDEX_VERSION, VALIDATION_FAMILY
from solaris_agent.storage.layout import session_paths_of
from solaris_agent.util.time import now

DEFAULT_PROVIDER = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://api.example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "k"},
    "models": [
        {
            "id": "fast",
            "contextTokens": 128_000,
            "maxOutputTokens": 4096,
            "inputModalities": ["text", "image"],
        },
        {
            "id": "pro",
            "contextTokens": 200_000,
            "maxOutputTokens": 8192,
            "inputModalities": ["text", "image"],
        },
    ],
}

TINY_PNG_B64 = (
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk"
    "+A8AAQUBAScY42YAAAAASUVORK5CYII="
)


def _sys_text(req: dict[str, Any]) -> str:
    return next(
        (str(m.get("content", "")) for m in req["payload"]["messages"] if m.get("role") == "system"),
        "",
    )


class ScriptProtocol:
    """Flexible async/sync mock protocol preserving usage & finalFields."""

    def __init__(self, handler: Any):
        self._handler = handler
        self.requests: list[dict[str, Any]] = []

    async def stream(self, req: dict[str, Any]):
        self.requests.append(req)
        item = self._handler(req)
        if asyncio.iscoroutine(item):
            item = await item
        if isinstance(item, list):
            for ev in item:
                yield ev
            return
        if item.get("error"):
            raise item["error"]
        ev: dict[str, Any] = {
            "type": "result",
            "text": item.get("text", ""),
            "blocks": item.get("blocks")
            or ([{"type": "text", "text": item["text"]}] if item.get("text") else []),
            "stop": item.get("stop", "stop"),
        }
        if item.get("toolCalls"):
            ev["toolCalls"] = item["toolCalls"]
        if "usage" in item:
            ev["usage"] = item["usage"]
        else:
            ev["usage"] = {"input": 10, "output": 5}
        if "finalFields" in item:
            if item["finalFields"] is not None:
                ev["finalFields"] = item["finalFields"]
        elif "usage" not in item:
            ev["finalFields"] = ["input", "output"]
        yield ev


# ==============================================================================
# 0. Version, Zero Deps, Constants & Strict 6-Layer Acyclic DAG Invariant
# ==============================================================================


def test_p0_version_schema_v7_index_v9_zero_deps_and_6_layer_ast_dag() -> None:
    assert __version__ == "2.0.0"
    assert SESSION_SCHEMA_VERSION == 8
    assert INDEX_VERSION == 10
    assert VALIDATION_FAMILY == "journal-v8-meta"
    assert "conversation_delegate" in RESERVED_TOOL_NAMES
    assert len(PERSISTENT_RUNTIME_EVENT_KINDS) == 9
    assert len(TRANSIENT_RUNTIME_EVENT_KINDS) == 3
    assert len(RUNTIME_EVENT_KINDS) == 12
    assert PERSISTENT_RUNTIME_EVENT_KINDS.isdisjoint(TRANSIENT_RUNTIME_EVENT_KINDS)

    py_root = Path(__file__).resolve().parents[1]
    pyproject = tomllib.loads((py_root / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["version"] == "2.0.0"
    assert pyproject["project"]["dependencies"] == []
    uv_lock = (py_root / "uv.lock").read_text(encoding="utf-8")
    assert 'name = "solaris-agent"\nversion = "2.0.0"' in uv_lock
    assert not (py_root / "src" / "solaris_agent" / "records" / "synthetic.py").exists()

    # Verify strict 6-layer acyclic DAG across python/src/solaris_agent (0 upward, 0 SCCs)
    src_root = py_root / "src" / "solaris_agent"
    layer_of = {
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
    graph: dict[str, set[str]] = {}
    for py_file in sorted(src_root.rglob("*.py")):
        if py_file.name == "__init__.py":
            continue
        rel = py_file.relative_to(src_root)
        mod_parts = list(rel.with_suffix("").parts)
        mod_name = ".".join(mod_parts)
        top_pkg = mod_parts[0]
        assert top_pkg in layer_of, f"Unmapped top package: {top_pkg}"
        src_layer = layer_of[top_pkg]
        graph.setdefault(mod_name, set())

        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.level > 0:
                pkg_parts = mod_parts[:-1] if rel.name != "__init__.py" else list(mod_parts)
                up = node.level - 1
                base = pkg_parts[: len(pkg_parts) - up] if up > 0 else pkg_parts
                target = base + (node.module.split(".") if node.module else [])
                if target:
                    t_top = target[0]
                    if t_top in layer_of:
                        assert layer_of[t_top] <= src_layer, (
                            f"Upward import forbidden: {mod_name} (L{src_layer}) -> {'.'.join(target)} (L{layer_of[t_top]})"
                        )
                        graph[mod_name].add(".".join(target))

    # Tarjan SCC check (zero cycles >= 2 nodes)
    index_counter = [0]
    stack: list[str] = []
    lowlink: dict[str, int] = {}
    index: dict[str, int] = {}
    on_stack: set[str] = set()
    sccs: list[list[str]] = []

    def strongconnect(v: str) -> None:
        index[v] = lowlink[v] = index_counter[0]
        index_counter[0] += 1
        stack.append(v)
        on_stack.add(v)
        for w in graph.get(v, ()):
            if w not in graph:
                continue
            if w not in index:
                strongconnect(w)
                lowlink[v] = min(lowlink[v], lowlink[w])
            elif w in on_stack:
                lowlink[v] = min(lowlink[v], index[w])
        if lowlink[v] == index[v]:
            comp: list[str] = []
            while True:
                w = stack.pop()
                on_stack.remove(w)
                comp.append(w)
                if w == v:
                    break
            if len(comp) > 1:
                sccs.append(comp)

    for node_v in list(graph):
        if node_v not in index:
            strongconnect(node_v)
    assert sccs == [], f"Circular module imports detected: {sccs}"


# ==============================================================================
# Pillar 1: Schema v7 Rejections, 12-Kind Native Events, stagedEvents Invariant,
#           L2 Wire Projection (incl. Anthropic last_pure_user_idx), ContextUnit
# ==============================================================================


def test_p1_schema_v7_rejects_v6_and_v8_and_summaries_mark_unsupported(tmp_path: Path) -> None:
    async def run() -> None:
        prof = define_profile(id="p", instructions="P", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol(lambda _r: {"text": "ok"}),
        )
        try:
            for bad_ver, sid in ((6, "old-v6"), (7, "old-v7"), (9, "future-v9")):
                paths = session_paths_of(tmp_path, srv.storage, sid)
                paths.journal_path.parent.mkdir(parents=True, exist_ok=True)
                paths.journal_path.write_text(
                    json.dumps({
                        "seq": 1,
                        "changes": [{
                            "id": "session:meta",
                            "value": {
                                "sessionId": sid,
                                "schemaVersion": bad_ver,
                                "rootProfileId": "p",
                                "foregroundConversationId": "main",
                            },
                        }],
                    }) + "\n",
                    encoding="utf-8",
                )
                for fn in (
                    lambda s=sid: srv.open_session(s),
                    lambda s=sid: srv.fork_session(s, new_session_id=f"{s}-fork"),
                    lambda s=sid: srv.delete_session(s),
                    lambda s=sid: srv.inspect_session(s),
                ):
                    with pytest.raises(ServiceError) as exc:
                        await fn()
                    assert exc.value.code == "session-schema-unsupported"
                    assert exc.value.status == 409
                    assert exc.value.details == {"found": bad_ver, "supported": 8}

            sums = await srv.list_session_summaries()
            by_id = {s["sessionId"]: s for s in sums}
            assert by_id["old-v6"]["status"] == "unsupported_schema"
            assert by_id["old-v7"]["status"] == "unsupported_schema"
            assert by_id["future-v9"]["status"] == "unsupported_schema"
        finally:
            await srv.close()

    asyncio.run(run())


def test_p1_12_kind_taxonomy_sideband_record_event_and_idle_staged_events_invariant(tmp_path: Path) -> None:
    # 1. Validate closed 9 persistent vs 3 transient-only & forbidden fields
    for kind in sorted(PERSISTENT_RUNTIME_EVENT_KINDS):
        norm = validate_persistent_runtime_event({"event": kind, "content": "{}"})
        assert norm["event"] == kind and norm["content"] == "{}"

    for bad_kind in (*sorted(TRANSIENT_RUNTIME_EVENT_KINDS), "unknown_event", "completion_output_required", ""):
        with pytest.raises(ServiceError) as exc:
            validate_persistent_runtime_event({"event": bad_kind, "content": "{}"})
        assert exc.value.code == "invalid-input" and exc.value.status == 400

    for bad_field in sorted(FORBIDDEN_EVENT_FIELDS):
        with pytest.raises(ServiceError) as exc_f:
            validate_persistent_runtime_event({
                "event": "conversation_consulted",
                "content": "ok",
                bad_field: True,
            })
        assert exc_f.value.code == "invalid-input" and exc_f.value.status == 400

    # SidebandCommit.record_event rejects transient-only kinds
    sc = SidebandCommit(target_closed=False)
    with pytest.raises(ServiceError) as exc_sc:
        sc.record_event({"event": "task_board_notice", "content": "<task_board_notice/>"})
    assert exc_sc.value.code == "invalid-input" and exc_sc.value.status == 400

    # Stale task_board_notice uses <task_board_notice reason="stale" ...>
    stale_xml = format_task_board_stale_notice_xml(
        {"rev": 2, "activeHeadline": "Work", "items": [{"id": "t1", "title": "Work", "status": "in_progress"}]},
        5,
    )
    assert '<task_board_notice reason="stale"' in stale_xml
    assert "task_board_stale_notice" not in stale_xml

    # 2. Global invariant: lifecycle == "idle" => len(stagedEvents) == 0 across ALL paths!
    async def run() -> None:
        gate_enter = asyncio.Event()
        gate_release = asyncio.Event()

        async def slow_t(_args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            gate_enter.set()
            await gate_release.wait()
            return {"ok": True}

        t_slow = define_tool(name="slow_t", description="Slow", parameters={"type": "object"}, execute=slow_t)
        step = {"n": 0}

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            last_u = next((str(m.get("content", "")) for m in reversed(msgs) if m.get("role") == "user"), "")
            if "SIDEBAND_Q" in last_u:
                return {"text": "sideband-answer", "stop": "stop"}
            if "FAIL_NOW" in last_u:
                return {"error": ServiceError("model-error", 502)}
            if "RUN_SLOW" in last_u and step["n"] == 0:
                step["n"] = 1
                return {"text": "", "stop": "tools", "toolCalls": [{"id": "s1", "name": "slow_t", "arguments": "{}"}]}
            return {"text": "done", "stop": "stop"}

        prof = define_profile(id="p", instructions="P", models={"default": "prov/fast"}, tools=["slow_t"])
        srv = create_agent_server(
            data_dir=tmp_path / "inv",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_slow],
            protocol=ScriptProtocol(handler),
        )
        try:
            sess = await srv.create_session(session_id="s-inv", profile_id="p")
            main_h = sess.conversations.get("main")

            # (a) record_event while IDLE -> directly materialized as durable role:"event", stagedEvents == []!
            await main_h.sideband(
                directive_prompt="SIDEBAND_Q idle",
                on_complete=lambda _res, commit: commit.record_event({
                    "event": "conversation_consulted",
                    "content": json.dumps({"q": "idle"}),
                }),
            )
            assert main_h.record()["lifecycle"] == "idle"
            assert main_h.record()["stagedEvents"] == []
            assert any(
                m.get("role") == "event"
                and m.get("event") == "conversation_consulted"
                and "synthetic" not in m
                and "toolCalls" not in m
                for m in main_h.messages()
            )
            assert point_ready(sess._journal.records) is True

            # (b) record_event while ACTIVE -> staged in stagedEvents; cancel() materializes & clears stagedEvents!
            await main_h.submit("RUN_SLOW")
            await asyncio.wait_for(gate_enter.wait(), timeout=5.0)
            await main_h.sideband(
                directive_prompt="SIDEBAND_Q active",
                on_complete=lambda _res, commit: commit.record_event({
                    "event": "conversation_consulted",
                    "content": json.dumps({"q": "active"}),
                }),
            )
            assert len(main_h.record()["stagedEvents"]) == 1
            assert point_ready(sess._journal.records) is False

            gate_release.set()
            await main_h.cancel()
            await sess.when_idle(timeout_s=5.0)
            assert main_h.record()["lifecycle"] == "idle"
            assert main_h.record()["stagedEvents"] == []
            assert sum(1 for m in main_h.messages() if m.get("role") == "event" and m.get("event") == "conversation_consulted") == 2
            assert point_ready(sess._journal.records) is True

            # (c) Crash recovery with planted stagedEvents on idle/active conversation materializes & clears!
            c_rec = dict(main_h.record())
            c_rec["stagedEvents"] = [{"event": "conversation_consulted", "content": '{"q":"recover"}', "createdAt": now()}]
            sess.commit_changes([conversation_change(c_rec)])
            assert point_ready(sess._journal.records) is False
            await sess.close()

            reopened = await srv.open_session("s-inv")
            await reopened.recover()
            assert reopened.conversations.get("main").record()["lifecycle"] == "idle"
            assert reopened.conversations.get("main").record()["stagedEvents"] == []
            assert sum(
                1 for m in reopened.messages("main")
                if m.get("role") == "event" and m.get("event") == "conversation_consulted"
            ) == 3
            assert point_ready(reopened._journal.records) is True
            await reopened.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p1_anthropic_last_pure_user_idx_strict_rule_and_wire_projection_across_3_protocols() -> None:
    """CRITICAL Anthropic rule:
    - Post-tool `role: "event"` (e.g. `route_handoff`) merged into the `tool_result` user message
      MUST NOT refresh `last_pure_user_idx` -> unsigned assistant before it suppresses `thinking`.
    - Standalone `role: "event"` (NOT following `role: "tool"`) emits a fresh user message and
      DOES refresh `last_pure_user_idx` -> unsigned assistant before it allows `thinking`.
    """
    base_req = {
        "maxOutputTokens": 4096,
        "reasoningEffort": "medium",
        "thinkingBudget": 2048,
        "activeModelKey": "prov/fast",
        "activeModelBindingHash": "h-cur",
    }

    # Case 1: Unsigned assistant with tool call -> tool result -> route_handoff event -> unsigned assistant
    # route_handoff merges into the tool_result user message => MUST NOT refresh last_pure_user_idx!
    msgs_merged_after_tool = [
        {"role": "user", "content": "start"},
        {
            "role": "assistant",
            "model": "prov/fast",
            "modelBindingHash": "h-old",
            "content": "calling tool",
            "toolCalls": [{"id": "tc_1", "name": "echo", "arguments": "{}"}],
        },
        {"role": "tool", "callId": "tc_1", "content": "tool-ok"},
        {"role": "event", "event": "route_handoff", "content": "Model route changed."},
    ]
    anth_merged = anthropic_wire_input({**base_req, "messages": msgs_merged_after_tool})
    # Because the assistant had no valid signature and no pure-user boundary came after it, thinking MUST be omitted!
    assert "thinking" not in anth_merged
    # Verify route_handoff merged into the same user message as tool_result
    last_msg = anth_merged["messages"][-1]
    assert last_msg["role"] == "user"
    types_in_last = [b["type"] for b in last_msg["content"]]
    assert "tool_result" in types_in_last and "text" in types_in_last
    assert any('<runtime_event name="route_handoff">' in b.get("text", "") for b in last_msg["content"] if b["type"] == "text")

    # Case 2: Unsigned assistant (plain text, NO toolCalls) -> standalone role:"event" (e.g. delegation_settled)
    # Standalone event is NOT merged with tool_result => DOES refresh last_pure_user_idx => thinking ENABLED!
    msgs_standalone_event = [
        {"role": "user", "content": "start"},
        {
            "role": "assistant",
            "model": "prov/fast",
            "modelBindingHash": "h-old",
            "content": "unsigned assistant reply",
        },
        {"role": "event", "event": "delegation_settled", "content": '{"delegationRef":"d1","status":"completed"}'},
    ]
    anth_standalone = anthropic_wire_input({**base_req, "messages": msgs_standalone_event})
    assert "thinking" in anth_standalone
    assert anth_standalone["thinking"]["type"] == "enabled"

    # Case 3: compacted_context_anchor raw passthrough & event meta NEVER leaked to model across all 3 protocols!
    msgs_with_anchor_and_meta = [
        {
            "role": "event",
            "event": "compacted_context_anchor",
            "content": "## Compacted Anchor\nscope: replaced_history_only",
            "meta": {"secretIndexOnly": "DO_NOT_LEAK_META"},
        },
        {"role": "user", "content": "continue"},
        {
            "role": "event",
            "event": "task_board_notice",
            "content": '<task_board_notice reason="stale" rev="1">items</task_board_notice>',
            "meta": {"secretNoticeMeta": "NEVER_LEAK"},
        },
    ]
    chat_w = json.dumps(chat_wire_input({"messages": msgs_with_anchor_and_meta}))
    resp_w = json.dumps(responses_wire_input({"messages": msgs_with_anchor_and_meta}))
    anth_w = json.dumps(anthropic_wire_input({**base_req, "messages": msgs_with_anchor_and_meta}))
    for wire_json in (chat_w, resp_w, anth_w):
        assert "## Compacted Anchor" in wire_json
        assert '<runtime_event name="compacted_context_anchor">' not in wire_json
        assert "DO_NOT_LEAK_META" not in wire_json
        assert "NEVER_LEAK" not in wire_json
        assert '<task_board_notice reason=\\"stale\\"' in wire_json


def test_p1_context_units_message_summary_recall_and_settle_feedback_json(tmp_path: Path) -> None:
    # ContextUnit: each persisted role:"event" is its own atomic "event" unit
    sample_msgs = [
        {"index": 0, "role": "user", "content": "hello"},
        {"index": 1, "role": "event", "event": "conversation_consulted", "content": '{"ok":true}'},
        {"index": 2, "role": "assistant", "content": "world"},
        {"index": 3, "role": "event", "event": "delegation_settled", "content": '{"status":"completed"}'},
    ]
    units, _ = segment_raw_units(sample_msgs)
    assert [(u["kind"], u["startMsgIndex"], u["endMsgIndex"]) for u in units] == [
        ("raw", 0, 0),
        ("event", 1, 1),
        ("raw", 2, 2),
        ("event", 3, 3),
    ]

    # End-to-end check: strict_mode_nudge, task_board_settle_reminder, completion_settle_feedback JSON,
    # MessageSummary.event (no synthetic), and artifact_source message_image.role == "event"!
    async def run() -> None:
        bounces = {"n": 0}

        def on_before_settle(ctx: Any) -> dict[str, Any]:
            bounces["n"] += 1
            if bounces["n"] == 1:
                return {"action": "continue", "feedback": "Please polish output"}
            return {"action": "settle"}

        step = {"n": 0}

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            step["n"] += 1
            if step["n"] == 1:
                # Strict mode without submit_turn_output -> strict_mode_nudge!
                return {"text": "forgot structured output", "stop": "stop"}
            if step["n"] == 2:
                # Submit structured output while task_board has open item -> task_board_settle_reminder!
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "sub1", "name": "submit_turn_output", "arguments": json.dumps({"ans": "v1"})}],
                }
            if step["n"] == 3:
                # Mark task board item done first (strict mode requires submit_turn_output alone in its batch)
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {
                            "id": "tb1",
                            "name": "task_board",
                            "arguments": json.dumps({"action": "update", "items": [{"id": "t1", "title": "Done", "status": "done"}]}),
                        },
                    ],
                }
            if step["n"] == 4:
                # Submit structured output -> triggers completion_settle_feedback bounce #1!
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "sub2", "name": "submit_turn_output", "arguments": json.dumps({"ans": "v2"})}],
                }
            return {
                "text": "",
                "stop": "tools",
                "toolCalls": [{"id": "sub3", "name": "submit_turn_output", "arguments": json.dumps({"ans": "final"})}],
            }

        prof = define_profile(
            id="strict_p",
            instructions="Strict",
            models={"default": "prov/fast"},
            completion={
                "mode": "strict",
                "outputSchema": {"type": "object", "required": ["ans"], "properties": {"ans": {"type": "string"}}},
                "maxSettleBounces": 3,
                "settlePresets": {"review": on_before_settle},
            },
            task_board={"requireCleanOnSettle": True},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "p1_events",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol(handler),
        )
        try:
            sess = await srv.create_session(
                session_id="s-p1-ev",
                profile_id="strict_p",
                initial_tasks=[{"id": "t1", "title": "Open task", "status": "in_progress"}],
            )
            await sess.directive(
                "followUp",
                [{"type": "settlePolicy", "preset": "review"}, {"type": "message", "content": "do strict work"}],
            )
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["output"] == {"ans": "final"}

            msgs = sess.messages("main")
            ev_by_kind = {m["event"]: m for m in msgs if m.get("role") == "event"}
            assert "strict_mode_nudge" in ev_by_kind
            assert "task_board_settle_reminder" in ev_by_kind
            assert isinstance(ev_by_kind["task_board_settle_reminder"].get("meta", {}).get("rev"), int)
            assert "completion_settle_feedback" in ev_by_kind
            fb = json.loads(ev_by_kind["completion_settle_feedback"]["content"])
            assert fb == {
                "action": "continue",
                "feedback": "Please polish output",
                "bounceCount": 1,
                "maxBounces": 3,
                "preset": "review",
            }
            for m in msgs:
                if m.get("role") == "event":
                    for bad_k in FORBIDDEN_EVENT_FIELDS:
                        assert bad_k not in m

            # MessageSummary exposes `event`, NEVER `synthetic`
            sums = sess.message_summaries(roles=["event"])
            assert sums["totalMatching"] >= 3
            for item in sums["items"]:
                assert item["role"] == "event"
                assert "synthetic" not in item
                assert item["event"] in PERSISTENT_RUNTIME_EVENT_KINDS

            # artifact_source includes message_image with role == "event"
            ev_img_ref = "a" * 64
            main_rec = dict(sess.get_conversation("main"))
            idx_img = main_rec["messageCount"]
            main_rec["messageCount"] = idx_img + 1
            sess.commit_changes([
                conversation_change(main_rec),
                message_change("main", {
                    "index": idx_img,
                    "role": "event",
                    "event": "conversation_inbox_delivery",
                    "content": "img event",
                    "parts": [{"type": "image", "mediaType": "image/png", "artifactRef": ev_img_ref}],
                    "createdAt": now(),
                }),
            ])
            src = sess.artifact_source(ev_img_ref)
            assert src == {
                "artifactRef": ev_img_ref,
                "contentKind": "binary",
                "sha256": ev_img_ref,
                "kind": "message_image",
                "conversationId": "main",
                "messageIndex": idx_img,
                "role": "event",
            }
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Pillar 2: conversation_spawn(prompt?), conversation_delegate, conversation_send,
#           ObserveItem.lastTurnId, Golden Scenarios A/B/C/D, recover() 4 Cases,
#           and DependencyWaitGraph Deadlock Detection
# ==============================================================================


def test_p2_spawn_atomic_prompt_send_autowake_and_delegate_validation_and_artifacts(tmp_path: Path) -> None:
    async def run() -> None:
        # Tool producing > 10 KiB artifact so we test multi-hop delegation artifact handoff
        make_art = define_tool(
            name="make_art",
            description="Produce large artifact",
            parameters={"type": "object"},
            execute=lambda _a, _c: {"payload": "A" * 90_000},
        )
        seen_expert_tools: list[list[str]] = []
        p_step = {"n": 0}
        exp_step = {"n": 0}

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            sys_t = _sys_text(req)
            msgs = req["payload"]["messages"]
            if "PLAIN_EXPERT" in sys_t:
                seen_expert_tools.append([t["name"] for t in req["payload"].get("tools", [])])
                exp_step["n"] += 1
                ev_msg = next((m for m in msgs if m.get("role") == "event" and m.get("event") == "delegation_assigned"), None)
                assert ev_msg is not None
                assigned = json.loads(ev_msg["content"])
                if exp_step["n"] == 1 and assigned.get("artifactRefs"):
                    ref = assigned["artifactRefs"][0]
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "ra1", "name": "read_artifact", "arguments": json.dumps({"artifactRef": ref, "limit": 64})}],
                    }
                return {"text": "expert-read-artifact-ok", "stop": "stop"}
            if "CHILD_SYS" in sys_t:
                return {"text": "spawned-child-ok", "stop": "stop"}

            p_step["n"] += 1
            if p_step["n"] == 1:
                # Verify conversation_delegate mounted right before conversation_send!
                tnames = [t["name"] for t in req["payload"]["tools"]]
                assert tnames.index("conversation_delegate") == tnames.index("conversation_send") - 1
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "ma1", "name": "make_art", "arguments": "{}"},
                        # Legacy initialMessage rejected!
                        {"id": "sp_bad", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "child", "initialMessage": "no"})},
                        # Blank prompt rejected!
                        {"id": "sp_blank", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "child", "prompt": "   "})},
                        # Valid spawn WITH prompt -> atomic active + delegationRef + turnId!
                        {"id": "sp_ok", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "child", "conversationId": "c_prompt", "prompt": "run child"})},
                        # Valid spawn WITHOUT prompt -> idle + createdBy, zero delegation!
                        {"id": "sp_idle", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "child", "conversationId": "c_idle"})},
                        # conversation_delegate self-target -> 400 self-target-forbidden
                        {"id": "d_self", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "main", "prompt": "loop"})},
                        # conversation_delegate missing target -> 404 conversation-not-found
                        {"id": "d_404", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "ghost", "prompt": "hi"})},
                        # conversation_send legacy wakeMode rejected & blank content rejected
                        {"id": "s_bad_wm", "name": "conversation_send", "arguments": json.dumps({"targetId": "c_idle", "content": "hi", "wakeMode": "always"})},
                        {"id": "s_blank", "name": "conversation_send", "arguments": json.dumps({"targetId": "c_idle", "content": "   "})},
                    ],
                }
            if p_step["n"] == 2:
                # Inspect step 1 tool receipts and delegate artifact to tool-less plain expert!
                receipts = {m["callId"]: json.loads(m["content"]) for m in msgs if m.get("role") == "tool"}
                assert receipts["sp_bad"]["error"]["code"] == "invalid-arguments"
                assert receipts["sp_blank"]["error"]["code"] == "invalid-arguments"
                assert "delegationRef" in receipts["sp_ok"] and "turnId" in receipts["sp_ok"]
                assert "delegationRef" not in receipts["sp_idle"] and "turnId" not in receipts["sp_idle"]
                assert receipts["d_self"]["error"]["code"] == "self-target-forbidden"
                assert receipts["d_404"]["error"]["code"] == "conversation-not-found"
                assert receipts["s_bad_wm"]["error"]["code"] == "invalid-arguments"
                assert receipts["s_blank"]["error"]["code"] == "invalid-arguments"
                art_ref = receipts["ma1"]["artifactRef"]
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {
                            "id": "d_exp",
                            "name": "conversation_delegate",
                            "arguments": json.dumps({"targetId": "plain_exp", "prompt": "inspect artifact", "artifactRefs": [art_ref]}),
                        },
                        {
                            "id": "s_no_wake",
                            "name": "conversation_send",
                            "arguments": json.dumps({"targetId": "c_idle", "content": "fyi note", "autoWake": False}),
                        },
                    ],
                }
            return {"text": "lead-done", "stop": "stop"}

        p_lead = define_profile(
            id="lead",
            instructions="LEAD",
            models={"default": "prov/fast"},
            tools=["make_art"],
            delegation={"allowedProfiles": ["child", "plain_exp"], "maxDepth": 2, "maxOpenChildren": 6},
        )
        p_child = define_profile(id="child", instructions="CHILD_SYS", models={"default": "prov/fast"})
        # Tool-less plain expert MUST automatically mount `read_artifact` when delegated artifactRefs!
        p_exp = define_profile(id="plain_exp", instructions="PLAIN_EXPERT", models={"default": "prov/fast"})

        srv = create_agent_server(
            data_dir=tmp_path / "p2_basic",
            profiles=[p_lead, p_child, p_exp],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[make_art],
            protocol=ScriptProtocol(handler),
        )
        try:
            sess = await srv.create_session(session_id="s-p2-basic", profile_id="lead")
            await sess.create_conversation(profile_id="plain_exp", parent_id="main", conversation_id="plain_exp")
            await sess.submit("kick off")
            await sess.when_idle(timeout_s=5.0)

            assert sess.turns("main")[-1]["output"] == "lead-done"
            # Verify createdBy on both spawned children
            c_prompt_rec = sess.get_conversation("c_prompt")
            c_idle_rec = sess.get_conversation("c_idle")
            assert c_prompt_rec["createdBy"]["kind"] == "delegation" and c_prompt_rec["createdBy"]["callerId"] == "main"
            assert c_idle_rec["createdBy"]["kind"] == "delegation" and c_idle_rec["createdBy"]["callerId"] == "main"

            # Verify tool-less plain_exp automatically mounted read_artifact via delegated artifactRefs!
            assert seen_expert_tools and "read_artifact" in seen_expert_tools[0]
            assert sess.turns("plain_exp")[-1]["output"] == "expert-read-artifact-ok"

            # Verify conversation_send(autoWake=False) persisted wake="if_active" and NEVER woke c_idle!
            assert len(sess.turns("c_idle")) == 0
            c_idle_inbox = [v for k, v in sess._journal.records.items() if k.startswith("conv:c_idle:inbox:") and isinstance(v, dict)]
            assert len(c_idle_inbox) == 1
            assert c_idle_inbox[0]["wake"] == "if_active" and c_idle_inbox[0]["status"] == "queued"

            # Verify delegation:<callRef> records exist and were settled & delivered
            delegs = load_delegations(sess._journal.records)
            assert len(delegs) == 2
            assert all(d["status"] == "completed" and d["deliveredToDelegator"] is True for d in delegs)
            exp_del = next(d for d in delegs if d["targetConversationId"] == "plain_exp")
            assert exp_del.get("artifactRefs") and exp_del.get("producerCallRefs")
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p2_golden_scenario_a_peer_delegation_non_idle_target_and_zero_false_deadlock(tmp_path: Path) -> None:
    """Golden Scenario A:
    - Peer A delegates to unrelated peer C (`parentId` unrelated -> peer-to-peer!).
    - C finishes delegated Turn T_c and IMMEDIATELY starts an independent host turn T_host (never idle!).
    - A's Turn 1 MUST still settle via `delegation_settled` without waiting for C's T_host!
    - A's Turn 2 has zero delegations -> settles immediately.
    - While C runs T_host, C calls `observe(wait=True, [A])` -> ZERO false deadlock (delegation edge already removed)!
    """
    async def run() -> None:
        c_turn1_release = asyncio.Event()
        c_host_started = asyncio.Event()
        c_host_release = asyncio.Event()
        a_step = {"n": 0}
        c_step = {"n": 0}

        async def handler(req: dict[str, Any]) -> dict[str, Any]:
            sys_t = _sys_text(req)
            msgs = req["payload"]["messages"]
            if "PEER_A" in sys_t:
                a_step["n"] += 1
                if a_step["n"] == 1:
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "del_ac",
                            "name": "conversation_delegate",
                            "arguments": json.dumps({"targetId": "peer_c", "prompt": "do peer task"}),
                        }],
                    }
                if a_step["n"] == 2:
                    # First attempt to finish -> CompletionGate Step ② blocks until T_c settles, then delivers delegation_settled!
                    return {"text": "peer-a-turn1-done", "stop": "stop"}
                return {"text": "peer-a-after-settled", "stop": "stop"}
            if "PEER_C" in sys_t:
                c_step["n"] += 1
                if c_step["n"] == 1:
                    await c_turn1_release.wait()
                    return {"text": "c-delegated-result", "stop": "stop"}
                if c_step["n"] == 2:
                    # Independent host Turn T_host on C: calls observe(wait=True, [peer_a]) -> MUST NOT deadlock!
                    c_host_started.set()
                    await c_host_release.wait()
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "obs_ca",
                            "name": "conversation_observe",
                            "arguments": json.dumps({"conversationIds": ["peer_a"], "wait": True, "timeoutMs": 500}),
                        }],
                    }
                obs_m = next((m for m in reversed(msgs) if m.get("role") == "tool" and m.get("callId") == "obs_ca"), None)
                assert obs_m is not None
                obs_data = json.loads(obs_m["content"])
                assert "error" not in obs_data  # Zero false deadlock-detected!
                assert obs_data["conversations"][0].get("lastTurnId") is not None
                return {"text": "c-host-turn-done", "stop": "stop"}
            return {"text": "ok", "stop": "stop"}

        p_root = define_profile(id="root", instructions="ROOT", models={"default": "prov/fast"})
        p_a = define_profile(id="pa", instructions="PEER_A", models={"default": "prov/fast"}, delegation={"allowedProfiles": [], "maxDepth": 0, "maxOpenChildren": 0, "allowCommunication": True})
        p_c = define_profile(id="pc", instructions="PEER_C", models={"default": "prov/fast"}, delegation={"allowedProfiles": [], "maxDepth": 0, "maxOpenChildren": 0, "allowCommunication": True})

        srv = create_agent_server(
            data_dir=tmp_path / "scen_a",
            profiles=[p_root, p_a, p_c],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol(handler),
        )
        try:
            sess = await srv.create_session(session_id="s-scen-a", profile_id="root")
            h_a = await sess.create_conversation(profile_id="pa", parent_id="main", conversation_id="peer_a")
            h_c = await sess.create_conversation(profile_id="pc", parent_id="main", conversation_id="peer_c")

            await h_a.submit("delegate to peer_c")
            # Wait until peer_c has active delegated turn
            for _ in range(100):
                if h_c.record()["lifecycle"] == "active":
                    break
                await asyncio.sleep(0.01)
            assert h_c.record()["lifecycle"] == "active"

            # Queue independent host followUp on peer_c BEFORE T_c finishes so peer_c transitions
            # directly from T_c -> T_host (NEVER stays idle)!
            await h_c.directive("followUp", [{"type": "message", "content": "independent host work"}])
            c_turn1_release.set()

            # Wait for peer_c's T_host to start (holding peer_c ACTIVE!)
            await asyncio.wait_for(c_host_started.wait(), timeout=5.0)
            assert h_c.record()["lifecycle"] == "active"

            # Peer A MUST finish Turn 1 WHILE peer_c is still actively running T_host!
            for _ in range(200):
                if h_a.record()["lifecycle"] == "idle":
                    break
                await asyncio.sleep(0.01)
            assert h_a.record()["lifecycle"] == "idle"
            assert h_a.turns()[-1]["output"] == "peer-a-after-settled"
            assert any(m.get("role") == "event" and m.get("event") == "delegation_settled" for m in h_a.messages())

            # Now release C's T_host which calls observe(wait=True, [peer_a]) -> zero false deadlock!
            c_host_release.set()
            await sess.when_idle(timeout_s=5.0)
            assert h_c.turns()[-1]["output"] == "c-host-turn-done"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p2_golden_scenario_b_fifo_expert_and_abnormal_sibling_preemption(tmp_path: Path) -> None:
    """Golden Scenario B:
    1) Busy expert E receives delegations from BOTH peer A and peer B -> E executes 2 sequential
       dedicated Turns (FIFO, never batched) and delivers separate `delegation_settled` to A and B.
    2) Sibling preemption in CompletionGate Step ②:
       - Sibling 1 `completed` while Sibling 2 is still `running` -> does NOT preempt early.
       - Sibling 1 `failed` while Sibling 2 is still `running` -> DOES preempt immediately!
    """
    async def run() -> None:
        # Part 1: Two delegators A & B -> busy expert E (FIFO sequential dedicated turns)
        e_first_release = asyncio.Event()
        e_first_started = asyncio.Event()
        e_prompts: list[str] = []

        async def handler_fifo(req: dict[str, Any]) -> dict[str, Any]:
            sys_t = _sys_text(req)
            msgs = req["payload"]["messages"]
            if "EXPERT" in sys_t:
                ev = [m for m in msgs if m.get("role") == "event" and m.get("event") == "delegation_assigned"][-1]
                p = json.loads(ev["content"])["prompt"]
                e_prompts.append(p)
                if len(e_prompts) == 1:
                    e_first_started.set()
                    await e_first_release.wait()
                return {"text": f"done:{p}", "stop": "stop"}
            if "DEL_A" in sys_t:
                if not any(m.get("role") == "tool" for m in msgs):
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "da", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "exp", "prompt": "from-A"})}],
                    }
                return {"text": "A-complete", "stop": "stop"}
            if "DEL_B" in sys_t:
                if not any(m.get("role") == "tool" for m in msgs):
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "db", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "exp", "prompt": "from-B"})}],
                    }
                return {"text": "B-complete", "stop": "stop"}
            return {"text": "ok", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path / "scen_b1",
            profiles=[
                define_profile(id="root", instructions="ROOT", models={"default": "prov/fast"}),
                define_profile(id="pa", instructions="DEL_A", models={"default": "prov/fast"}, delegation={"allowedProfiles": [], "maxDepth": 0, "maxOpenChildren": 0, "allowCommunication": True}),
                define_profile(id="pb", instructions="DEL_B", models={"default": "prov/fast"}, delegation={"allowedProfiles": [], "maxDepth": 0, "maxOpenChildren": 0, "allowCommunication": True}),
                define_profile(id="pe", instructions="EXPERT", models={"default": "prov/fast"}),
            ],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol(handler_fifo),
        )
        try:
            sess = await srv.create_session(session_id="s-b1", profile_id="root")
            h_a = await sess.create_conversation(profile_id="pa", parent_id="main", conversation_id="conv_a")
            h_b = await sess.create_conversation(profile_id="pb", parent_id="main", conversation_id="conv_b")
            h_e = await sess.create_conversation(profile_id="pe", parent_id="main", conversation_id="exp")

            await h_a.submit("go A")
            await asyncio.wait_for(e_first_started.wait(), timeout=5.0)
            await h_b.submit("go B")
            # Wait until B's delegation is queued on exp
            for _ in range(100):
                if any(d["delegatorConversationId"] == "conv_b" and d["status"] == "queued" for d in load_delegations(sess._journal.records)):
                    break
                await asyncio.sleep(0.01)
            assert any(d["delegatorConversationId"] == "conv_b" and d["status"] == "queued" for d in load_delegations(sess._journal.records))

            e_first_release.set()
            await sess.when_idle(timeout_s=5.0)

            assert e_prompts == ["from-A", "from-B"]
            assert len(h_e.turns()) == 2  # Strictly 2 dedicated Turns, NEVER batched!
            a_settled_msgs = [m for m in h_a.messages() if m.get("role") == "event" and m.get("event") == "delegation_settled"]
            b_settled_msgs = [m for m in h_b.messages() if m.get("role") == "event" and m.get("event") == "delegation_settled"]
            a_settled = [json.loads(m["content"]) for m in a_settled_msgs]
            b_settled = [json.loads(m["content"]) for m in b_settled_msgs]
            assert len(a_settled) == 1 and a_settled[0]["summary"] == "done:from-A"
            assert "outcome" not in a_settled[0] and "kind" not in a_settled[0]
            assert isinstance(a_settled[0]["targetTurnId"], str) and a_settled[0]["targetTurnId"]
            assert a_settled_msgs[0]["meta"]["targetTurnId"] == a_settled[0]["targetTurnId"]
            assert len(b_settled) == 1 and b_settled[0]["summary"] == "done:from-B"
            assert "outcome" not in b_settled[0] and "kind" not in b_settled[0]
            assert b_settled_msgs[0]["meta"]["targetTurnId"] == b_settled[0]["targetTurnId"]
            await sess.close()
        finally:
            await srv.close()

        # Part 2: Sibling failed preempts CompletionGate Step ② WHILE sibling 2 is still running!
        slow_sib_release = asyncio.Event()
        parent_saw_failure_while_slow_running = {"ok": False}

        async def handler_preempt(req: dict[str, Any]) -> dict[str, Any]:
            sys_t = _sys_text(req)
            msgs = req["payload"]["messages"]
            if "FAIL_SIB" in sys_t:
                return {"error": ServiceError("model-error", 502)}
            if "SLOW_SIB" in sys_t:
                await slow_sib_release.wait()
                return {"text": "slow-sib-done", "stop": "stop"}
            if "PARENT_PRE" in sys_t:
                if not any(m.get("role") == "tool" for m in msgs):
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [
                            {"id": "df", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "sib_fail", "prompt": "fail fast"})},
                            {"id": "ds", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "sib_slow", "prompt": "run slow"})},
                        ],
                    }
                settled_evs = [json.loads(m["content"]) for m in msgs if m.get("role") == "event" and m.get("event") == "delegation_settled"]
                if settled_evs and any(e["status"] == "failed" for e in settled_evs):
                    if not slow_sib_release.is_set():
                        parent_saw_failure_while_slow_running["ok"] = True
                        slow_sib_release.set()
                    return {"text": "handled-sibling-failure", "stop": "stop"}
                return {"text": "attempt-settle", "stop": "stop"}
            return {"text": "ok", "stop": "stop"}

        srv2 = create_agent_server(
            data_dir=tmp_path / "scen_b2",
            profiles=[
                define_profile(id="root", instructions="PARENT_PRE", models={"default": "prov/fast"}, delegation={"allowedProfiles": ["sf", "ss"], "maxDepth": 2, "maxOpenChildren": 4}),
                define_profile(id="sf", instructions="FAIL_SIB", models={"default": "prov/fast"}),
                define_profile(id="ss", instructions="SLOW_SIB", models={"default": "prov/fast"}),
            ],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol(handler_preempt),
        )
        try:
            sess2 = await srv2.create_session(session_id="s-b2", profile_id="root")
            await sess2.create_conversation(profile_id="sf", parent_id="main", conversation_id="sib_fail")
            await sess2.create_conversation(profile_id="ss", parent_id="main", conversation_id="sib_slow")
            await sess2.submit("start two siblings")
            await sess2.when_idle(timeout_s=5.0)
            assert parent_saw_failure_while_slow_running["ok"] is True
            assert sess2.turns("main")[-1]["output"] == "handled-sibling-failure"
            await sess2.close()
        finally:
            await srv2.close()

    asyncio.run(run())


def test_p2_golden_scenario_c_wuntraced_pause_and_sigttin_2hop_hitl_clock_freeze(tmp_path: Path) -> None:
    """Golden Scenario C:
    1) POSIX `WUNTRACED`: target C enters `paused` -> running delegation AND queued delegation PDs
       settle to `paused` (while ordinary host `followUp` PDs stay queued untouched!), wake delegator P,
       and later `resume(C)` completing T_c MUST NOT re-deliver/re-wake P!
    2) POSIX `SIGTTIN`: 2-hop transitive HITL (`P -> C -> G(ask_user)`) freezes P's `turnDurationMs`
       clock while strictly all open delegations are HITL-blocked, and unfreezes immediately when G's
       `ask_user` resolves!
    """
    async def run() -> None:
        # Part 1: WUNTRACED pause + selective queued delegation reclaim keeping ordinary host followUp!
        c_tool_entered = asyncio.Event()
        c_tool_release = asyncio.Event()

        async def gate_c(_a: dict[str, Any], _c: Any) -> dict[str, Any]:
            c_tool_entered.set()
            await c_tool_release.wait()
            return {"ok": True}

        t_gate = define_tool(name="gate_c", description="Gate", parameters={"type": "object"}, execute=gate_c)

        def handler_wuntraced(req: dict[str, Any]) -> dict[str, Any]:
            sys_t = _sys_text(req)
            msgs = req["payload"]["messages"]
            if "WORKER_C" in sys_t:
                if not any(m.get("role") == "tool" for m in msgs):
                    return {"text": "", "stop": "tools", "toolCalls": [{"id": "gc1", "name": "gate_c", "arguments": "{}"}]}
                return {"text": "c-resumed-final", "stop": "stop"}
            if "LEAD_A" in sys_t:
                if not any(m.get("role") == "tool" for m in msgs):
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "da1", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "worker_c", "prompt": "run on c"})}],
                    }
                return {"text": "lead-a-saw-paused", "stop": "stop"}
            if "LEAD_B" in sys_t:
                if not any(m.get("role") == "tool" for m in msgs):
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "db1", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "worker_c", "prompt": "queued on c"})}],
                    }
                return {"text": "lead-b-saw-paused", "stop": "stop"}
            return {"text": "ok", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path / "scen_c1",
            profiles=[
                define_profile(id="root", instructions="ROOT", models={"default": "prov/fast"}, tools=["gate_c"]),
                define_profile(id="la", instructions="LEAD_A", models={"default": "prov/fast"}, delegation={"allowedProfiles": [], "maxDepth": 0, "maxOpenChildren": 0, "allowCommunication": True}),
                define_profile(id="lb", instructions="LEAD_B", models={"default": "prov/fast"}, delegation={"allowedProfiles": [], "maxDepth": 0, "maxOpenChildren": 0, "allowCommunication": True}),
                define_profile(id="wc", instructions="WORKER_C", models={"default": "prov/fast"}, tools=["gate_c"]),
            ],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_gate],
            protocol=ScriptProtocol(handler_wuntraced),
        )
        try:
            sess = await srv.create_session(session_id="s-c1", profile_id="root")
            h_a = await sess.create_conversation(profile_id="la", parent_id="main", conversation_id="lead_a")
            h_b = await sess.create_conversation(profile_id="lb", parent_id="main", conversation_id="lead_b")
            h_c = await sess.create_conversation(profile_id="wc", parent_id="main", conversation_id="worker_c")

            await h_a.submit("delegate running")
            await asyncio.wait_for(c_tool_entered.wait(), timeout=5.0)
            # Queue BOTH a host ordinary followUp AND Lead B's queued delegation on worker_c!
            await h_c.directive("followUp", [{"type": "message", "content": "host ordinary followUp"}])
            await h_b.submit("delegate queued")
            for _ in range(100):
                if any(d["delegatorConversationId"] == "lead_b" and d["status"] == "queued" for d in load_delegations(sess._journal.records)):
                    break
                await asyncio.sleep(0.01)

            # Trigger user_interrupt pause on worker_c -> WUNTRACED settles running + queued delegation as paused,
            # while KEEPING ordinary host followUp PD queued!
            await h_c.directive("interrupt", [])
            c_tool_release.set()

            # Wait for worker_c to become paused AND both lead_a and lead_b to settle!
            for _ in range(200):
                if (
                    h_c.record()["lifecycle"] == "paused"
                    and h_a.record()["lifecycle"] == "idle"
                    and h_b.record()["lifecycle"] == "idle"
                ):
                    break
                await asyncio.sleep(0.01)
            assert h_c.record()["lifecycle"] == "paused"
            assert h_a.record()["lifecycle"] == "idle"
            assert h_b.record()["lifecycle"] == "idle"

            # Verify queued host followUp stayed intact, while queued delegation PD was reclaimed!
            remaining_pds = load_pending_directives(sess._journal.records, "worker_c", only_queued=True)
            assert len(remaining_pds) == 1
            assert "delegationRef" not in remaining_pds[0]
            assert remaining_pds[0]["behaviors"][0]["content"] == "host ordinary followUp"

            # Verify both delegations settled as paused & delivered to lead_a and lead_b!
            delegs = {d["delegatorConversationId"]: d for d in load_delegations(sess._journal.records)}
            assert delegs["lead_a"]["status"] == "paused" and delegs["lead_a"]["deliveredToDelegator"] is True
            assert delegs["lead_b"]["status"] == "paused" and delegs["lead_b"]["deliveredToDelegator"] is True
            a_turns_before = len(h_a.turns())

            # Now resume worker_c -> completes T_c + drains host followUp, MUST NOT re-wake or re-deliver to lead_a!
            await h_c.resume()
            await sess.when_idle(timeout_s=5.0)
            assert len(h_a.turns()) == a_turns_before
            assert sum(1 for m in h_a.messages() if m.get("role") == "event" and m.get("event") == "delegation_settled") == 1
            await sess.close()
        finally:
            await srv.close()

        # Part 2: POSIX SIGTTIN 2-hop transitive HITL clock freeze (P -> C -> G(ask_user))
        ask_created = asyncio.Event()
        ask_id_box: list[str] = []

        def on_inter(r: dict[str, Any]) -> None:
            if r["kind"] == "ask_user":
                ask_id_box.append(r["interactionId"])
                ask_created.set()

        def handler_sigttin(req: dict[str, Any]) -> dict[str, Any]:
            sys_t = _sys_text(req)
            msgs = req["payload"]["messages"]
            if "HOP_P" in sys_t:
                if not any(m.get("role") == "tool" for m in msgs):
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "dp", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "hop_c", "prompt": "ask g"})}],
                    }
                return {"text": "p-survived-sigttin", "stop": "stop"}
            if "HOP_C" in sys_t:
                if not any(m.get("role") == "tool" for m in msgs):
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "dc", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "hop_g", "prompt": "ask human"})}],
                    }
                return {"text": "c-done", "stop": "stop"}
            if "HOP_G" in sys_t:
                if not any(m.get("role") == "tool" for m in msgs):
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "ag", "name": "ask_user", "arguments": json.dumps({"question": "Approve?"})}],
                    }
                return {"text": "g-done", "stop": "stop"}
            return {"text": "ok", "stop": "stop"}

        srv2 = create_agent_server(
            data_dir=tmp_path / "scen_c2",
            profiles=[
                define_profile(
                    id="hp",
                    instructions="HOP_P",
                    models={"default": "prov/fast"},
                    delegation={"allowedProfiles": ["hc"], "maxDepth": 3, "maxOpenChildren": 4, "allowCommunication": True},
                    limits={"turnDurationMs": 220},  # Short 220ms budget!
                ),
                define_profile(
                    id="hc",
                    instructions="HOP_C",
                    models={"default": "prov/fast"},
                    delegation={"allowedProfiles": ["hg"], "maxDepth": 2, "maxOpenChildren": 4, "allowCommunication": True},
                    limits={"turnDurationMs": 220},
                ),
                define_profile(
                    id="hg",
                    instructions="HOP_G",
                    models={"default": "prov/fast"},
                    human_interaction={"allowAskUser": True, "askTimeoutMs": 5000},
                ),
            ],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol(handler_sigttin),
            on_interaction=on_inter,
        )
        try:
            sess2 = await srv2.create_session(session_id="s-c2", profile_id="hp")
            await sess2.create_conversation(profile_id="hc", parent_id="main", conversation_id="hop_c")
            await sess2.create_conversation(profile_id="hg", parent_id="hop_c", conversation_id="hop_g")
            await sess2.submit("start 2-hop hitl")
            await asyncio.wait_for(ask_created.wait(), timeout=5.0)
            # Sleep 350ms (> 220ms turnDurationMs!) while G is blocked on ask_user -> P and C MUST NOT timeout!
            await asyncio.sleep(0.35)
            assert sess2.get_conversation("main")["lifecycle"] == "active"
            assert sess2.get_conversation("hop_c")["lifecycle"] == "active"

            await sess2.interactions.resolve(ask_id_box[0], {"answer": "approved"})
            await sess2.when_idle(timeout_s=5.0)
            assert sess2.turns("main")[-1]["status"] == "completed"
            assert sess2.turns("main")[-1]["output"] == "p-survived-sigttin"
            await sess2.close()
        finally:
            await srv2.close()

    asyncio.run(run())


def test_p2_golden_scenario_d_qnx_isolation_otp_down_reclaim_reparent_and_wait_graph(tmp_path: Path) -> None:
    """Golden Scenario D:
    - QNX late-reply isolation: P Turn 1 times out (`408 turn-duration-exceeded`) while C still runs;
      C finishes late -> neither wakes idle P nor leaks into P Turn 2!
    - OTP `DOWN`: `conversations.close(target)` settles running & queued delegations as `closed`.
    - `interrupt(reclaimQueuedInputs=True)` settles queued delegation as `cancelled`.
    - `reparent(C, B)` preserves original `delegatorTurnId` delivery to A.
    - `DependencyWaitGraph`: `409 deadlock-detected` on `observe(wait=True)` / `conversation_delegate`
      cycle over `explicit ∪ activeDelegation`, whereas `conversation_ask` from delegated child back
      to delegator succeeds (`explicit`-only)!
    """
    async def run() -> None:
        # 1) QNX late-reply isolation + OTP DOWN + interrupt(reclaimQueuedInputs=True)
        c_qnx_release = asyncio.Event()
        c_qnx_started = asyncio.Event()

        async def handler_qnx(req: dict[str, Any]) -> dict[str, Any]:
            sys_t = _sys_text(req)
            msgs = req["payload"]["messages"]
            if "QNX_CHILD" in sys_t:
                c_qnx_started.set()
                await c_qnx_release.wait()
                return {"text": "late-child-reply", "stop": "stop"}
            if "QNX_PARENT" in sys_t:
                last_u = next((m["content"] for m in reversed(msgs) if m["role"] == "user"), "")
                if last_u == "turn1" and not any(m.get("role") == "tool" for m in msgs):
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "dq", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "qnx_c", "prompt": "slow work"})}],
                    }
                return {"text": f"reply-for-{last_u}", "stop": "stop"}
            return {"text": "ok", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path / "scen_d1",
            profiles=[
                define_profile(id="qp", instructions="QNX_PARENT", models={"default": "prov/fast"}, delegation={"allowedProfiles": ["qc"], "maxDepth": 2, "maxOpenChildren": 4, "allowCommunication": True}, limits={"turnDurationMs": 150}),
                define_profile(id="qc", instructions="QNX_CHILD", models={"default": "prov/fast"}),
            ],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol(handler_qnx),
        )
        try:
            sess = await srv.create_session(session_id="s-qnx", profile_id="qp")
            h_c = await sess.create_conversation(profile_id="qc", parent_id="main", conversation_id="qnx_c")
            await sess.submit("turn1")
            await asyncio.wait_for(c_qnx_started.wait(), timeout=5.0)
            # Wait for main Turn 1 to fail with turn-duration-exceeded while qnx_c is still running!
            for _ in range(100):
                if sess.get_conversation("main")["lifecycle"] == "idle":
                    break
                await asyncio.sleep(0.02)
            assert sess.turns("main")[-1]["status"] == "failed"
            assert sess.turns("main")[-1]["code"] == "turn-duration-exceeded"

            # Now release qnx_c -> late completion MUST NOT wake idle main!
            c_qnx_release.set()
            await sess.when_idle(timeout_s=5.0)
            assert len(sess.turns("main")) == 1
            assert not any(m.get("role") == "event" and m.get("event") == "delegation_settled" for m in sess.messages("main"))

            # Start main Turn 2 -> late Turn 1 delegation MUST NOT leak into Turn 2!
            await sess.update_limits({"turnDurationMs": 5000})
            await sess.submit("turn2")
            await sess.when_idle(timeout_s=5.0)
            assert len(sess.turns("main")) == 2
            assert sess.turns("main")[-1]["output"] == "reply-for-turn2"
            assert not any(m.get("role") == "event" and m.get("event") == "delegation_settled" for m in sess.messages("main"))
            await sess.close()
        finally:
            await srv.close()

        # 2) DependencyWaitGraph: child delegated by P calling conversation_delegate(P) -> 409 deadlock-detected,
        #    observe(wait=True, [P]) -> 409 deadlock-detected, while conversation_ask(P) SUCCEEDS!
        child_results: dict[str, Any] = {}

        def handler_wg(req: dict[str, Any]) -> dict[str, Any]:
            sys_t = _sys_text(req)
            msgs = req["payload"]["messages"]
            if "WG_PARENT" in sys_t:
                if any("ask-question" in str(m.get("content", "")) for m in msgs):
                    return {"text": "parent-sideband-answer", "stop": "stop"}
                if not any(m.get("role") == "tool" for m in msgs):
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "d_pc", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "wg_c", "prompt": "check graph"})}],
                    }
                return {"text": "wg-parent-done", "stop": "stop"}
            if "WG_CHILD" in sys_t:
                if not any(m.get("role") == "tool" for m in msgs):
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [
                            {"id": "c_del_back", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "main", "prompt": "cycle!"})},
                            {"id": "c_obs_back", "name": "conversation_observe", "arguments": json.dumps({"conversationIds": ["main"], "wait": True, "timeoutMs": 500})},
                            {"id": "c_ask_back", "name": "conversation_ask", "arguments": json.dumps({"targetId": "main", "question": "ask-question"})},
                        ],
                    }
                for m in msgs:
                    if m.get("role") == "tool":
                        child_results[m["callId"]] = json.loads(m["content"])
                return {"text": "wg-child-done", "stop": "stop"}
            return {"text": "ok", "stop": "stop"}

        srv2 = create_agent_server(
            data_dir=tmp_path / "scen_d2",
            profiles=[
                define_profile(id="wgp", instructions="WG_PARENT", models={"default": "prov/fast"}, delegation={"allowedProfiles": ["wgc"], "maxDepth": 2, "maxOpenChildren": 4, "allowCommunication": True}),
                define_profile(id="wgc", instructions="WG_CHILD", models={"default": "prov/fast"}, delegation={"allowedProfiles": [], "maxDepth": 0, "maxOpenChildren": 0, "allowCommunication": True}),
            ],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol(handler_wg),
        )
        try:
            sess2 = await srv2.create_session(session_id="s-wg", profile_id="wgp")
            await sess2.create_conversation(profile_id="wgc", parent_id="main", conversation_id="wg_c")
            await sess2.submit("test wait graph")
            await sess2.when_idle(timeout_s=5.0)
            assert child_results["c_del_back"]["error"]["code"] == "deadlock-detected"
            assert child_results["c_obs_back"]["error"]["code"] == "deadlock-detected"
            assert "error" not in child_results["c_ask_back"]
            assert child_results["c_ask_back"]["answer"] == "parent-sideband-answer"
            await sess2.close()
        finally:
            await srv2.close()

        # 3) OTP DOWN via conversations.close(target) + interrupt(reclaimQueuedInputs=True)
        block_ev = asyncio.Event()
        entered_ev = asyncio.Event()

        async def blk(_a: dict[str, Any], _c: Any) -> dict[str, Any]:
            entered_ev.set()
            await block_ev.wait()
            return {"ok": True}

        t_blk = define_tool(name="blk", description="Block", parameters={"type": "object"}, execute=blk)

        def handler_down(req: dict[str, Any]) -> dict[str, Any]:
            sys_t = _sys_text(req)
            msgs = req["payload"]["messages"]
            if "DOWN_TARGET" in sys_t:
                if not any(m.get("role") == "tool" for m in msgs):
                    return {"text": "", "stop": "tools", "toolCalls": [{"id": "b1", "name": "blk", "arguments": "{}"}]}
                return {"text": "target-done", "stop": "stop"}
            if "DOWN_LEAD" in sys_t:
                if not any(m.get("role") == "tool" for m in msgs):
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "d_down", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "tgt", "prompt": "work"})}],
                    }
                return {"text": "lead-handled-down", "stop": "stop"}
            return {"text": "ok", "stop": "stop"}

        srv3 = create_agent_server(
            data_dir=tmp_path / "scen_d3",
            profiles=[
                define_profile(id="dl", instructions="DOWN_LEAD", models={"default": "prov/fast"}, tools=["blk"], delegation={"allowedProfiles": ["dt"], "maxDepth": 2, "maxOpenChildren": 4, "allowCommunication": True}),
                define_profile(id="dt", instructions="DOWN_TARGET", models={"default": "prov/fast"}, tools=["blk"]),
            ],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_blk],
            protocol=ScriptProtocol(handler_down),
        )
        try:
            sess3 = await srv3.create_session(session_id="s-down", profile_id="dl")
            h_tgt = await sess3.create_conversation(profile_id="dt", parent_id="main", conversation_id="tgt")
            await sess3.submit("start down")
            await asyncio.wait_for(entered_ev.wait(), timeout=5.0)
            block_ev.set()
            await h_tgt.terminate()
            await sess3.when_idle(timeout_s=5.0)
            assert sess3.turns("main")[-1]["output"] == "lead-handled-down"
            ds = load_delegations(sess3._journal.records)
            assert len(ds) == 1 and ds[0]["status"] == "closed" and ds[0]["deliveredToDelegator"] is True

            # Also verify interrupt(reclaimQueuedInputs=True) cancels a queued delegation PD!
            h_tgt2 = await sess3.create_conversation(profile_id="dt", parent_id="main", conversation_id="tgt2")
            stamp = now()
            sess3.commit_changes([
                delegation_change({
                    "delegationRef": "del_reclaim",
                    "kind": "delegate",
                    "delegatorConversationId": "main",
                    "delegatorTurnId": "t_fake",
                    "targetConversationId": "tgt2",
                    "targetTurnId": None,
                    "status": "queued",
                    "createdAt": stamp,
                    "settledAt": None,
                    "pauseReason": None,
                    "outcome": None,
                    "deliveredToDelegator": False,
                    "observedByDelegator": False,
                }),
                pending_directive_change({
                    "conversationId": "tgt2",
                    "requestId": "req_reclaim",
                    "control": "followUp",
                    "behaviors": [],
                    "options": {},
                    "hasMessage": True,
                    "delegationRef": "del_reclaim",
                    "delegationPrompt": "to be reclaimed",
                    "delegatorConversationId": "main",
                    "status": "queued",
                    "sequence": 1,
                    "createdAt": stamp,
                }),
            ])
            await h_tgt2.directive("interrupt", [], reclaim_queued_inputs=True)
            assert sess3._journal.records[delegation_key("del_reclaim")]["status"] == "cancelled"
            assert load_pending_directives(sess3._journal.records, "tgt2", only_queued=True) == []
            await sess3.close()
        finally:
            await srv3.close()

    asyncio.run(run())


def test_p2_recover_all_4_delegation_cases_and_bounded_outcome(tmp_path: Path) -> None:
    # Verify delegation outcome bounds (plain summary <= 4096 B, structured output <= 8192 B)
    plain_big = build_completed_delegation_outcome(output="X" * 10_000, is_structured_submit=False)
    assert "output" not in plain_big and len(plain_big["summary"].encode("utf-8")) <= DELEGATION_SUMMARY_MAX_BYTES
    struct_big = build_completed_delegation_outcome(output={"big": "Y" * 12_000}, is_structured_submit=True)
    assert struct_big["output"]["_truncated"] is True and struct_big["output"]["bytes"] > DELEGATION_OUTPUT_MAX_BYTES

    async def run() -> None:
        prof = define_profile(id="p", instructions="P", models={"default": "prov/fast"}, delegation={"allowedProfiles": ["p"], "maxDepth": 2, "maxOpenChildren": 4, "allowCommunication": True})
        srv = create_agent_server(
            data_dir=tmp_path / "rec4",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol(lambda _r: {"text": "recovered-ok"}),
        )
        try:
            sess = await srv.create_session(session_id="s-rec4", profile_id="p")
            await sess.create_conversation(profile_id="p", parent_id="main", conversation_id="c_dead_parent")
            stamp = now()
            # Plant Case (4): queued delegation whose delegator turn is dead (non-running / idle)!
            sess.commit_changes([
                delegation_change({
                    "delegationRef": "del_orphan_q",
                    "kind": "delegate",
                    "delegatorConversationId": "main",
                    "delegatorTurnId": "turn_already_dead",
                    "targetConversationId": "c_dead_parent",
                    "targetTurnId": None,
                    "status": "queued",
                    "createdAt": stamp,
                    "settledAt": None,
                    "pauseReason": None,
                    "outcome": None,
                    "deliveredToDelegator": False,
                    "observedByDelegator": False,
                }),
                pending_directive_change({
                    "conversationId": "c_dead_parent",
                    "requestId": "req_orphan_q",
                    "control": "followUp",
                    "behaviors": [],
                    "options": {},
                    "hasMessage": True,
                    "delegationRef": "del_orphan_q",
                    "delegationPrompt": "stale work",
                    "delegatorConversationId": "main",
                    "status": "queued",
                    "sequence": 1,
                    "createdAt": stamp,
                }),
            ])
            await sess.close()

            reopened = await srv.open_session("s-rec4")
            await reopened.recover()
            assert reopened._journal.records[delegation_key("del_orphan_q")]["status"] == "cancelled"
            assert load_pending_directives(reopened._journal.records, "c_dead_parent", only_queued=True) == []
            assert point_ready(reopened._journal.records) is True
            await reopened.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Pillar 3: usage-statistics@0.4.0, maxSessionTokens Confirmed Lower Bound,
#           5-State resume(), quota_paused Preflight, Unified Errors & Recovery
# ==============================================================================


def test_p3_usage_statistics_v0_4_0_full_contract_and_warm_cold_parity(tmp_path: Path) -> None:
    # 1. Empty scope: observed=0, total=0, unknownAttempts=0, cache ratios=None
    empty = summarize_session_usage({}, commit_seq=1)
    assert empty == {
        "scope": {},
        "snapshot": {"commitSeq": 1},
        "totals": {
            "attempts": 0,
            "incompleteAttempts": 0,
            "tokens": {
                "input": {"observed": 0, "reportedAttempts": 0, "finalAttempts": 0},
                "output": {"observed": 0, "reportedAttempts": 0, "finalAttempts": 0},
                "cacheRead": {"observed": 0, "reportedAttempts": 0, "finalAttempts": 0},
                "cacheWrite": {"observed": 0, "reportedAttempts": 0, "finalAttempts": 0},
                "reasoning": {"observed": 0, "reportedAttempts": 0, "finalAttempts": 0},
                "total": 0,
            },
            "cache": {
                "eligibleAttempts": 0,
                "eligibleInputTokens": 0,
                "hitTokens": 0,
                "hitRate": None,
                "attemptCoverage": None,
                "inputCoverage": None,
                "nonReadInputTokens": 0,
            },
        },
        "byModel": [],
        "byConversation": [],
        "byPurpose": [],
    }

    # 2. All-unknown scope (single failed attempt with top-level usage: None, finalFields: None -> VALID!)
    all_unk_recs = {
        "attempt:r1:1": {
            "requestRef": "r1",
            "number": 1,
            "status": "failed",
            "conversationId": "main",
            "turnId": "t1",
            "purpose": "turn",
            "model": "prov/b",
            "usage": None,
            "finalFields": None,
        }
    }
    all_unk = summarize_session_usage(all_unk_recs, commit_seq=2)
    assert all_unk["totals"]["attempts"] == 1
    assert all_unk["totals"]["incompleteAttempts"] == 1
    assert all_unk["totals"]["tokens"]["input"] == {"observed": None, "reportedAttempts": 0, "finalAttempts": 0}
    assert all_unk["totals"]["tokens"]["total"] is None
    assert all_unk["totals"]["cache"] == {
        "eligibleAttempts": 0,
        "eligibleInputTokens": 0,
        "hitTokens": 0,
        "hitRate": None,
        "attemptCoverage": 0.0,
        "inputCoverage": None,
        "nonReadInputTokens": None,
    }

    # 3. Inner usage field == None -> 503 corrupt-session!
    with pytest.raises(ServiceError) as exc_inner_null:
        summarize_session_usage({
            "attempt:r1:1": {
                "requestRef": "r1",
                "number": 1,
                "status": "succeeded",
                "conversationId": "main",
                "purpose": "turn",
                "model": "prov/a",
                "usage": {"input": None, "output": 5},
                "finalFields": ["output"],
            }
        })
    assert exc_inner_null.value.code == "corrupt-session" and exc_inner_null.value.status == 503

    # 4. Form conflict (attempt:r1 and attempt:r1:1 with conflicting data) -> 503 corrupt-session!
    with pytest.raises(ServiceError) as exc_conflict:
        summarize_session_usage({
            "attempt:r1": {
                "requestRef": "r1",
                "number": 1,
                "status": "succeeded",
                "conversationId": "main",
                "purpose": "turn",
                "model": "prov/a",
                "usage": {"input": 10, "output": 5},
                "finalFields": ["input", "output"],
            },
            "attempt:r1:1": {
                "requestRef": "r1",
                "number": 1,
                "status": "succeeded",
                "conversationId": "main",
                "purpose": "turn",
                "model": "prov/a",
                "usage": {"input": 20, "output": 5},
                "finalFields": ["input", "output"],
            },
        })
    assert exc_conflict.value.code == "corrupt-session" and exc_conflict.value.status == 503

    # 5. Safe integer overflow (> 2^53 - 1) -> 503 usage-overflow (both summarize & lower bound)!
    overflow_recs = {
        "attempt:r1:1": {
            "requestRef": "r1",
            "number": 1,
            "status": "succeeded",
            "conversationId": "main",
            "purpose": "turn",
            "model": "prov/a",
            "usage": {"input": SAFE_MAX_INT, "output": 1},
            "finalFields": ["input", "output"],
        }
    }
    with pytest.raises(ServiceError) as exc_ov1:
        summarize_session_usage(overflow_recs)
    assert exc_ov1.value.code == "usage-overflow" and exc_ov1.value.status == 503
    with pytest.raises(ServiceError) as exc_ov2:
        confirmed_session_tokens_lower_bound(overflow_recs)
    assert exc_ov2.value.code == "usage-overflow" and exc_ov2.value.status == 503

    # 6. Mixed cache metrics, purpose filter, ASCII codepoint sorting & warm vs cold parity!
    async def run() -> None:
        step = {"n": 0}

        def handler(_req: dict[str, Any]) -> dict[str, Any]:
            step["n"] += 1
            if step["n"] == 1:
                return {
                    "text": "r1",
                    "stop": "stop",
                    "usage": {"input": 100, "output": 20, "cacheRead": 60, "cacheWrite": 10, "reasoning": 5},
                    "finalFields": ["input", "output", "cacheRead", "cacheWrite", "reasoning"],
                }
            return {
                "text": "probe-r",
                "stop": "stop",
                "usage": {"input": 40, "output": 10, "cacheRead": 0},
                "finalFields": ["input", "output", "cacheRead"],
            }

        prof = define_profile(id="p", instructions="P", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=tmp_path / "u_parity",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol(handler),
        )
        try:
            sess = await srv.create_session(session_id="s-u-par", profile_id="p")
            await sess.submit("hello")
            await sess.when_idle(timeout_s=5.0)
            await sess.conversations.foreground().probe(prompt="check")

            u_all = sess.usage()
            u_probe = sess.usage(purpose="probe")
            assert u_all["totals"]["attempts"] == 2
            assert u_all["totals"]["incompleteAttempts"] == 0
            assert u_all["totals"]["tokens"]["total"] == 170
            assert u_all["totals"]["cache"] == {
                "eligibleAttempts": 2,
                "eligibleInputTokens": 140,
                "hitTokens": 60,
                "hitRate": 60 / 140,
                "attemptCoverage": 1.0,
                "inputCoverage": 1.0,
                "nonReadInputTokens": 80,
            }
            assert [p["purpose"] for p in u_all["byPurpose"]] == ["probe", "turn"]  # ASCII ascending!
            assert u_probe["scope"] == {"purpose": "probe"}
            assert u_probe["totals"]["attempts"] == 1
            assert u_probe["totals"]["tokens"]["cacheRead"] == {"observed": 0, "reportedAttempts": 1, "finalAttempts": 1}
            await sess.close()

            # Compare warm index vs deleted index (cold) on BOTH open_session AND inspect_session!
            insp_warm = await srv.inspect_session("s-u-par")
            try:
                assert insp_warm.usage() == u_all
                assert insp_warm.usage(purpose="probe") == u_probe
            finally:
                insp_warm.close()

            idx_dir = session_paths_of(tmp_path / "u_parity", srv.storage, "s-u-par").index_dir
            shutil.rmtree(idx_dir)
            insp_cold = await srv.inspect_session("s-u-par")
            try:
                assert insp_cold.usage() == u_all
                assert insp_cold.usage(purpose="probe") == u_probe
            finally:
                insp_cold.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p3_max_session_tokens_confirmed_lower_bound_5_state_resume_and_quota_preflight(tmp_path: Path) -> None:
    async def run() -> None:
        step = {"n": 0}
        gate = define_tool(name="noop", description="Noop", parameters={"type": "object"}, execute=lambda _a, _c: {"ok": True})

        def handler(_req: dict[str, Any]) -> dict[str, Any]:
            step["n"] += 1
            if step["n"] == 1:
                # Provisional UNCONFIRMED usage (1200 >= 1000 limit, finalFields=[]) -> MUST NOT pause!
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "n1", "name": "noop", "arguments": "{}"}],
                    "usage": {"input": 1200, "output": 100},
                    "finalFields": [],
                }
            if step["n"] == 2:
                # Confirmed input=700 + output=400 = 1100 >= 1000 EVEN THOUGH step 1 left totals.tokens.total == None!
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "n2", "name": "noop", "arguments": "{}"}],
                    "usage": {"input": 700, "output": 400},
                    "finalFields": ["input", "output"],
                }
            return {"text": "resumed-after-quota-lifted", "stop": "stop", "usage": {"input": 10, "output": 5}, "finalFields": ["input", "output"]}

        prof = define_profile(
            id="qp",
            instructions="QP",
            models={"default": "prov/fast", "allowed": ["prov/fast", "prov/pro"]},
            tools=["noop"],
            limits={"maxSessionTokens": 1000},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "quota_lb",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[gate],
            protocol=ScriptProtocol(handler),
        )
        try:
            sess = await srv.create_session(session_id="s-qlb", profile_id="qp")
            main_h = sess.conversations.get("main")

            # Resume on clean idle with no queued input -> 409 not-paused
            with pytest.raises(ServiceError) as exc_idle:
                await main_h.resume()
            assert exc_idle.value.code == "not-paused" and exc_idle.value.status == 409

            await main_h.submit("go")
            await sess.when_idle(timeout_s=5.0)
            # Step 1 did NOT trigger quota_paused (provisional), Step 2 DID trigger quota_paused (confirmed 1100 >= 1000)!
            assert step["n"] == 2
            assert sess.usage()["totals"]["tokens"]["total"] is None
            assert main_h.record()["lifecycle"] == "paused"
            assert main_h.record()["pauseReason"] == "quota_paused"

            # resume() while still over quota -> 429 session-token-quota-reached { limit: 1000, actual: 1100 }
            with pytest.raises(ServiceError) as exc_res:
                await main_h.resume()
            assert exc_res.value.code == "session-token-quota-reached" and exc_res.value.status == 429
            assert exc_res.value.details == {"limit": 1000, "actual": 1100}

            # directive() preflight on paused(quota_paused): followUp / steer / non-empty interrupt -> 429 zero side effect!
            seq_before = sess._journal.seq
            for ctrl, behs in (
                ("followUp", [{"type": "message", "content": "hi"}]),
                ("steer", [{"type": "message", "content": "hi"}]),
                ("interrupt", [{"type": "message", "content": "hi"}]),
            ):
                with pytest.raises(ServiceError) as exc_dir:
                    await main_h.directive(ctrl, behs)
                assert exc_dir.value.code == "session-token-quota-reached" and exc_dir.value.status == 429
            assert sess._journal.seq == seq_before  # ZERO journal writes!

            # Non-waking configure() & empty interrupt([]) ARE allowed while quota_paused!
            await main_h.configure(model="prov/pro")
            assert main_h.record()["activeBinding"]["model"] == "prov/pro"
            assert main_h.record()["lifecycle"] == "paused"

            # Clear watermark via update_limits({"maxSessionTokens": None}) -> resume() succeeds!
            await sess.update_limits({"maxSessionTokens": None})
            await main_h.resume()
            await sess.when_idle(timeout_s=5.0)
            assert main_h.record()["lifecycle"] == "idle"
            assert main_h.turns()[-1]["output"] == "resumed-after-quota-lifted"

            # 5-state resume() on closed conversation -> 409 conversation-closed!
            child_h = await sess.create_conversation(profile_id="qp", parent_id="main", conversation_id="c_cl")
            await child_h.terminate()
            with pytest.raises(ServiceError) as exc_cl:
                await child_h.resume()
            assert exc_cl.value.code == "conversation-closed" and exc_cl.value.status == 409
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p3_unified_error_codes_and_crash_recovery_attempt_and_call_semantics(tmp_path: Path) -> None:
    async def run() -> None:
        # 1. Unified error codes: 403 profile-not-allowed, 409 max-depth-exceeded, 409 invalid-reparent,
        #    409 reparent-cycle, 404 background-task-not-found, 400 invalid-request-id, 409 request-id-conflict
        t_read_op = define_tool(name="read_op", description="Read", parameters={"type": "object"}, idempotent=True, execute=lambda _a, _c: {"ok": True})
        t_write_op = define_tool(name="write_op", description="Write", parameters={"type": "object"}, idempotent=False, execute=lambda _a, _c: {"ok": True})
        p_root = define_profile(
            id="root",
            instructions="R",
            models={"default": "prov/fast"},
            tools=["read_op", "write_op"],
            delegation={"allowedProfiles": ["mid"], "maxDepth": 1, "maxOpenChildren": 4},
        )
        p_mid = define_profile(
            id="mid",
            instructions="M",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["mid"], "maxDepth": 1, "maxOpenChildren": 4},
        )
        p_other = define_profile(id="other", instructions="O", models={"default": "prov/fast"})

        srv = create_agent_server(
            data_dir=tmp_path / "err_codes",
            profiles=[p_root, p_mid, p_other],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_read_op, t_write_op],
            protocol=ScriptProtocol(lambda _r: {"text": "ok"}),
        )
        try:
            sess = await srv.create_session(session_id="s-errs", profile_id="root")
            await sess.submit("seed")
            await sess.when_idle(timeout_s=5.0)
            sp = sess.safe_points()[-1]["pointId"]

            # 409 invalid-reparent on root
            with pytest.raises(ServiceError) as e_root_rep:
                await sess.conversations.reparent("main", "main")
            assert e_root_rep.value.code == "invalid-reparent" and e_root_rep.value.status == 409

            c1 = await sess.create_conversation(profile_id="mid", parent_id="main", conversation_id="c1")
            # 409 max-depth-exceeded when creating child under depth-exhausted c1
            with pytest.raises(ServiceError) as e_depth:
                await sess.create_conversation(profile_id="mid", parent_id="c1", conversation_id="c2")
            assert e_depth.value.code == "max-depth-exceeded" and e_depth.value.status == 409

            # 409 reparent-cycle on self-reparent
            with pytest.raises(ServiceError) as e_cyc:
                await sess.conversations.reparent("c1", "c1")
            assert e_cyc.value.code == "reparent-cycle" and e_cyc.value.status == 409

            # 404 background-task-not-found
            with pytest.raises(ServiceError) as e_bg:
                await sess.background_tasks.cancel_task("main", "bg_missing")
            assert e_bg.value.code == "background-task-not-found" and e_bg.value.status == 404

            # 400 invalid-request-id on bad rewind operation_id regex
            with pytest.raises(ServiceError) as e_rid:
                await sess.rewind(point_id=sp, operation_id="bad id with spaces!")
            assert e_rid.value.code == "invalid-request-id" and e_rid.value.status == 400

            # 409 request-id-conflict on rewind expectedHead mismatch
            cur_br = next(b for b in sess.branches() if b["isCurrent"])
            exp_head = {"branchId": cur_br["branchId"], "head": cur_br["head"]}
            await sess.rewind(point_id=sp, operation_id="op_valid_1", expected_head=exp_head)
            with pytest.raises(ServiceError) as e_rc:
                await sess.rewind(
                    point_id=sp,
                    operation_id="op_valid_1",
                    expected_head={"branchId": cur_br["branchId"], "head": "wrong_head"},
                )
            assert e_rc.value.code == "request-id-conflict" and e_rc.value.status == 409

            # 2. Crash recovery unified semantics:
            #    - pending attempt -> status: "failed", error.code: "interrupted-by-crash"
            #    - !dispatchStarted call -> not-executed / not-executed
            #    - dispatchStarted idempotent call -> failed / interrupted-by-crash (no effectUncertain)
            #    - dispatchStarted non-idempotent call -> failed / interrupted-unknown (effectUncertain=True)
            stamp = now()
            m_rec = dict(sess.get_conversation("main"))
            m_rec["lifecycle"] = "active"
            m_rec["activeTurnId"] = "turn_crash"
            m_rec["activeRequestId"] = "req_crash"
            sess.commit_changes([
                conversation_change(m_rec),
                {"id": "turn:turn_crash", "value": {
                    "turnId": "turn_crash",
                    "conversationId": "main",
                    "requestId": "req_crash",
                    "status": "running",
                    "createdAt": stamp,
                }},
                attempt_change({
                    "requestRef": "req_crash_att",
                    "number": 1,
                    "status": "pending",
                    "conversationId": "main",
                    "turnId": "turn_crash",
                    "purpose": "turn",
                    "model": "prov/fast",
                    "createdAt": stamp,
                }),
                {"id": "call:c_nodisp", "value": {
                    "callRef": "c_nodisp",
                    "callId": "id_nodisp",
                    "conversationId": "main",
                    "turnId": "turn_crash",
                    "requestId": "req_crash",
                    "name": "write_op",
                    "status": "running",
                    "dispatchStarted": False,
                    "replay": "unsafe",
                    "createdAt": stamp,
                }},
                {"id": "call:c_idemp", "value": {
                    "callRef": "c_idemp",
                    "callId": "id_idemp",
                    "conversationId": "main",
                    "turnId": "turn_crash",
                    "requestId": "req_crash",
                    "name": "read_op",
                    "status": "running",
                    "dispatchStarted": True,
                    "replay": "safe",
                    "createdAt": stamp,
                }},
                {"id": "call:c_nonidemp", "value": {
                    "callRef": "c_nonidemp",
                    "callId": "id_nonidemp",
                    "conversationId": "main",
                    "turnId": "turn_crash",
                    "requestId": "req_crash",
                    "name": "write_op",
                    "status": "running",
                    "dispatchStarted": True,
                    "replay": "unsafe",
                    "createdAt": stamp,
                }},
            ])
            await sess.close()

            reopened = await srv.open_session("s-errs")
            await reopened.recover()
            att = reopened._journal.records["attempt:req_crash_att:1"]
            assert att["status"] == "failed" and att["error"]["code"] == "interrupted-by-crash"
            c_nd = reopened._journal.records["call:c_nodisp"]
            assert c_nd["status"] == "not-executed" and c_nd["error"]["code"] == "not-executed"
            c_id = reopened._journal.records["call:c_idemp"]
            assert c_id["status"] == "failed" and c_id["error"]["code"] == "interrupted-by-crash" and not c_id.get("effectUncertain")
            c_ni = reopened._journal.records["call:c_nonidemp"]
            assert c_ni["status"] == "failed" and c_ni["error"]["code"] == "interrupted-unknown" and c_ni.get("effectUncertain") is True
            await reopened.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_p2_observe_last_turn_id_strict_pair_receipts_dedup_ephemeral_down_and_reparent_delivery(tmp_path: Path) -> None:
    async def run() -> None:
        # 1) observe(wait=True) receives lastTurnId == targetTurnId & terminal status -> marks observedByDelegator=True
        #    so CompletionGate Step ② does NOT emit a duplicate delegation_settled event!
        #    Meanwhile observe(wait=False) while target is still running MUST NOT mark observedByDelegator!
        c_release = asyncio.Event()
        obs_seen_running = {"ok": False}
        obs_seen_done = {"lastTurnId": None}

        async def handler_obs(req: dict[str, Any]) -> dict[str, Any]:
            sys_t = _sys_text(req)
            msgs = req["payload"]["messages"]
            if "OBS_CHILD" in sys_t:
                await c_release.wait()
                return {"text": "child-observed-output", "stop": "stop"}
            if "OBS_PARENT" in sys_t:
                tool_msgs = {m["callId"]: json.loads(m["content"]) for m in msgs if m.get("role") == "tool"}
                if "d1" not in tool_msgs:
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "d1", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "oc", "prompt": "work"})}],
                    }
                if "o_run" not in tool_msgs:
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "o_run", "name": "conversation_observe", "arguments": json.dumps({"conversationIds": ["oc"], "wait": False})}],
                    }
                if "o_wait" not in tool_msgs:
                    item_run = tool_msgs["o_run"]["conversations"][0]
                    assert item_run["lastTurnStatus"] == "running"
                    assert item_run["lastTurnId"] == tool_msgs["d1"]["turnId"]
                    obs_seen_running["ok"] = True
                    c_release.set()
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "o_wait", "name": "conversation_observe", "arguments": json.dumps({"conversationIds": ["oc"], "wait": True, "timeoutMs": 5000})}],
                    }
                item_done = tool_msgs["o_wait"]["conversations"][0]
                obs_seen_done["lastTurnId"] = item_done.get("lastTurnId")
                assert item_done["lastTurnStatus"] == "completed"
                return {"text": "parent-dedup-done", "stop": "stop"}
            return {"text": "ok", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path / "obs_dedup",
            profiles=[
                define_profile(id="op", instructions="OBS_PARENT", models={"default": "prov/fast"}, delegation={"allowedProfiles": ["oc"], "maxDepth": 2, "maxOpenChildren": 4, "allowCommunication": True}),
                define_profile(id="oc", instructions="OBS_CHILD", models={"default": "prov/fast"}),
            ],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol(handler_obs),
        )
        try:
            sess = await srv.create_session(session_id="s-obs-dedup", profile_id="op")
            await sess.create_conversation(profile_id="oc", parent_id="main", conversation_id="oc")
            await sess.submit("run observe dedup")
            await sess.when_idle(timeout_s=5.0)
            assert obs_seen_running["ok"] is True
            assert obs_seen_done["lastTurnId"] is not None
            dels = load_delegations(sess._journal.records)
            assert len(dels) == 1
            assert dels[0]["observedByDelegator"] is True
            assert dels[0]["deliveredToDelegator"] is False
            assert not any(m.get("role") == "event" and m.get("event") == "delegation_settled" for m in sess.messages("main"))
            await sess.close()
        finally:
            await srv.close()

        # 2) Ephemeral auto-close real-terminal-status priority (completed wins over closed) +
        #    reparent(C, B) preserves original delegatorTurnId delivery to A!
        eph_release = asyncio.Event()
        eph_started = asyncio.Event()

        async def handler_eph_rep(req: dict[str, Any]) -> dict[str, Any]:
            sys_t = _sys_text(req)
            msgs = req["payload"]["messages"]
            if "EPH_TGT" in sys_t:
                eph_started.set()
                await eph_release.wait()
                return {"text": "eph-real-completed", "stop": "stop"}
            if "A_DEL" in sys_t:
                if not any(m.get("role") == "tool" for m in msgs):
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "da", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "eph_c", "prompt": "first"})}],
                    }
                return {"text": "a-got-completed", "stop": "stop"}
            if "B_DEL" in sys_t:
                if not any(m.get("role") == "tool" for m in msgs):
                    return {
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "db", "name": "conversation_delegate", "arguments": json.dumps({"targetId": "eph_c", "prompt": "queued-second"})}],
                    }
                return {"text": "b-got-closed", "stop": "stop"}
            return {"text": "ok", "stop": "stop"}

        srv2 = create_agent_server(
            data_dir=tmp_path / "eph_rep",
            profiles=[
                define_profile(id="root", instructions="ROOT", models={"default": "prov/fast"}, delegation={"allowedProfiles": ["pa", "pb", "pe"], "maxDepth": 3, "maxOpenChildren": 6}),
                define_profile(id="pa", instructions="A_DEL", models={"default": "prov/fast"}, delegation={"allowedProfiles": ["pe"], "maxDepth": 2, "maxOpenChildren": 4, "allowCommunication": True}),
                define_profile(id="pb", instructions="B_DEL", models={"default": "prov/fast"}, delegation={"allowedProfiles": ["pe"], "maxDepth": 2, "maxOpenChildren": 4, "allowCommunication": True}),
                define_profile(id="pe", instructions="EPH_TGT", models={"default": "prov/fast"}, retention="ephemeral"),
            ],
            providers=[DEFAULT_PROVIDER],
            protocol=ScriptProtocol(handler_eph_rep),
        )
        try:
            sess2 = await srv2.create_session(session_id="s-eph-rep", profile_id="root")
            h_a = await sess2.create_conversation(profile_id="pa", parent_id="main", conversation_id="conv_a")
            h_b = await sess2.create_conversation(profile_id="pb", parent_id="main", conversation_id="conv_b")
            await sess2.create_conversation(profile_id="pe", parent_id="conv_a", conversation_id="eph_c")

            await h_a.submit("go a")
            await asyncio.wait_for(eph_started.wait(), timeout=5.0)
            await h_b.submit("go b")
            for _ in range(100):
                if any(d["delegatorConversationId"] == "conv_b" and d["status"] == "queued" for d in load_delegations(sess2._journal.records)):
                    break
                await asyncio.sleep(0.01)

            # Reparent eph_c from conv_a -> conv_b WHILE eph_c is running conv_a's delegation!
            await sess2.conversations.reparent("eph_c", "conv_b")
            eph_release.set()
            await sess2.when_idle(timeout_s=5.0)

            by_del = {d["delegatorConversationId"]: d for d in load_delegations(sess2._journal.records)}
            # Real terminal status `completed` wins on eph_c's finishing turn AND still delivers to original delegator conv_a!
            assert by_del["conv_a"]["status"] == "completed" and by_del["conv_a"]["deliveredToDelegator"] is True
            # Queued delegation from conv_b settles as `closed` via OTP DOWN when eph_c auto-closes!
            assert by_del["conv_b"]["status"] == "closed" and by_del["conv_b"]["deliveredToDelegator"] is True
            assert h_a.turns()[-1]["output"] == "a-got-completed"
            assert h_b.turns()[-1]["output"] == "b-got-closed"
            await sess2.close()
        finally:
            await srv2.close()

    asyncio.run(run())


def test_p3_live_cancel_non_idempotent_effect_uncertain_and_recover_case3_drift_wuntraced(tmp_path: Path) -> None:
    async def run() -> None:
        # 1) Live cancel() on running dispatched non-idempotent tool -> status="failed", code="result-unknown", effectUncertain=True
        #    while running dispatched idempotent tool -> status="failed", code="cancelled", NO effectUncertain!
        both_started = asyncio.Event()
        started_count = {"n": 0}
        never_ev = asyncio.Event()

        async def _slow_tool(_a: dict[str, Any], _c: Any) -> dict[str, Any]:
            started_count["n"] += 1
            if started_count["n"] >= 2:
                both_started.set()
            await never_ev.wait()
            return {"ok": True}

        t_safe = define_tool(name="safe_slow", description="Safe", parameters={"type": "object"}, idempotent=True, execute=_slow_tool)
        t_mut = define_tool(name="mut_slow", description="Mut", parameters={"type": "object"}, idempotent=False, execute=_slow_tool)
        p_c = define_profile(
            id="pc",
            instructions="PC",
            models={"default": "prov/fast"},
            tools=["safe_slow", "mut_slow"],
            tool_scheduling={"maxConcurrentTools": 4},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "live_cancel_unc",
            profiles=[p_c],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[t_safe, t_mut],
            protocol=ScriptProtocol(lambda _r: {
                "text": "",
                "stop": "tools",
                "toolCalls": [
                    {"id": "cs1", "name": "safe_slow", "arguments": "{}"},
                    {"id": "cm1", "name": "mut_slow", "arguments": "{}"},
                ],
            }),
        )
        try:
            sess = await srv.create_session(session_id="s-lcu", profile_id="pc")
            await sess.submit("run both")
            await asyncio.wait_for(both_started.wait(), timeout=5.0)
            await sess.conversations.get("main").cancel()
            await sess.when_idle(timeout_s=5.0)
            facts = {f["name"]: f for f in sess.tool_facts("main")}
            assert facts["safe_slow"]["status"] == "failed"
            assert facts["safe_slow"]["error"]["code"] == "cancelled"
            assert not facts["safe_slow"].get("effectUncertain")
            assert facts["mut_slow"]["status"] == "failed"
            assert facts["mut_slow"]["error"]["code"] == "result-unknown"
            assert facts["mut_slow"].get("effectUncertain") is True
            await sess.close()
        finally:
            await srv.close()

        # 2) recover() Case (3): implementation-drift HITL pause -> WUNTRACED settles running + selectively reclaims
        #    queued delegation PDs as `paused` while keeping ordinary host followUp PDs intact!
        prov_a = {
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://api.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "fast", "contextTokens": 128_000, "maxOutputTokens": 4096}],
        }
        prov_drifted = {
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://api.example.invalid/v2-drifted",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "fast", "contextTokens": 128_000, "maxOutputTokens": 4096}],
        }
        p_hitl = define_profile(
            id="ph",
            instructions="PH",
            models={"default": "prov/fast"},
            human_interaction={"allowAskUser": True, "askTimeoutMs": 60_000},
            delegation={"allowedProfiles": ["ph"], "maxDepth": 2, "maxOpenChildren": 4, "allowCommunication": True},
        )
        ask_ev = asyncio.Event()
        srv_a = create_agent_server(
            data_dir=tmp_path / "drift_wuntraced",
            profiles=[p_hitl],
            providers=[prov_a],
            protocol=ScriptProtocol(lambda _r: {
                "text": "",
                "stop": "tools",
                "toolCalls": [{"id": "au1", "name": "ask_user", "arguments": json.dumps({"question": "wait?"})}],
            }),
            on_interaction=lambda r: ask_ev.set() if r["kind"] == "ask_user" else None,
        )
        try:
            sa = await srv_a.create_session(session_id="s-drift-wu", profile_id="ph")
            hc = await sa.create_conversation(profile_id="ph", parent_id="main", conversation_id="child_hitl")
            await hc.submit("block on ask_user")
            await asyncio.wait_for(ask_ev.wait(), timeout=5.0)
            active_tid = hc.record()["activeTurnId"]
            stamp = now()
            # Plant a running delegation on active_tid, a queued delegation PD, AND an ordinary host followUp PD!
            sa.commit_changes([
                delegation_change({
                    "delegationRef": "del_run_drift",
                    "kind": "delegate",
                    "delegatorConversationId": "main",
                    "delegatorTurnId": "t_parent",
                    "targetConversationId": "child_hitl",
                    "targetTurnId": active_tid,
                    "status": "running",
                    "createdAt": stamp,
                    "settledAt": None,
                    "pauseReason": None,
                    "outcome": None,
                    "deliveredToDelegator": False,
                    "observedByDelegator": False,
                }),
                delegation_change({
                    "delegationRef": "del_q_drift",
                    "kind": "delegate",
                    "delegatorConversationId": "main",
                    "delegatorTurnId": "t_parent",
                    "targetConversationId": "child_hitl",
                    "targetTurnId": None,
                    "status": "queued",
                    "createdAt": stamp,
                    "settledAt": None,
                    "pauseReason": None,
                    "outcome": None,
                    "deliveredToDelegator": False,
                    "observedByDelegator": False,
                }),
                pending_directive_change({
                    "conversationId": "child_hitl",
                    "requestId": "pd_del_drift",
                    "control": "followUp",
                    "behaviors": [],
                    "options": {},
                    "hasMessage": True,
                    "delegationRef": "del_q_drift",
                    "prompt": "queued deleg",
                    "status": "queued",
                    "sequence": 1,
                    "createdAt": stamp,
                }),
                pending_directive_change({
                    "conversationId": "child_hitl",
                    "requestId": "pd_host_keep",
                    "control": "followUp",
                    "behaviors": [{"type": "message", "content": "host msg kept"}],
                    "options": {},
                    "hasMessage": True,
                    "status": "queued",
                    "sequence": 2,
                    "createdAt": stamp,
                }),
            ])
            await sa.close()
        finally:
            await srv_a.close()

        # Reopen under drifted provider (baseUrl changed -> implementationHash drifted!) and recover()!
        srv_b = create_agent_server(
            data_dir=tmp_path / "drift_wuntraced",
            profiles=[p_hitl],
            providers=[prov_drifted],
            protocol=ScriptProtocol(lambda _r: {"text": "ok"}),
        )
        try:
            sb = await srv_b.open_session("s-drift-wu")
            assert sb.implementation_info()["compatible"] is False
            await sb.recover()
            c_after = sb.get_conversation("child_hitl")
            assert c_after["lifecycle"] == "paused"
            assert c_after["pauseReason"] == "implementation-drift"
            assert sb._journal.records[delegation_key("del_run_drift")]["status"] == "paused"
            assert sb._journal.records[delegation_key("del_q_drift")]["status"] == "paused"
            # Ordinary host followUp PD MUST survive untouched while queued delegation PD was reclaimed!
            kept_pds = load_pending_directives(sb._journal.records, "child_hitl", only_queued=True)
            assert [p["requestId"] for p in kept_pds] == ["pd_host_keep"]
            await sb.close()
        finally:
            await srv_b.close()

    asyncio.run(run())
