"""Comprehensive verification suite for Solaris Agent v0.15.0 (Python):

Tool Call Arguments Integrity, Anthropic Replay Hardening, and
Context-Percentage-Aware Output Limits (`tool-conversations@0.12.0`,
`conversation-runtime@0.8.0`, `model-catalog@0.7.0`).

Covers every scenario in design.md & tasks.md:
1. Version, exports, zero runtime dependencies, and strict 6-layer AST DAG
   (0 upward imports, 0 SCCs).
2. L1 `Profile.context` (`toolOutputContextRatio`, `maxToolOutputBytes`)
   dual-gate validation (`define_profile` + `create_agent_server`/`update_surface`),
   camelCase/snake_case alias rules, canonical surface normalization
   (omitted == `{}` == explicit defaults -> `changed == False`), and zero
   `implementation_hash` v6 drift (`0` `409 implementation-incompatible`).
3. Exact IEEE-754 `resolve_single_tool_output_limit` & `resolve_tool_output_limit`
   matrix across 1K/8K/32K/64K/128K/200K/1M/fallback & batch_size 1/2/4/8 + custom tuning.
4. Pillar 1 unit & adversarial coverage:
   - `persist_raw_arguments` serialized JSON byte offload (`\u0000` 6x expansion)
   - `summarize_tool_arguments` (Tier-1 <= 8 KiB, Unicode code-point sorting, reserved
     keys omitted, `_omittedFields` <= 2048 B / <= 128 B per key / max 64 names +
     `_omittedFieldCount`, non-object JSON, `> 2 MiB` uniform minimal summary, invalid
     JSON & non-finite `NaN`/`Infinity`/`1e999` `_preview` <= 1024 B)
   - `select_message_tool_arguments` (actual Commit 1 overhead, `<= 256 KiB` verbatim,
     Tier-1 -> Tier-2 fallback under extreme parallelism)
   - `anthropic_messages._parse_tool_use_input` (empty -> `{}`, valid object, non-object
     `{"_value": ...}`, legacy 4096-char truncated & huge multi-byte malformed &
     `NaN`/`Infinity`/`1e999` string/dict -> `{"_raw": ...}`, lone UTF-16 surrogate
     sanitization, never crashes `json.dumps(..., allow_nan=False)`, never `{}`).
5. Live local `aiohttp` multi-protocol E2E (`anthropic-messages`, `openai-responses`,
   `chat-completions`): 16 KiB + 200 KiB `write`/`edit` verbatim history & wire replay,
   and retroactive healing of already-persisted legacy v0.14.0 4096-char truncated
   session on Anthropic wire (`{"_raw": ...}`).
6. Large & adversarial batches E2E (zero `413 record-too-large`): 350 KiB summary,
   > 1 MiB oversized rejection, 10 x 55 KiB parallel batch + tiny call, and `\u0000`
   adversarial escape batch.
7. Pillar 2 dynamic output limits across ALL 4 domain projection sites (foreground,
   background finished, background ready, recovered pending approval), multimodal
   `to_model_parts` halved text budget, parallel batch scaling (`8 x 100 KiB` escape-heavy),
   and `error_content` bounded at `8,192` serialized inner bytes.
8. Pillar 2 built-in tools: `read_artifact` (dynamic default/clamp, `serialized_inner_json_bytes`,
   inline `{value: page}` zero secondary file, updated description), `load_skill`
   (`32K` vs `200K` inline threshold & preview cap, KV-cache invariance), and
   `recall_context` large verbatim overflow (`store_evidence` + `p1.` + exact-schema
   preview + byte-for-byte `read_artifact` reconstruction).
9. Pillar 2 storage & scheduling guardrails: zero `call.schedule.content` /
   `call.schedule.parts` on new writes + legacy non-running fallback readers,
   `materialize_late_scheduling_results` & `build_scheduling_delivery_messages`
   768 KiB entire-row cap with single-item forward progress, `commit_batch_receipts`
   ACK chunking safety, and `recovery.py` crash-recovery `schedule.delivered = True`
   double-delivery guard.
"""

from __future__ import annotations

import ast
import asyncio
import base64
import json
import math
import struct
import zlib
from pathlib import Path
from typing import Any

import pytest

import solaris_agent
from solaris_agent import (
    BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES,
    DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
    DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO,
    DefaultProtocol,
    ERROR_CONTENT_MAX_BYTES,
    MAX_TOOL_OUTPUT_BYTES,
    MAX_TOOL_OUTPUT_CONTEXT_RATIO,
    MIN_BATCH_PER_CALL_OUTPUT_BYTES,
    MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES,
    MIN_TOOL_OUTPUT_BYTES,
    ProfileDefinition,
    SESSION_SCHEMA_VERSION,
    ServiceError,
    TOOL_OUTPUT_BYTES_PER_TOKEN,
    __version__,
    create_agent_server,
    define_profile,
    define_tool,
    resolve_single_tool_output_limit,
    resolve_tool_output_limit,
)
from solaris_agent.definitions import (
    BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES as DEF_BATCH_CAP,
    DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES as DEF_FALLBACK,
    DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO as DEF_RATIO,
    ERROR_CONTENT_MAX_BYTES as DEF_ERROR_MAX,
    MAX_TOOL_OUTPUT_BYTES as DEF_MAX_OUT,
    MAX_TOOL_OUTPUT_CONTEXT_RATIO as DEF_MAX_RATIO,
    MIN_BATCH_PER_CALL_OUTPUT_BYTES as DEF_MIN_BATCH,
    MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES as DEF_MIN_CFG,
    MIN_TOOL_OUTPUT_BYTES as DEF_MIN_OUT,
    TOOL_OUTPUT_BYTES_PER_TOKEN as DEF_BPT,
    resolve_single_tool_output_limit as def_resolve_single,
    resolve_tool_output_limit as def_resolve_limit,
)
from solaris_agent.llm.anthropic_messages import _parse_tool_use_input, _wire_input as anthropic_wire
from solaris_agent.records.conversation import conversation_change, message_change, message_key
from solaris_agent.runtime.context.schedule_projection import (
    LATE_SCHEDULING_ROW_CAP_BYTES,
    _scheduled_call_content,
    _scheduled_call_parts,
    build_scheduling_delivery_messages,
    collect_undelivered_late_settled,
    materialize_late_scheduling_results,
)
from solaris_agent.runtime.context.tool_assembly import build_read_artifact_tool
from solaris_agent.runtime.execution.dispatch import BatchContext, commit_batch_receipts
from solaris_agent.runtime.tools.arguments import (
    ARG_SUMMARY_MAX_OMITTED_KEY_BYTES,
    ARG_SUMMARY_MAX_OMITTED_NAMES,
    ARG_SUMMARY_MAX_OMITTED_TOTAL_BYTES,
    ARG_SUMMARY_MAX_TOTAL_BYTES,
    BATCH_ADMIT_ROW_CAP_BYTES,
    INLINE_ARGUMENT_BYTES,
    MESSAGE_TOOL_ARGUMENTS_INLINE_BYTES,
    minimal_argument_summary,
    persist_raw_arguments,
    select_message_tool_arguments,
    serialized_inner_json_bytes,
    summarize_tool_arguments,
)
from solaris_agent.runtime.tools.evidence import encode_artifact_page
from solaris_agent.runtime.tools.projection import projected_content
from solaris_agent.runtime.tools.records import call_change, error_content
from solaris_agent.storage.journal import Journal, MAX_RECORD_BYTES
from solaris_agent.storage.journal_index import INDEX_VERSION
from solaris_agent.storage.layout import resolve_storage_options, session_paths_of


def _session_paths(data_dir: Path, session_id: str):
    return session_paths_of(data_dir, resolve_storage_options(None), session_id)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_png(width: int = 16, height: int = 16, min_bytes: int = 0) -> bytes:
    def _chunk(tag: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(tag + data) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    raw_rows = b"".join(b"\x00" + (b"\x11\x22\x33" * width) for _ in range(height))
    idat = zlib.compress(raw_rows)
    chunks = [b"\x89PNG\r\n\x1a\n", _chunk(b"IHDR", ihdr), _chunk(b"IDAT", idat)]
    if min_bytes > 0:
        cur = sum(len(c) for c in chunks) + 12
        if cur < min_bytes:
            pad = bytes(((i * 37 + 13) & 0xFF) for i in range(min_bytes - cur + 64))
            chunks.append(_chunk(b"tEXt", b"pad\x00" + pad))
    chunks.append(_chunk(b"IEND", b""))
    return b"".join(chunks)


def _provider(
    *,
    pid: str = "prov",
    ptype: str = "chat-completions",
    models: list[dict[str, Any]] | None = None,
    base_url: str = "https://api.example.invalid/v1",
) -> dict[str, Any]:
    return {
        "id": pid,
        "type": ptype,
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "test-key"},
        "models": models
        or [
            {"id": "m8k", "contextTokens": 8_192, "maxOutputTokens": 2_048},
            {"id": "m32k", "contextTokens": 32_768, "maxOutputTokens": 4_096},
            {"id": "m200k", "contextTokens": 200_000, "maxOutputTokens": 8_192, "inputModalities": ["text", "image"]},
            {"id": "m1m", "contextTokens": 1_000_000, "maxOutputTokens": 16_384, "inputModalities": ["text", "image"]},
        ],
    }


class ScriptProto:
    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self.requests: list[dict[str, Any]] = []

    async def stream(self, req: dict[str, Any]):
        self.requests.append(req)
        item = self._handler(req, len(self.requests) - 1) if callable(self._handler) else self._handler[len(self.requests) - 1]
        text = item.get("text", "")
        blocks = item.get("blocks", [{"type": "text", "text": text}] if text else [])
        ev: dict[str, Any] = {
            "type": "result",
            "text": text,
            "blocks": blocks,
            "stop": item.get("stop", "stop"),
            "usage": item.get("usage", {"input": 10, "output": 5}),
            "finalFields": ["input", "output"],
        }
        if item.get("toolCalls"):
            ev["toolCalls"] = item["toolCalls"]
        yield ev


def _assert_all_journal_rows_under_1mib(journal_path: Path) -> int:
    raw_lines = [ln for ln in journal_path.read_bytes().splitlines(keepends=True) if ln.strip()]
    assert len(raw_lines) > 0
    for idx, line in enumerate(raw_lines, start=1):
        assert len(line) <= MAX_RECORD_BYTES, f"row {idx} exceeded 1 MiB: {len(line)} B"
    return len(raw_lines)


def _sse_frame(data: dict[str, Any] | str, event: str | None = None) -> bytes:
    prefix = f"event: {event}\n" if event else ""
    body = data if isinstance(data, str) else json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    return f"{prefix}data: {body}\n\n".encode("utf-8")


def _chunk_str(s: str, size: int = 16_384) -> list[str]:
    return [s[i : i + size] for i in range(0, len(s), size)] or [""]


def _anthropic_sse(*, text: str = "", tool_calls: list[dict[str, Any]] | None = None) -> list[bytes]:
    frames: list[bytes] = [
        _sse_frame(
            {
                "type": "message_start",
                "message": {"id": "msg_1", "role": "assistant", "usage": {"input_tokens": 20}},
            },
            event="message_start",
        )
    ]
    idx = 0
    if text:
        frames.append(_sse_frame(
            {"type": "content_block_start", "index": idx, "content_block": {"type": "text", "text": ""}},
            event="content_block_start",
        ))
        frames.append(_sse_frame(
            {"type": "content_block_delta", "index": idx, "delta": {"type": "text_delta", "text": text}},
            event="content_block_delta",
        ))
        frames.append(_sse_frame({"type": "content_block_stop", "index": idx}, event="content_block_stop"))
        idx += 1
    for tc in tool_calls or ():
        frames.append(_sse_frame(
            {
                "type": "content_block_start",
                "index": idx,
                "content_block": {"type": "tool_use", "id": tc["id"], "name": tc["name"], "input": {}},
            },
            event="content_block_start",
        ))
        for piece in _chunk_str(tc["arguments"]):
            frames.append(_sse_frame(
                {
                    "type": "content_block_delta",
                    "index": idx,
                    "delta": {"type": "input_json_delta", "partial_json": piece},
                },
                event="content_block_delta",
            ))
        frames.append(_sse_frame({"type": "content_block_stop", "index": idx}, event="content_block_stop"))
        idx += 1
    stop_reason = "tool_use" if tool_calls else "end_turn"
    frames.append(_sse_frame(
        {"type": "message_delta", "delta": {"stop_reason": stop_reason}, "usage": {"output_tokens": 12}},
        event="message_delta",
    ))
    frames.append(_sse_frame({"type": "message_stop"}, event="message_stop"))
    return frames


def _responses_sse(*, text: str = "", tool_calls: list[dict[str, Any]] | None = None) -> list[bytes]:
    frames: list[bytes] = []
    out_idx = 0
    if text:
        frames.append(_sse_frame(
            {"type": "response.output_text.delta", "output_index": out_idx, "delta": text},
            event="response.output_text.delta",
        ))
        out_idx += 1
    for tc in tool_calls or ():
        frames.append(_sse_frame(
            {
                "type": "response.output_item.added",
                "output_index": out_idx,
                "item": {"type": "function_call", "call_id": tc["id"], "name": tc["name"], "arguments": ""},
            },
            event="response.output_item.added",
        ))
        for piece in _chunk_str(tc["arguments"]):
            frames.append(_sse_frame(
                {"type": "response.function_call_arguments.delta", "output_index": out_idx, "delta": piece},
                event="response.function_call_arguments.delta",
            ))
        out_idx += 1
    frames.append(_sse_frame(
        {"type": "response.completed", "response": {"status": "completed", "usage": {"input_tokens": 15, "output_tokens": 8}}},
        event="response.completed",
    ))
    return frames


def _chat_sse(*, text: str = "", tool_calls: list[dict[str, Any]] | None = None) -> list[bytes]:
    frames: list[bytes] = []
    if text:
        frames.append(_sse_frame({"choices": [{"index": 0, "delta": {"content": text}, "finish_reason": None}]}))
    if tool_calls:
        for i, tc in enumerate(tool_calls):
            pieces = _chunk_str(tc["arguments"])
            frames.append(_sse_frame({
                "choices": [{
                    "index": 0,
                    "delta": {
                        "tool_calls": [{
                            "index": i,
                            "id": tc["id"],
                            "type": "function",
                            "function": {"name": tc["name"], "arguments": pieces[0]},
                        }],
                    },
                    "finish_reason": None,
                }],
            }))
            for piece in pieces[1:]:
                frames.append(_sse_frame({
                    "choices": [{
                        "index": 0,
                        "delta": {"tool_calls": [{"index": i, "function": {"arguments": piece}}]},
                        "finish_reason": None,
                    }],
                }))
        finish = "tool_calls"
    else:
        finish = "stop"
    frames.append(_sse_frame({"choices": [{"index": 0, "delta": {}, "finish_reason": finish}]}))
    frames.append(_sse_frame({"choices": [], "usage": {"prompt_tokens": 14, "completion_tokens": 6}}))
    frames.append(_sse_frame("[DONE]"))
    return frames


# ---------------------------------------------------------------------------
# 1. Version, Exports, Zero Deps, & Strict 6-Layer AST DAG
# ---------------------------------------------------------------------------


def test_v0_15_0_version_exports_zero_deps_and_6_layer_ast_dag() -> None:
    assert __version__ == "0.20.0"
    assert SESSION_SCHEMA_VERSION == 7
    assert INDEX_VERSION == 9

    assert TOOL_OUTPUT_BYTES_PER_TOKEN == DEF_BPT == 4
    assert DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO == DEF_RATIO == 0.10
    assert MAX_TOOL_OUTPUT_CONTEXT_RATIO == DEF_MAX_RATIO == 0.50
    assert MIN_TOOL_OUTPUT_BYTES == DEF_MIN_OUT == 8_192
    assert MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES == DEF_MIN_CFG == 4_096
    assert MAX_TOOL_OUTPUT_BYTES == DEF_MAX_OUT == 262_144
    assert DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES == DEF_FALLBACK == 65_536
    assert BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES == DEF_BATCH_CAP == 393_216
    assert MIN_BATCH_PER_CALL_OUTPUT_BYTES == DEF_MIN_BATCH == 1_024
    assert ERROR_CONTENT_MAX_BYTES == DEF_ERROR_MAX == 8_192
    assert resolve_single_tool_output_limit is def_resolve_single
    assert resolve_tool_output_limit is def_resolve_limit

    for sym in (
        "TOOL_OUTPUT_BYTES_PER_TOKEN",
        "DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO",
        "MAX_TOOL_OUTPUT_CONTEXT_RATIO",
        "MIN_TOOL_OUTPUT_BYTES",
        "MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES",
        "MAX_TOOL_OUTPUT_BYTES",
        "DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES",
        "BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES",
        "MIN_BATCH_PER_CALL_OUTPUT_BYTES",
        "ERROR_CONTENT_MAX_BYTES",
        "resolve_single_tool_output_limit",
        "resolve_tool_output_limit",
    ):
        assert sym in solaris_agent.__all__

    py_root = Path(__file__).resolve().parent.parent
    pyproject = (py_root / "pyproject.toml").read_text(encoding="utf-8")
    assert 'version = "0.20.0"' in pyproject
    assert "dependencies = []" in pyproject

    # Strict 6-layer acyclic DAG across python/src/solaris_agent (0 upward imports, 0 SCCs)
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

    py_files = sorted(src_root.rglob("*.py"))
    known_files: set[str] = set()
    for py_file in py_files:
        rel = py_file.relative_to(src_root)
        parts = list(rel.with_suffix("").parts)
        mod_name = "solaris_agent" if parts == ["__init__"] else "solaris_agent." + ".".join(
            parts[:-1] if parts[-1] == "__init__" else parts
        )
        known_files.add(mod_name)

    graph: dict[str, set[str]] = {}
    upward: list[tuple[str, int, str, int]] = []
    for py_file in py_files:
        rel = py_file.relative_to(src_root)
        parts = list(rel.with_suffix("").parts)
        mod_name = "solaris_agent" if parts == ["__init__"] else "solaris_agent." + ".".join(
            parts[:-1] if parts[-1] == "__init__" else parts
        )
        top = parts[0] if parts[0] != "__init__" else "__root__"
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        deps: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.level > 0:
                pkg_parts = parts[:-1]
                base = pkg_parts[: len(pkg_parts) - (node.level - 1)]
                targets: list[list[str]] = []
                if node.module:
                    targets.append(base + node.module.split("."))
                else:
                    for alias in node.names:
                        cand = base + [alias.name]
                        if "solaris_agent." + ".".join(cand) in known_files:
                            targets.append(cand)
                        elif base:
                            targets.append(base)
                for target_parts in targets:
                    if not target_parts:
                        continue
                    target_mod = "solaris_agent." + ".".join(target_parts)
                    deps.add(target_mod)
                    target_top = target_parts[0]
                    if top in layer_of and target_top in layer_of:
                        if layer_of[target_top] > layer_of[top]:
                            upward.append((mod_name, layer_of[top], target_mod, layer_of[target_top]))
        graph[mod_name] = deps

    assert upward == [], f"upward layer imports found: {upward}"

    # Tarjan SCC check (zero cycles of length >= 2)
    internal_nodes = set(graph)
    index_counter = [0]
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()
    sccs: list[list[str]] = []

    def _strongconnect(v: str) -> None:
        indices[v] = lowlink[v] = index_counter[0]
        index_counter[0] += 1
        stack.append(v)
        on_stack.add(v)
        for w in sorted(graph.get(v, ())):
            if w not in internal_nodes:
                continue
            if w not in indices:
                _strongconnect(w)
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

    for m in sorted(graph):
        if m not in indices:
            _strongconnect(m)
    assert sccs == [], f"import cycles (SCCs) found: {sccs}"


# ---------------------------------------------------------------------------
# 2. Profile.context Dual-Gate Validation, Canonical update_surface, Zero v6 409
# ---------------------------------------------------------------------------


def test_v0_15_0_profile_context_validation_canonical_update_surface_and_zero_v6_drift(
    tmp_path: Path,
) -> None:
    invalid_contexts: list[dict[str, Any]] = [
        {"toolOutputContextRatio": 0.1, "tool_output_context_ratio": 0.1},
        {"maxToolOutputBytes": 8192, "max_tool_output_bytes": 8192},
        {"toolOutputContextRatio": None},
        {"tool_output_context_ratio": None},
        {"maxToolOutputBytes": None},
        {"max_tool_output_bytes": None},
        {"toolOutputContextRatio": True},
        {"toolOutputContextRatio": False},
        {"toolOutputContextRatio": "0.1"},
        {"toolOutputContextRatio": float("nan")},
        {"toolOutputContextRatio": float("inf")},
        {"toolOutputContextRatio": float("-inf")},
        {"toolOutputContextRatio": 0},
        {"toolOutputContextRatio": -0.05},
        {"toolOutputContextRatio": 0.5001},
        {"toolOutputContextRatio": 0.6},
        {"maxToolOutputBytes": True},
        {"maxToolOutputBytes": 8192.0},
        {"maxToolOutputBytes": "8192"},
        {"maxToolOutputBytes": 1024},
        {"maxToolOutputBytes": 4095},
        {"maxToolOutputBytes": 262_145},
        {"maxToolOutputBytes": 512_000},
    ]

    # Gate 1: define_profile rejects every invalid context with 400 invalid-profile
    for bad_ctx in invalid_contexts:
        with pytest.raises(ServiceError) as exc_info:
            define_profile(
                id="p",
                instructions="inst",
                models={"default": "prov/m200k"},
                context=bad_ctx,
            )
        assert exc_info.value.code == "invalid-profile"
        assert exc_info.value.status == 400

    # Gate 2: direct ProfileDefinition bypassing define_profile is rejected at create_agent_server & update_surface
    prov = _provider()
    for idx, bad_ctx in enumerate(invalid_contexts):
        raw_prof = ProfileDefinition(
            id="p",
            instructions="inst",
            models={"default": "prov/m200k"},
            tools=(),
            completion={"mode": "open"},
            retention="persistent",
            limits={},
            context=bad_ctx,
        )
        with pytest.raises(ServiceError) as exc_info:
            create_agent_server(
                data_dir=tmp_path / f"bad_srv_{idx}",
                profiles=[raw_prof],
                providers=[prov],
                protocol=ScriptProto([]),
            )
        assert exc_info.value.code == "invalid-profile"
        assert exc_info.value.status == 400

    # Valid snake_case normalization
    p_snake = define_profile(
        id="p",
        instructions="inst",
        models={"default": "prov/m200k"},
        context={"tool_output_context_ratio": 0.5, "max_tool_output_bytes": 4_096},
    )
    assert p_snake.context == {"toolOutputContextRatio": 0.5, "maxToolOutputBytes": 4_096}

    async def _run_surface_check() -> None:
        p_omitted = define_profile(id="p", instructions="inst", models={"default": "prov/m200k"})
        p_empty = define_profile(id="p", instructions="inst", models={"default": "prov/m200k"}, context={})
        p_explicit_def = define_profile(
            id="p",
            instructions="inst",
            models={"default": "prov/m200k"},
            context={"toolOutputContextRatio": 0.10, "maxToolOutputBytes": 262_144},
        )
        p_tuned = define_profile(
            id="p",
            instructions="inst",
            models={"default": "prov/m200k"},
            context={"toolOutputContextRatio": 0.20, "maxToolOutputBytes": 131_072},
        )

        srv = create_agent_server(
            data_dir=tmp_path / "canon_srv",
            profiles=[p_omitted],
            providers=[prov],
            protocol=ScriptProto([{"text": "ok1", "stop": "stop"}, {"text": "ok2", "stop": "stop"}]),
        )
        try:
            sess = await srv.create_session(session_id="s-ctx", profile_id="p")
            await sess.submit("turn 1")
            await sess.when_idle(timeout_s=5.0)
            hash_before = sess.implementation_info()["boundHash"]

            # Omitted == {} == explicit defaults -> changed == False!
            upd_empty = await srv.update_surface(profiles=[p_empty])
            assert upd_empty["changed"] is False
            upd_def = await srv.update_surface(profiles=[p_explicit_def])
            assert upd_def["changed"] is False

            # Direct invalid ProfileDefinition via update_surface -> 400 invalid-profile
            bad_direct = ProfileDefinition(
                id="p",
                instructions="inst",
                models={"default": "prov/m200k"},
                tools=(),
                completion={"mode": "open"},
                retention="persistent",
                limits={},
                context={"maxToolOutputBytes": 1024},
            )
            with pytest.raises(ServiceError) as exc_upd:
                await srv.update_surface(profiles=[bad_direct])
            assert exc_upd.value.code == "invalid-profile" and exc_upd.value.status == 400

            # Real change -> changed == True AND zero implementation_hash v6 drift!
            upd_real = await srv.update_surface(profiles=[p_tuned])
            assert upd_real["changed"] is True
            info_after = sess.implementation_info()
            assert info_after["compatible"] is True
            assert info_after["boundHash"] == hash_before
            assert info_after["availableHash"] == hash_before

            # Continue existing v6 session without 409
            await sess.submit("turn 2")
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["output"] == "ok2"
            await sess.close()

            # Cold reopen with tuned context -> compatible, zero 409!
            reopened = await srv.open_session("s-ctx")
            assert reopened.implementation_info()["compatible"] is True
            await reopened.close()
        finally:
            await srv.close()

    asyncio.run(_run_surface_check())


# ---------------------------------------------------------------------------
# 3. Exact Dynamic Output Limit Matrix (IEEE-754)
# ---------------------------------------------------------------------------


def test_v0_15_0_dynamic_output_limit_exact_formula_matrix() -> None:
    expected_table: dict[int | None, tuple[int, int, int, int]] = {
        1_024: (4_096, 2_048, 1_024, 1_024),
        8_192: (8_192, 8_192, 4_096, 2_048),
        32_768: (13_107, 13_107, 6_553, 3_276),
        65_536: (26_214, 26_214, 13_107, 6_553),
        128_000: (51_200, 51_200, 25_600, 12_800),
        200_000: (80_000, 80_000, 40_000, 20_000),
        1_000_000: (262_144, 196_608, 98_304, 49_152),
        None: (65_536, 65_536, 65_536, 49_152),
    }
    for ctx_tokens, (b1, b2, b4, b8) in expected_table.items():
        assert resolve_single_tool_output_limit(ctx_tokens) == b1
        assert resolve_tool_output_limit(ctx_tokens, batch_size=1) == b1
        assert resolve_tool_output_limit(ctx_tokens, batch_size=2) == b2
        assert resolve_tool_output_limit(ctx_tokens, batch_size=4) == b4
        assert resolve_tool_output_limit(ctx_tokens, batch_size=8) == b8

    # Universal >= 1_024 floor invariant even for tiny contextTokens=1 and huge batch_size=1000
    assert resolve_single_tool_output_limit(1) == 1_024
    assert resolve_tool_output_limit(1, batch_size=1000) == 1_024

    # Custom Profile.context tuning (camelCase and snake_case)
    assert resolve_single_tool_output_limit(200_000, {"toolOutputContextRatio": 0.25}) == 200_000
    assert resolve_single_tool_output_limit(200_000, {"maxToolOutputBytes": 32_768}) == 32_768
    assert resolve_single_tool_output_limit(None, {"max_tool_output_bytes": 16_384}) == 16_384
    assert resolve_tool_output_limit(200_000, {"tool_output_context_ratio": 0.25}, batch_size=2) == 120_000


# ---------------------------------------------------------------------------
# 4. Pillar 1 Unit & Adversarial: arguments.py & anthropic_messages.py
# ---------------------------------------------------------------------------


def test_v0_15_0_arguments_offload_summarization_selection_and_anthropic_replay(tmp_path: Path) -> None:
    arts = tmp_path / "arts"

    # 4a. persist_raw_arguments offloads on serialized JSON bytes (closing 6x \u0000 bloat)
    null_20k = "\x00" * 20_000  # 20 KB UTF-8, ~120 KB JSON-escaped > 65_536
    offloaded = persist_raw_arguments(null_20k, arts)
    assert isinstance(offloaded, dict)
    assert offloaded["bytes"] > INLINE_ARGUMENT_BYTES
    assert (arts / f"{offloaded['artifactRef']}.json").is_file()

    small_inline = persist_raw_arguments('{"a":1}', arts)
    assert small_inline == '{"a":1}'

    # 4b. summarize_tool_arguments Case A: valid object > 256 KiB preserving scalar fields in code-point order
    ref_hex = "a" * 64
    big_obj = {
        "z_flag": True,
        "file_path": "/tmp/poc/poc.c",
        "line_count": 42,
        "nullable": None,
        "_totalBytes": 999,  # reserved summary key MUST NOT overwrite real metadata
        "content": "int main() {}\n" * 25_000,
        "nested": {"k": "v"},
    }
    raw_big = json.dumps(big_obj, separators=(",", ":"))
    sum_str = summarize_tool_arguments(raw_big, is_oversized=False, artifact_ref=ref_hex)
    assert serialized_inner_json_bytes(sum_str) <= ARG_SUMMARY_MAX_TOTAL_BYTES
    parsed = json.loads(sum_str)
    assert parsed["file_path"] == "/tmp/poc/poc.c"
    assert parsed["line_count"] == 42
    assert parsed["z_flag"] is True
    assert parsed["nullable"] is None
    assert parsed["_argumentsTruncated"] is True
    assert parsed["_totalBytes"] == len(raw_big.encode("utf-8"))
    assert parsed["_artifactRef"] == ref_hex
    assert parsed["_omittedFields"] == ["_totalBytes", "content", "nested"]
    # Scalar keys appear in Unicode code-point ascending order
    non_meta_keys = [k for k in parsed.keys() if not k.startswith("_")]
    assert non_meta_keys == sorted(non_meta_keys)

    # Oversized object omits _artifactRef and sets _argumentsOversized: True
    sum_ov = json.loads(summarize_tool_arguments(raw_big, is_oversized=True, artifact_ref=ref_hex))
    assert sum_ov["_argumentsOversized"] is True
    assert "_artifactRef" not in sum_ov

    # Many huge omitted keys -> _omittedFields <= 2048 B, <= 128 B/key, max 64, + _omittedFieldCount
    many_keys_obj = {f"key_{i:03d}_" + ("k" * 200): "v" * 1000 for i in range(80)}
    sum_many_str = summarize_tool_arguments(json.dumps(many_keys_obj, separators=(",", ":")))
    assert serialized_inner_json_bytes(sum_many_str) <= ARG_SUMMARY_MAX_TOTAL_BYTES
    sum_many = json.loads(sum_many_str)
    assert len(sum_many["_omittedFields"]) <= ARG_SUMMARY_MAX_OMITTED_NAMES
    assert all(serialized_inner_json_bytes(k) <= ARG_SUMMARY_MAX_OMITTED_KEY_BYTES for k in sum_many["_omittedFields"])
    omitted_ser = json.dumps(sum_many["_omittedFields"], ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    assert len(omitted_ser) <= ARG_SUMMARY_MAX_OMITTED_TOTAL_BYTES + 256
    assert sum_many["_omittedFieldCount"] == 80

    # Case B: valid non-object JSON
    sum_arr = json.loads(summarize_tool_arguments("[1,2,3]", artifact_ref=ref_hex))
    assert sum_arr["_nonObject"] is True and sum_arr["_argumentsTruncated"] is True and sum_arr["_artifactRef"] == ref_hex

    # > 2 MiB valid JSON -> uniform minimal summary (NEVER falsely _invalidJsonArguments!)
    huge_valid = '{"file_path":"/tmp/big","content":"' + ("A" * 2_200_000) + '"}'
    sum_2mb = json.loads(summarize_tool_arguments(huge_valid, is_oversized=True))
    assert sum_2mb == {"_argumentsOversized": True, "_totalBytes": len(huge_valid.encode("utf-8"))}
    assert "_invalidJsonArguments" not in sum_2mb

    # Case C: invalid JSON & non-finite JSON (NaN / Infinity / 1e999)
    for bad_raw in (
        '{"file_path":"/tmp/x","content":"unterminated' + ("🔥" * 500),
        '{"x": NaN}',
        '{"x": Infinity}',
        '{"x": -Infinity}',
        '{"x": 1e999}',
    ):
        inv_str = summarize_tool_arguments(bad_raw, is_oversized=False, artifact_ref=ref_hex)
        assert serialized_inner_json_bytes(inv_str) <= ARG_SUMMARY_MAX_TOTAL_BYTES
        inv = json.loads(inv_str)
        assert inv["_invalidJsonArguments"] is True
        assert serialized_inner_json_bytes(inv["_preview"]) <= 1_024

    # 4c. select_message_tool_arguments: Tier-1 -> Tier-2 fallback under extreme parallelism & small-first priority
    tiny_entry = {"rawArguments": '{"path":"a.c"}', "persistedRawArguments": '{"path":"a.c"}', "isOversized": False}
    big_entries = [
        {"rawArguments": json.dumps({"idx": i, "blob": "X" * 55_000}), "persistedRawArguments": {"artifactRef": f"{i:064x}", "bytes": 70_000}, "isOversized": False}
        for i in range(10)
    ]
    selected = select_message_tool_arguments([*big_entries, tiny_entry], fixed_commit_overhead=20_000)
    assert selected[-1] == '{"path":"a.c"}'  # tiny call preserved verbatim first!
    total_sel_ser = sum(serialized_inner_json_bytes(s) for s in selected)
    assert total_sel_ser <= BATCH_ADMIT_ROW_CAP_BYTES - 20_000
    for s in selected:
        json.loads(s)  # EVERY selected argument is 100% valid JSON!

    # Extreme forced parallelism triggers Tier-2 minimal fallback so row NEVER exceeds budget
    forced_many = [
        {
            "rawArguments": json.dumps({f"f{j}": f"v{j}" for j in range(100)} | {"big": "B" * 300_000}),
            "persistedRawArguments": {"artifactRef": f"{i:064x}", "bytes": 310_000},
            "isOversized": False,
        }
        for i in range(30)
    ]
    sel_t2 = select_message_tool_arguments(forced_many, fixed_commit_overhead=BATCH_ADMIT_ROW_CAP_BYTES - 10_000)
    assert all(len(s.encode("utf-8")) <= 160 for s in sel_t2)
    assert all(json.loads(s).get("_argumentsTruncated") is True for s in sel_t2)

    # 4d. anthropic_messages._parse_tool_use_input hardening
    assert _parse_tool_use_input("") == {}
    assert _parse_tool_use_input("   \n\t ") == {}
    assert _parse_tool_use_input(None) == {}
    assert _parse_tool_use_input('{"a":1,"b":"ok"}') == {"a": 1, "b": "ok"}
    assert _parse_tool_use_input("[1,2]") == {"_value": [1, 2]}
    assert _parse_tool_use_input("42") == {"_value": 42}
    assert _parse_tool_use_input("true") == {"_value": True}
    assert _parse_tool_use_input("null") == {"_value": None}

    legacy_cut = '{"file_path":"/tmp/poc/poc.c","content":"int main'
    assert _parse_tool_use_input(legacy_cut) == {"_raw": legacy_cut}

    huge_bad = '{"x":"' + ("你🔥" * 3000)
    raw_res = _parse_tool_use_input(huge_bad)
    assert list(raw_res.keys()) == ["_raw"]
    assert len(raw_res["_raw"].encode("utf-8")) <= 8_192
    assert huge_bad.startswith(raw_res["_raw"])

    # Non-finite numbers (string AND dict inputs) -> {"_raw": ...}, safe for json.dumps(..., allow_nan=False)
    for bad_in in (
        '{"x": NaN}',
        '{"x": Infinity}',
        '{"x": -Infinity}',
        '{"x": 1e999}',
        {"x": float("nan")},
        {"x": float("inf")},
        {"nested": [float("-inf")]},
    ):
        parsed_in = _parse_tool_use_input(bad_in)
        assert "_raw" in parsed_in
        dumped = json.dumps(parsed_in, ensure_ascii=False, allow_nan=False)
        assert dumped.encode("utf-8")

    # Lone UTF-16 surrogate in JSON string sanitized cleanly
    surrogate_in = _parse_tool_use_input('{"k":"ok\\ud800end"}')
    assert surrogate_in["k"] == "ok\ufffdend"
    json.dumps(surrogate_in, ensure_ascii=False, allow_nan=False).encode("utf-8")


# ---------------------------------------------------------------------------
# 5. Live aiohttp Multi-Protocol Replay (16 KiB + 200 KiB & Legacy 4096 Healing)
# ---------------------------------------------------------------------------


def test_v0_15_0_live_aiohttp_all_three_protocols_16k_200k_and_legacy_4096_healing(
    tmp_path: Path,
) -> None:
    aiohttp_web = pytest.importorskip("aiohttp.web")

    async def _run() -> None:
        content_16k = "// 16KB C PoC\n" + ("int x = 42;\n" * 1_400)
        arg_16k = json.dumps({"file_path": "/tmp/poc/poc_16k.c", "content": content_16k}, separators=(",", ":"))
        assert 16_000 < len(arg_16k.encode("utf-8")) < 32_000

        content_200k = "// 200KB C PoC\n" + ("char buf[64] = \"hello\\n\";\n" * 7_000)
        arg_200k = json.dumps({"file_path": "/tmp/poc/poc_200k.c", "content": content_200k}, separators=(",", ":"))
        assert 190_000 < len(arg_200k.encode("utf-8")) < 240_000

        captured: dict[str, list[dict[str, Any]]] = {"anthropic": [], "responses": [], "chat": []}

        async def _handle_anthropic(request: Any) -> Any:
            body = await request.json()
            captured["anthropic"].append(body)
            step = len(captured["anthropic"])
            resp = aiohttp_web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream"})
            await resp.prepare(request)
            if step == 1:
                frames = _anthropic_sse(tool_calls=[{"id": "toolu_16k", "name": "write_file", "arguments": arg_16k}])
            elif step == 2:
                frames = _anthropic_sse(tool_calls=[{"id": "toolu_200k", "name": "write_file", "arguments": arg_200k}])
            else:
                frames = _anthropic_sse(text="anth-all-replayed")
            for f in frames:
                await resp.write(f)
            await resp.write_eof()
            return resp

        async def _handle_responses(request: Any) -> Any:
            body = await request.json()
            captured["responses"].append(body)
            step = len(captured["responses"])
            resp = aiohttp_web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream"})
            await resp.prepare(request)
            if step == 1:
                frames = _responses_sse(tool_calls=[{"id": "fc_16k", "name": "write_file", "arguments": arg_16k}])
            elif step == 2:
                frames = _responses_sse(tool_calls=[{"id": "fc_200k", "name": "write_file", "arguments": arg_200k}])
            else:
                frames = _responses_sse(text="resp-all-replayed")
            for f in frames:
                await resp.write(f)
            await resp.write_eof()
            return resp

        async def _handle_chat(request: Any) -> Any:
            body = await request.json()
            captured["chat"].append(body)
            step = len(captured["chat"])
            resp = aiohttp_web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream"})
            await resp.prepare(request)
            if step == 1:
                frames = _chat_sse(tool_calls=[{"id": "cc_16k", "name": "write_file", "arguments": arg_16k}])
            elif step == 2:
                frames = _chat_sse(tool_calls=[{"id": "cc_200k", "name": "write_file", "arguments": arg_200k}])
            else:
                frames = _chat_sse(text="chat-all-replayed")
            for f in frames:
                await resp.write(f)
            await resp.write_eof()
            return resp

        app = aiohttp_web.Application(client_max_size=16 * 1024 * 1024)
        app.router.add_post("/v1/messages", _handle_anthropic)
        app.router.add_post("/v1/responses", _handle_responses)
        app.router.add_post("/v1/chat/completions", _handle_chat)
        runner = aiohttp_web.AppRunner(app)
        await runner.setup()
        site = aiohttp_web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
        base = f"http://127.0.0.1:{port}/v1"

        written: list[tuple[str, int]] = []

        def _exec_write(args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            written.append((args["file_path"], len(args["content"])))
            return {"ok": True, "path": args["file_path"], "bytes": len(args["content"])}

        write_tool = define_tool(
            name="write_file",
            description="Write source file",
            parameters={
                "type": "object",
                "required": ["file_path", "content"],
                "properties": {"file_path": {"type": "string"}, "content": {"type": "string"}},
            },
            execute=_exec_write,
        )
        providers = [
            _provider(
                pid="anth",
                ptype="anthropic-messages",
                base_url=base,
                models=[{"id": "claude200k", "contextTokens": 200_000, "maxOutputTokens": 65_536}],
            ),
            _provider(
                pid="oai",
                ptype="openai-responses",
                base_url=base,
                models=[{"id": "gpt200k", "contextTokens": 200_000, "maxOutputTokens": 65_536}],
            ),
            _provider(
                pid="chat",
                ptype="chat-completions",
                base_url=base,
                models=[{"id": "cc200k", "contextTokens": 200_000, "maxOutputTokens": 65_536}],
            ),
        ]
        profiles = [
            define_profile(id="p_anth", instructions="Anth", models={"default": "anth/claude200k"}, tools=["write_file"]),
            define_profile(id="p_oai", instructions="OAI", models={"default": "oai/gpt200k"}, tools=["write_file"]),
            define_profile(id="p_chat", instructions="Chat", models={"default": "chat/cc200k"}, tools=["write_file"]),
        ]

        proto = DefaultProtocol()
        srv = create_agent_server(
            data_dir=tmp_path / "live_srv",
            profiles=profiles,
            providers=providers,
            registered_tools=[write_tool],
            protocol=proto,
        )
        try:
            # 1) Anthropic Messages
            s_a = await srv.create_session(session_id="s-anth", profile_id="p_anth")
            await s_a.submit("write two files")
            await s_a.when_idle(timeout_s=10.0)
            assert s_a.turns("main")[-1]["output"] == "anth-all-replayed"
            # Step 3 outbound Anthropic wire request MUST replay BOTH 16 KiB & 200 KiB tool_use.input verbatim!
            req3_anth = captured["anthropic"][2]
            tool_uses = [
                blk
                for m in req3_anth["messages"]
                if m["role"] == "assistant"
                for blk in m["content"]
                if blk.get("type") == "tool_use"
            ]
            assert len(tool_uses) == 2
            assert tool_uses[0]["input"] == {"file_path": "/tmp/poc/poc_16k.c", "content": content_16k}
            assert tool_uses[1]["input"] == {"file_path": "/tmp/poc/poc_200k.c", "content": content_200k}
            # 200 KiB call offloaded call.rawArguments to disk while keeping msg.toolCalls[0].arguments verbatim!
            facts_a = s_a.tool_facts("main")
            assert "argumentsArtifactRef" not in facts_a[0]
            assert isinstance(facts_a[1].get("argumentsArtifactRef"), str)
            _assert_all_journal_rows_under_1mib(_session_paths(tmp_path / "live_srv", "s-anth").journal_path)
            await s_a.close()

            # 2) OpenAI Responses
            s_r = await srv.create_session(session_id="s-resp", profile_id="p_oai")
            await s_r.submit("write two files")
            await s_r.when_idle(timeout_s=10.0)
            assert s_r.turns("main")[-1]["output"] == "resp-all-replayed"
            req3_resp = captured["responses"][2]
            fn_calls = [it for it in req3_resp["input"] if it.get("type") == "function_call"]
            assert len(fn_calls) == 2
            assert fn_calls[0]["arguments"] == arg_16k
            assert fn_calls[1]["arguments"] == arg_200k
            _assert_all_journal_rows_under_1mib(_session_paths(tmp_path / "live_srv", "s-resp").journal_path)
            await s_r.close()

            # 3) Chat Completions
            s_c = await srv.create_session(session_id="s-chat", profile_id="p_chat")
            await s_c.submit("write two files")
            await s_c.when_idle(timeout_s=10.0)
            assert s_c.turns("main")[-1]["output"] == "chat-all-replayed"
            req3_chat = captured["chat"][2]
            cc_calls = [
                tc
                for m in req3_chat["messages"]
                if m.get("role") == "assistant" and m.get("tool_calls")
                for tc in m["tool_calls"]
            ]
            assert len(cc_calls) == 2
            assert cc_calls[0]["function"]["arguments"] == arg_16k
            assert cc_calls[1]["function"]["arguments"] == arg_200k
            _assert_all_journal_rows_under_1mib(_session_paths(tmp_path / "live_srv", "s-chat").journal_path)
            await s_c.close()

            # 4) Retroactive healing of legacy v0.14.0 4096-char truncated toolCalls[].arguments on Anthropic wire!
            s_leg = await srv.create_session(session_id="s-legacy-4096", profile_id="p_anth")
            legacy_broken_arg = ('{"file_path":"/tmp/poc/poc.c","content":"' + ("Z" * 5000))[:4096]
            conv_rec = s_leg.conversations.foreground().record()
            s_leg._journal.append([
                message_change("main", {"index": 0, "role": "user", "content": "old turn", "turnId": "t0", "requestId": "r0", "createdAt": conv_rec["createdAt"]}),
                message_change("main", {
                    "index": 1,
                    "role": "assistant",
                    "content": "",
                    "blocks": [],
                    "model": "anth/claude200k",
                    "toolCalls": [{"id": "old_u1", "callRef": "old_ref_1", "name": "write_file", "arguments": legacy_broken_arg}],
                    "turnId": "t0",
                    "requestId": "r0",
                    "createdAt": conv_rec["createdAt"],
                }),
                message_change("main", {
                    "index": 2,
                    "role": "tool",
                    "callId": "old_u1",
                    "callRef": "old_ref_1",
                    "name": "write_file",
                    "content": '{"ok":true}',
                    "isError": False,
                    "turnId": "t0",
                    "requestId": "r0",
                    "createdAt": conv_rec["createdAt"],
                }),
                message_change("main", {"index": 3, "role": "assistant", "content": "old done", "blocks": [{"type": "text", "text": "old done"}], "model": "anth/claude200k", "turnId": "t0", "requestId": "r0", "createdAt": conv_rec["createdAt"]}),
                conversation_change({**conv_rec, "messageCount": 4}),
            ])
            await s_leg.close()

            re_leg = await srv.open_session("s-legacy-4096")
            before_count = len(captured["anthropic"])
            await re_leg.submit("continue legacy session")
            await re_leg.when_idle(timeout_s=10.0)
            leg_wire = captured["anthropic"][before_count]
            old_tu = next(
                blk
                for m in leg_wire["messages"]
                if m["role"] == "assistant"
                for blk in m["content"]
                if blk.get("type") == "tool_use" and blk.get("id") == "old_u1"
            )
            assert old_tu["input"] == {"_raw": legacy_broken_arg}
            assert old_tu["input"] != {}
            await re_leg.close()
        finally:
            await srv.close()
            await proto.close()
            await runner.cleanup()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 6. Large & Adversarial Batches E2E (350 KiB, > 1 MiB, 10x55 KiB, \u0000)
# ---------------------------------------------------------------------------


def test_v0_15_0_large_and_adversarial_argument_batches_zero_413(tmp_path: Path) -> None:
    async def _run() -> None:
        executed_sizes: list[tuple[str, int]] = []

        def _exec_write(args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            executed_sizes.append((args["file_path"], len(args["content"])))
            return {"ok": True, "path": args["file_path"]}

        write_t = define_tool(
            name="write_file",
            description="Write file",
            parameters={
                "type": "object",
                "required": ["file_path", "content"],
                "properties": {"file_path": {"type": "string"}, "content": {"type": "string"}},
            },
            execute=_exec_write,
        )
        read_t = define_tool(
            name="read_file",
            description="Read file",
            parameters={"type": "object", "required": ["path"], "properties": {"path": {"type": "string"}}},
            execute=lambda args, _c: f"read:{args['path']}",
        )
        prof = define_profile(
            id="main",
            instructions="Main",
            models={"default": "prov/m200k"},
            tools=["write_file", "read_file"],
            tool_scheduling={"maxConcurrentTools": 16},
        )

        arg_350k = json.dumps({"file_path": "/tmp/big350k.txt", "content": "W" * 350_000}, separators=(",", ":"))
        arg_over_1m = json.dumps({"file_path": "/tmp/over1m.txt", "content": "O" * 1_150_000}, separators=(",", ":"))
        batch_10x55k = [
            {
                "id": f"b55_{i}",
                "name": "write_file",
                "arguments": json.dumps({"file_path": f"/tmp/b{i}.txt", "content": f"{i}" * 55_000}, separators=(",", ":")),
            }
            for i in range(10)
        ] + [{"id": "tiny_r", "name": "read_file", "arguments": '{"path":"/etc/hosts"}'}]
        batch_null_4x50k = [
            {
                "id": f"nul_{i}",
                "name": "write_file",
                "arguments": json.dumps({"file_path": f"/tmp/n{i}.bin", "content": "\x00" * 50_000}, separators=(",", ":")),
            }
            for i in range(4)
        ]

        steps = [
            {"stop": "tools", "toolCalls": [{"id": "c350", "name": "write_file", "arguments": arg_350k}]},
            {"stop": "tools", "toolCalls": [{"id": "c1m", "name": "write_file", "arguments": arg_over_1m}]},
            {"stop": "tools", "toolCalls": batch_10x55k},
            {"stop": "tools", "toolCalls": batch_null_4x50k},
            {"text": "all-batches-ok", "stop": "stop"},
        ]
        proto = ScriptProto(steps)
        srv = create_agent_server(
            data_dir=tmp_path / "adv_srv",
            profiles=[prof],
            providers=[_provider()],
            registered_tools=[write_t, read_t],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(session_id="s-adv", profile_id="main")
            await sess.submit("run large batches")
            await sess.when_idle(timeout_s=15.0)
            assert sess.turns("main")[-1]["output"] == "all-batches-ok"

            # Verify EVERY Journal row is strictly < 1 MiB
            jpath = _session_paths(tmp_path / "adv_srv", "s-adv").journal_path
            _assert_all_journal_rows_under_1mib(jpath)

            # Inspect persisted assistant messages: ALL toolCalls[].arguments are valid JSON!
            msgs = sess.messages("main")
            assistant_tool_msgs = [m for m in msgs if m["role"] == "assistant" and m.get("toolCalls")]
            assert len(assistant_tool_msgs) == 4

            # Step 1 (350 KiB): summarized valid JSON with file_path + _artifactRef, tool got full 350_000 chars
            s1_arg = json.loads(assistant_tool_msgs[0]["toolCalls"][0]["arguments"])
            assert s1_arg["file_path"] == "/tmp/big350k.txt"
            assert s1_arg["_argumentsTruncated"] is True
            assert s1_arg["_omittedFields"] == ["content"]
            assert isinstance(s1_arg["_artifactRef"], str)
            assert ("/tmp/big350k.txt", 350_000) in executed_sizes

            # Step 2 (> 1 MiB): oversized summary, NOT executed!
            s2_arg = json.loads(assistant_tool_msgs[1]["toolCalls"][0]["arguments"])
            assert s2_arg["file_path"] == "/tmp/over1m.txt"
            assert s2_arg["_argumentsOversized"] is True
            assert "_artifactRef" not in s2_arg
            assert not any(p == "/tmp/over1m.txt" for p, _ in executed_sizes)

            # Step 3 (10 x 55 KiB + tiny): tiny preserved verbatim, overflow summarized <= 8 KiB, all 10 executed!
            s3_tcs = assistant_tool_msgs[2]["toolCalls"]
            assert s3_tcs[-1]["arguments"] == '{"path":"/etc/hosts"}'
            for tc in s3_tcs:
                parsed_tc = json.loads(tc["arguments"])
                assert isinstance(parsed_tc, dict)
            for i in range(10):
                assert (f"/tmp/b{i}.txt", 55_000) in executed_sizes

            # Step 4 (4 x 50 KiB \u0000): serialized-byte offload kept Commit 1 << 1 MiB, all 4 executed!
            for tc in assistant_tool_msgs[3]["toolCalls"]:
                assert isinstance(json.loads(tc["arguments"]), dict)
            for i in range(4):
                assert (f"/tmp/n{i}.bin", 50_000) in executed_sizes

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 7. Pillar 2: All 4 Domain Projection Sites, to_model_parts, Parallel Batch, error_content
# ---------------------------------------------------------------------------


def test_v0_15_0_dynamic_output_limits_all_4_sites_multimodal_parallel_and_error_bound(
    tmp_path: Path,
) -> None:
    # 7a. error_content strictly bounded at ERROR_CONTENT_MAX_BYTES = 8_192 serialized inner bytes
    huge_err_msg = ('"\\boom\x00🔥' * 50_000)
    err_str = error_content("tool-error", huge_err_msg, extra={"huge": "E" * 20_000})
    assert serialized_inner_json_bytes(err_str) <= ERROR_CONTENT_MAX_BYTES
    parsed_err = json.loads(err_str)
    assert parsed_err["error"]["code"] == "tool-error"

    async def _run() -> None:
        png_b64 = base64.b64encode(_make_png(16, 16, min_bytes=0)).decode("ascii")
        text_20k = "SRC_20K_" + ("A" * 20_000)
        evil_200k = ("LOG_LINE_\"\\\n\x00🔥你" * 12_000)  # ~204 KiB UTF-8, heavy escaping!

        t_fg_20k = define_tool(
            name="fg_20k",
            description="20 KiB foreground output",
            parameters={"type": "object"},
            execute=lambda _a, _c: text_20k,
        )
        t_fg_200k = define_tool(
            name="fg_200k",
            description="200 KiB escape-heavy output",
            parameters={"type": "object"},
            execute=lambda _a, _c: evil_200k,
        )
        t_bg_fin = define_tool(
            name="bg_fin_20k",
            description="Background finishes inside foreground window with 20 KiB",
            parameters={"type": "object"},
            background={"foregroundTimeoutMs": 5_000, "maxLifetimeMs": 10_000},
            execute=lambda _a, _c: text_20k,
        )

        async def _svc_ready(_a: Any, ctx: Any) -> str:
            ctx["ready"](text_20k)
            await asyncio.sleep(30.0)
            return "never"

        t_bg_ready = define_tool(
            name="bg_ready_20k",
            description="Background service signals ready with 20 KiB",
            parameters={"type": "object"},
            background={"kind": "service", "foregroundTimeoutMs": 5_000, "maxLifetimeMs": 30_000},
            execute=_svc_ready,
        )
        t_mm = define_tool(
            name="mm_tool",
            description="Multimodal to_model_parts",
            parameters={"type": "object", "required": ["size"], "properties": {"size": {"type": "integer"}}},
            execute=lambda args, _c: args["size"],
            to_model_parts=lambda sz: [
                {"type": "text", "text": "MM_" + ("T" * int(sz))},
                {"type": "image", "mediaType": "image/png", "data": png_b64},
            ],
        )
        t_batch_100k = define_tool(
            name="batch_100k",
            description="100 KiB escape-heavy output for 8x parallel batch",
            parameters={"type": "object", "required": ["i"], "properties": {"i": {"type": "integer"}}},
            execute=lambda args, _c: f"B{args['i']}:" + ('"\x00\\x' * 25_000),
        )
        t_approved = define_tool(
            name="approved_20k",
            description="Approval-gated 20 KiB tool (site 4 recovery)",
            parameters={"type": "object"},
            approval_policy="always",
            execute=lambda _a, _c: text_20k,
        )

        prof_200k = define_profile(
            id="p200k",
            instructions="200K model",
            models={"default": "prov/m200k", "allowed": ["prov/m200k", "prov/m8k", "prov/m1m"]},
            tools=["fg_20k", "fg_200k", "bg_fin_20k", "bg_ready_20k", "mm_tool", "batch_100k", "approved_20k"],
            tool_scheduling={"maxConcurrentTools": 12},
            background={"maxTasks": 8, "allowDetach": True},
        )

        reconstructed_200k: list[str] = []
        state: dict[str, Any] = {"phase": 0, "p1_ref": None, "offset": 0}
        artifacts_before_ra: set[str] = set()
        artifacts_after_ra: set[str] = set()

        def _script(req: dict[str, Any], _idx: int) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            tool_msgs = [m for m in msgs if m["role"] == "tool"]
            ph = state["phase"]
            if ph == 0:
                # Verify read_artifact tool schema description reflects dynamic context-aware limit
                ra_schema = next(t for t in req["payload"]["tools"] if t["name"] == "read_artifact")
                assert "8192" not in ra_schema["description"]
                assert "context" in ra_schema["description"].lower()
                state["phase"] = 1
                # Sites 1, 2, 3: foreground 20 KiB, bg finished 20 KiB, bg ready 20 KiB (all 1-call batches or small enough -> inline!)
                return {"stop": "tools", "toolCalls": [{"id": "c_fg20", "name": "fg_20k", "arguments": "{}"}]}
            if ph == 1:
                assert tool_msgs[-1]["content"] == text_20k
                state["phase"] = 2
                return {"stop": "tools", "toolCalls": [{"id": "c_bgf20", "name": "bg_fin_20k", "arguments": "{}"}]}
            if ph == 2:
                assert tool_msgs[-1]["content"] == text_20k
                state["phase"] = 3
                return {"stop": "tools", "toolCalls": [{"id": "c_bgr20", "name": "bg_ready_20k", "arguments": "{}"}]}
            if ph == 3:
                assert tool_msgs[-1]["content"] == text_20k
                state["phase"] = 4
                # Multimodal to_model_parts on 200K (effective=80_000 -> halved parts limit=40_000):
                # 30 KiB fits inline; 50 KiB spills to p1. with content <= 40_000 & hint limit 80000!
                return {"stop": "tools", "toolCalls": [{"id": "c_mm30", "name": "mm_tool", "arguments": '{"size":30000}'}]}
            if ph == 4:
                assert tool_msgs[-1]["content"] == "MM_" + ("T" * 30_000)
                state["phase"] = 5
                return {"stop": "tools", "toolCalls": [{"id": "c_mm50", "name": "mm_tool", "arguments": '{"size":50000}'}]}
            if ph == 5:
                raw_mm50 = tool_msgs[-1]["content"]
                assert serialized_inner_json_bytes(raw_mm50) <= 40_000
                p_mm50 = json.loads(raw_mm50)
                assert p_mm50["truncated"] is True and '"limit":80000' in p_mm50["hint"]
                assert any(p.get("type") == "image" for p in tool_msgs[-1].get("parts") or ())
                state["phase"] = 6
                return {"stop": "tools", "toolCalls": [{"id": "c_fg200", "name": "fg_200k", "arguments": "{}"}]}
            if ph == 6:
                raw_200 = tool_msgs[-1]["content"]
                assert serialized_inner_json_bytes(raw_200) <= 80_000
                p200 = json.loads(raw_200)
                assert p200["truncated"] is True
                assert '"limit":80000' in p200["hint"]
                reconstructed_200k.append(p200["preview"])
                state["p1_ref"] = p200["artifactRef"]
                state["offset"] = p200["nextOffset"]
                state["phase"] = 7
                artifacts_before_ra.update(
                    p.name for p in _session_paths(tmp_path / "p2_srv", "s-p2").artifacts_dir.iterdir()
                )
                # Explicit limit=500_000 safely clamps to 80_000!
                return {
                    "stop": "tools",
                    "toolCalls": [{
                        "id": "ra_clamp",
                        "name": "read_artifact",
                        "arguments": json.dumps({"artifactRef": state["p1_ref"], "offset": state["offset"], "limit": 500_000}),
                    }],
                }
            if ph == 7:
                raw_pg = tool_msgs[-1]["content"]
                assert serialized_inner_json_bytes(raw_pg) <= 80_000
                pg = json.loads(raw_pg)
                reconstructed_200k.append(pg["text"])
                if not pg["done"]:
                    # Omit limit to exercise dynamic default limit = 80_000!
                    return {
                        "stop": "tools",
                        "toolCalls": [{
                            "id": f"ra_def_{len(tool_msgs)}",
                            "name": "read_artifact",
                            "arguments": json.dumps({"artifactRef": state["p1_ref"], "offset": pg["nextOffset"]}),
                        }],
                    }
                artifacts_after_ra.update(
                    p.name for p in _session_paths(tmp_path / "p2_srv", "s-p2").artifacts_dir.iterdir()
                )
                state["phase"] = 8
                return {"text": "p2-sites-123-ok", "stop": "stop"}
            if ph == 8:
                state["phase"] = 9
                # 8x parallel 100 KiB escape-heavy outputs on 200K -> perCallShare = 20_000 B!
                return {
                    "stop": "tools",
                    "toolCalls": [
                        {"id": f"par_{i}", "name": "batch_100k", "arguments": json.dumps({"i": i})}
                        for i in range(8)
                    ],
                }
            if ph == 9:
                recent_8 = tool_msgs[-8:]
                for tm in recent_8:
                    assert serialized_inner_json_bytes(tm["content"]) <= 20_000
                    assert json.loads(tm["content"])["truncated"] is True
                state["phase"] = 10
                return {"text": "p2-parallel-8x-ok", "stop": "stop"}
            return {"text": "done", "stop": "stop"}

        srv = create_agent_server(
            data_dir=tmp_path / "p2_srv",
            profiles=[prof_200k],
            providers=[_provider()],
            registered_tools=[t_fg_20k, t_fg_200k, t_bg_fin, t_bg_ready, t_mm, t_batch_100k, t_approved],
            protocol=ScriptProto(_script),
        )
        try:
            sess = await srv.create_session(session_id="s-p2", profile_id="p200k")
            await sess.submit("run pillar 2 checks")
            await sess.when_idle(timeout_s=15.0)
            assert sess.turns("main")[-1]["output"] == "p2-sites-123-ok"
            # Run 8x parallel 100 KiB batch in a fresh conversation on the same 200K profile
            # so combined history stays within prov/m200k's 200K window under v0.18.0 pre-send cap.
            c_par = await sess.conversations.create(profile_id="p200k", conversation_id="par8")
            await c_par.submit("run 8x parallel batch")
            await sess.when_idle(timeout_s=15.0)
            assert sess.turns("par8")[-1]["output"] == "p2-parallel-8x-ok"
            assert "".join(reconstructed_200k) == evil_200k
            # read_artifact created ZERO secondary artifact files!
            assert artifacts_after_ra == artifacts_before_ra
            # Verify no new call:<ref> wrote schedule.content or schedule.parts
            for key in list(sess._journal.records):
                if key.startswith("call:"):
                    cval = sess._journal.records.get(key)
                    if isinstance(cval, dict) and isinstance(cval.get("schedule"), dict):
                        assert "content" not in cval["schedule"]
                        assert "parts" not in cval["schedule"]
            _assert_all_journal_rows_under_1mib(_session_paths(tmp_path / "p2_srv", "s-p2").journal_path)
            await sess.close()
        finally:
            await srv.close()

        # Site 4: Recovered pending tool_approval uses active model's dynamic 80_000 limit (20 KiB inline!)
        hitl_created = asyncio.Event()

        def _site4_script(req: dict[str, Any], _idx: int) -> dict[str, Any]:
            tmsgs = [m for m in req["payload"]["messages"] if m["role"] == "tool"]
            if not tmsgs:
                return {"stop": "tools", "toolCalls": [{"id": "app1", "name": "approved_20k", "arguments": "{}"}]}
            assert tmsgs[-1]["content"] == text_20k
            return {"text": "recovered-site4-inline-ok", "stop": "stop"}

        srv4a = create_agent_server(
            data_dir=tmp_path / "p2_site4",
            profiles=[prof_200k],
            providers=[_provider()],
            registered_tools=[t_fg_20k, t_fg_200k, t_bg_fin, t_bg_ready, t_mm, t_batch_100k, t_approved],
            protocol=ScriptProto(_site4_script),
            on_interaction=lambda _rec: hitl_created.set(),
        )
        try:
            s4 = await srv4a.create_session(session_id="s-site4", profile_id="p200k")
            await s4.submit("need approval")
            await asyncio.wait_for(hitl_created.wait(), timeout=5.0)
            # Simulate abrupt process exit (close journal/lock without cancelling interaction)
            for drv in list(s4.drivers.values()):
                if drv._turn_task is not None and not drv._turn_task.done():
                    drv._turn_task.cancel()
                    try:
                        await drv._turn_task
                    except (asyncio.CancelledError, Exception):
                        pass
            s4.interactions.close()
            s4._journal.close()
            s4._closed = True
            srv4a._open_sessions.pop("s-site4", None)
            srv4a._open_by_identity.clear()
        finally:
            await srv4a.close()

        srv4b = create_agent_server(
            data_dir=tmp_path / "p2_site4",
            profiles=[prof_200k],
            providers=[_provider()],
            registered_tools=[t_fg_20k, t_fg_200k, t_bg_fin, t_bg_ready, t_mm, t_batch_100k, t_approved],
            protocol=ScriptProto(_site4_script),
        )
        try:
            s4r = await srv4b.open_session("s-site4")
            rec_res = await s4r.recover()
            assert len(rec_res["resumedInteractions"]) == 1
            await s4r.interactions.resolve(rec_res["resumedInteractions"][0], {"approved": True})
            await s4r.when_idle(timeout_s=10.0)
            assert s4r.turns("main")[-1]["output"] == "recovered-site4-inline-ok"
            # Approved tool's 20 KiB output was persisted inline without p1. continuation!
            app_fact = next(f for f in s4r.tool_facts("main") if f["name"] == "approved_20k")
            assert "continuation" not in app_fact
            await s4r.close()
        finally:
            await srv4b.close()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 8. Pillar 2 Built-ins: load_skill (32K vs 200K) & recall_context Overflow
# ---------------------------------------------------------------------------


def test_v0_15_0_load_skill_32k_vs_200k_and_recall_context_large_verbatim_overflow(
    tmp_path: Path,
) -> None:
    async def _run() -> None:
        body_20k = "SK20K_" + ("A" * 20_000)
        body_48k = "SK48K_" + ("你B" * 12_000)  # ~48 KiB UTF-8
        body_120k = "SK120K_" + ("🔥C" * 24_000)  # ~120 KiB UTF-8
        skills = [
            {"id": "sk/s20k", "description": "20k skill", "body": body_20k},
            {"id": "sk/s48k", "description": "48k skill", "body": body_48k},
            {"id": "sk/s120k", "description": "120k skill", "body": body_120k},
        ]
        p32k = define_profile(
            id="p32k",
            instructions="32K profile",
            models={"default": "prov/m32k"},
            tool_scheduling={"maxConcurrentTools": 4},
            knowledge={"allowedSkills": ["sk/*"], "disclosure": "search_only"},
            limits={"maxTurnSteps": 20},
        )
        p200k = define_profile(
            id="p200k",
            instructions="200K profile",
            models={"default": "prov/m200k"},
            tool_scheduling={"maxConcurrentTools": 4},
            knowledge={"allowedSkills": ["sk/*"], "disclosure": "search_only"},
            limits={"maxTurnSteps": 20},
        )

        # 8a. 32K model (effectiveLimit = 13_107, skillInlineLimit = 32_768): 20K inline, 48K spills <= 13_107
        recon_32k: list[str] = []
        st32: dict[str, Any] = {"step": 0, "ref": None}

        def _script_32k(req: dict[str, Any], _idx: int) -> dict[str, Any]:
            tmsgs = [m for m in req["payload"]["messages"] if m["role"] == "tool"]
            if st32["step"] == 0:
                st32["step"] = 1
                return {"stop": "tools", "toolCalls": [{"id": "l20", "name": "load_skill", "arguments": '{"id":"sk/s20k"}'}]}
            if st32["step"] == 1:
                p20 = json.loads(tmsgs[-1]["content"])
                assert "truncated" not in p20 and p20["content"] == body_20k
                st32["step"] = 2
                return {"stop": "tools", "toolCalls": [{"id": "l48", "name": "load_skill", "arguments": '{"id":"sk/s48k"}'}]}
            if st32["step"] == 2:
                raw48 = tmsgs[-1]["content"]
                assert serialized_inner_json_bytes(raw48) <= 13_107
                p48 = json.loads(raw48)
                assert p48["truncated"] is True and '"limit":13107' in p48["hint"]
                recon_32k.append(p48["preview"])
                st32["ref"] = p48["artifactRef"]
                st32["step"] = 3
                return {"stop": "tools", "toolCalls": [{"id": "r1", "name": "read_artifact", "arguments": json.dumps({"artifactRef": st32["ref"], "offset": p48["nextOffset"]})}]}
            raw_pg = tmsgs[-1]["content"]
            assert serialized_inner_json_bytes(raw_pg) <= 13_107
            pg = json.loads(raw_pg)
            recon_32k.append(pg["text"])
            if not pg["done"]:
                return {"stop": "tools", "toolCalls": [{"id": f"r{len(tmsgs)}", "name": "read_artifact", "arguments": json.dumps({"artifactRef": st32["ref"], "offset": pg["nextOffset"]})}]}
            return {"text": "sk32-ok", "stop": "stop"}

        proto32 = ScriptProto(_script_32k)
        srv32 = create_agent_server(
            data_dir=tmp_path / "sk32",
            profiles=[p32k],
            providers=[_provider()],
            skills=skills,
            protocol=proto32,
        )
        try:
            s32 = await srv32.create_session(session_id="s-sk32", profile_id="p32k")
            await s32.submit("test 32k skills")
            await s32.when_idle(timeout_s=10.0)
            assert s32.turns("main")[-1]["output"] == "sk32-ok"
            assert "".join(recon_32k) == body_48k
            # System prompt stayed byte-for-byte constant across ALL steps (KV Cache 0% invalidation!)
            sys0 = proto32.requests[0]["payload"]["messages"][0]["content"]
            assert all(r["payload"]["messages"][0]["content"] == sys0 for r in proto32.requests)
            assert s32.conversations.foreground().record()["activeBinding"]["loadedSkills"] == []
            await s32.close()
        finally:
            await srv32.close()

        # 8b. 200K model (effectiveLimit = 80_000, skillInlineLimit = 80_000): 48K inline, 120K spills <= 80_000
        recon_200k: list[str] = []
        st200: dict[str, Any] = {"step": 0, "ref": None}

        def _script_200k(req: dict[str, Any], _idx: int) -> dict[str, Any]:
            tmsgs = [m for m in req["payload"]["messages"] if m["role"] == "tool"]
            if st200["step"] == 0:
                st200["step"] = 1
                return {"stop": "tools", "toolCalls": [{"id": "l48", "name": "load_skill", "arguments": '{"id":"sk/s48k"}'}]}
            if st200["step"] == 1:
                p48 = json.loads(tmsgs[-1]["content"])
                assert "truncated" not in p48 and p48["content"] == body_48k
                st200["step"] = 2
                return {"stop": "tools", "toolCalls": [{"id": "l120", "name": "load_skill", "arguments": '{"id":"sk/s120k"}'}]}
            if st200["step"] == 2:
                raw120 = tmsgs[-1]["content"]
                assert serialized_inner_json_bytes(raw120) <= 80_000
                p120 = json.loads(raw120)
                assert p120["truncated"] is True and '"limit":80000' in p120["hint"]
                recon_200k.append(p120["preview"])
                st200["ref"] = p120["artifactRef"]
                st200["step"] = 3
                return {"stop": "tools", "toolCalls": [{"id": "r1", "name": "read_artifact", "arguments": json.dumps({"artifactRef": st200["ref"], "offset": p120["nextOffset"]})}]}
            raw_pg = tmsgs[-1]["content"]
            assert serialized_inner_json_bytes(raw_pg) <= 80_000
            pg = json.loads(raw_pg)
            recon_200k.append(pg["text"])
            if not pg["done"]:
                return {"stop": "tools", "toolCalls": [{"id": f"r{len(tmsgs)}", "name": "read_artifact", "arguments": json.dumps({"artifactRef": st200["ref"], "offset": pg["nextOffset"]})}]}
            return {"text": "sk200-ok", "stop": "stop"}

        proto200 = ScriptProto(_script_200k)
        srv200 = create_agent_server(
            data_dir=tmp_path / "sk200",
            profiles=[p200k],
            providers=[_provider()],
            skills=skills,
            protocol=proto200,
        )
        try:
            s200 = await srv200.create_session(session_id="s-sk200", profile_id="p200k")
            await s200.submit("test 200k skills")
            await s200.when_idle(timeout_s=10.0)
            assert s200.turns("main")[-1]["output"] == "sk200-ok"
            assert "".join(recon_200k) == body_120k
            sys0 = proto200.requests[0]["payload"]["messages"][0]["content"]
            assert all(r["payload"]["messages"][0]["content"] == sys0 for r in proto200.requests)
            await s200.close()
        finally:
            await srv200.close()

        # 8c. recall_context large verbatim overflow: store_evidence + p1. + exact-schema preview + reconstruction!
        p_rec = define_profile(
            id="prec",
            instructions="Recall test",
            models={"default": "prov/m32k"},  # 32K -> effectiveLimit = 13_107 B
            context={"compaction": {"backgroundTriggerRatio": 0.75, "blockingLimitRatio": 0.95}},
            limits={"maxTurnSteps": 20},
        )
        recall_chunks: list[str] = []
        rec_state: dict[str, Any] = {"step": 0, "ref": None}
        big_user_hist_1 = "HIST_MSG_1_" + ("H" * 16_000)
        big_asst_hist_1 = "ASST_MSG_1_" + ("A" * 16_000)

        def _recall_script(req: dict[str, Any], _idx: int) -> dict[str, Any]:
            # Compaction sideband request carries structured JSON responseFormat
            msgs = req["payload"]["messages"]
            if isinstance(req["payload"].get("responseFormat"), dict):
                return {
                    "text": json.dumps({
                        "spans": [
                            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Archived big turn 0", "preservedRefs": None},
                            {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": None, "preservedRefs": None},
                        ]
                    }),
                    "stop": "stop",
                }
            tmsgs = [m for m in msgs if m["role"] == "tool"]
            if rec_state["step"] == 0:
                rec_state["step"] = 1
                return {"text": big_asst_hist_1, "stop": "stop"}
            if rec_state["step"] == 1:
                rec_state["step"] = 2
                return {"text": "turn2-keep", "stop": "stop"}
            if rec_state["step"] == 2:
                rec_state["step"] = 3
                return {
                    "stop": "tools",
                    "toolCalls": [{"id": "rc1", "name": "recall_context", "arguments": '{"startUnitId":"u_1","endUnitId":"u_2"}'}],
                }
            if rec_state["step"] == 3:
                raw_rc = tmsgs[-1]["content"]
                assert serialized_inner_json_bytes(raw_rc) <= 13_107
                parsed_rc = json.loads(raw_rc)
                assert set(parsed_rc.keys()) == {
                    "mode",
                    "startUnitId",
                    "endUnitId",
                    "startMsgIndex",
                    "endMsgIndex",
                    "truncated",
                    "artifactRef",
                    "totalBytes",
                    "nextOffset",
                    "preview",
                    "hint",
                }
                assert parsed_rc["mode"] == "verbatim"
                assert parsed_rc["truncated"] is True
                assert parsed_rc["artifactRef"].startswith("p1.")
                assert '"limit":13107' in parsed_rc["hint"]
                recall_chunks.append(parsed_rc["preview"])
                rec_state["ref"] = parsed_rc["artifactRef"]
                rec_state["step"] = 4
                return {
                    "stop": "tools",
                    "toolCalls": [{"id": "ra_rc_1", "name": "read_artifact", "arguments": json.dumps({"artifactRef": rec_state["ref"], "offset": parsed_rc["nextOffset"]})}],
                }
            raw_pg = tmsgs[-1]["content"]
            assert serialized_inner_json_bytes(raw_pg) <= 13_107
            pg = json.loads(raw_pg)
            recall_chunks.append(pg["text"])
            if not pg["done"]:
                return {
                    "stop": "tools",
                    "toolCalls": [{"id": f"ra_rc_{len(tmsgs)}", "name": "read_artifact", "arguments": json.dumps({"artifactRef": rec_state["ref"], "offset": pg["nextOffset"]})}],
                }
            return {"text": "recalled-all", "stop": "stop"}

        srv_rec = create_agent_server(
            data_dir=tmp_path / "recall_srv",
            profiles=[p_rec],
            providers=[_provider()],
            protocol=ScriptProto(_recall_script),
        )
        try:
            srec = await srv_rec.create_session(session_id="s-rec", profile_id="prec")
            await srec.submit(big_user_hist_1)
            await srec.when_idle(timeout_s=5.0)
            await srec.submit("keep this recent turn")
            await srec.when_idle(timeout_s=5.0)
            await srec.conversations.foreground().compact()
            await srec.submit("now recall archived u_0")
            await srec.when_idle(timeout_s=10.0)
            assert srec.turns("main")[-1]["output"] == "recalled-all"

            # Verify full JSON reconstructed byte-for-byte AND evidence offloaded via store_evidence!
            reconstructed_recall = json.loads("".join(recall_chunks))
            assert reconstructed_recall["mode"] == "verbatim"
            assert reconstructed_recall["messages"][0]["content"] == big_user_hist_1
            assert reconstructed_recall["messages"][1]["content"] == big_asst_hist_1
            rc_fact = next(f for f in srec.tool_facts("main") if f["name"] == "recall_context")
            assert isinstance(rc_fact.get("continuation"), dict)
            rc_call_rec = srec._journal.records.get(f"call:{rc_fact['callRef']}")
            assert isinstance(rc_call_rec["evidence"].get("artifactRef"), str)
            assert "value" not in rc_call_rec["evidence"]
            _assert_all_journal_rows_under_1mib(_session_paths(tmp_path / "recall_srv", "s-rec").journal_path)
            await srec.close()
        finally:
            await srv_rec.close()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 9. Pillar 2 Storage/Scheduling Guardrails: Late Scheduling 768 KiB Cap,
#    ACK Chunking, & Crash-Recovery Double-Delivery Guard
# ---------------------------------------------------------------------------


def test_v0_15_0_scheduling_row_budget_ack_chunking_and_recovery_delivered_guard(
    tmp_path: Path,
) -> None:
    # 9a. Legacy vs new schedule readers + 768 KiB entire-row budget + single-item forward progress
    fake_records: dict[str, Any] = {}
    png_ref = "b" * 64
    for i in range(5):
        cref = f"c_late_{i}"
        # Each receipt is ~140 KiB of quote-heavy text + an image part (so t_msg.parts doubles text!)
        # Together with call_updates (~140 KiB each), 5 items would be > 1.5 MiB if materialized together!
        heavy_content = f"ITEM_{i}:" + ('"\\' * 70_000)
        rec: dict[str, Any] = {
            "callRef": cref,
            "callId": f"cid_{i}",
            "conversationId": "main",
            "turnId": "t1",
            "name": "big_tool",
            "status": "succeeded",
            "receiptContent": heavy_content,
            "receiptParts": [
                {"type": "text", "text": heavy_content},
                {"type": "image", "mediaType": "image/png", "artifactRef": png_ref, "bytes": 10_000},
            ],
            "receiptIsError": False,
            "schedule": {"batchRef": "r1", "callId": f"cid_{i}", "ack": "running", "terminalOrder": i + 1},
        }
        fake_records[f"call:{cref}"] = rec

    # Running call MUST NOT expose receiptContent via scheduling projection
    fake_records["call:c_still_running"] = {
        "callRef": "c_still_running",
        "callId": "cid_run",
        "conversationId": "main",
        "turnId": "t1",
        "name": "slow_tool",
        "status": "running",
        "dispatchStarted": True,
        "receiptContent": "SHOULD_NOT_LEAK",
        "schedule": {"batchRef": "r1", "callId": "cid_run", "ack": "running"},
    }

    # Materialize batch 1: bounded <= 768 KiB, strictly < 5 items, exact sync with build_scheduling_delivery_messages!
    call_upds_1, msgs_1, next_idx = materialize_late_scheduling_results(
        fake_records,
        conversation_id="main",
        turn_id="t1",
        request_id="req1",
        next_msg_index=10,
    )
    proj_msgs_1 = build_scheduling_delivery_messages(
        records=fake_records,
        conversation_id="main",
        turn_id="t1",
    )
    assert len(call_upds_1) >= 1 and len(call_upds_1) < 5
    assert len(msgs_1) == 1 and msgs_1[0]["role"] == "event" and msgs_1[0]["event"] == "tool_scheduling_results"
    assert len(proj_msgs_1) == 1 and proj_msgs_1[0]["role"] == "event" and proj_msgs_1[0]["event"] == "tool_scheduling_results"
    mat_settled = json.loads(msgs_1[0]["content"])["settled"]
    proj_payload = json.loads(proj_msgs_1[0]["content"])
    assert [it["callRef"] for it in mat_settled] == [it["callRef"] for it in proj_payload["settled"]]
    assert [it["callRef"] for it in proj_payload["active"]] == ["c_still_running"]

    row_changes_1 = [*call_upds_1, message_change("main", msgs_1[0])]
    row_1_bytes = len(json.dumps({"version": 1, "seq": 1, "changes": row_changes_1}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) + 1
    assert row_1_bytes <= LATE_SCHEDULING_ROW_CAP_BYTES or len(call_upds_1) == 1

    # Apply updates & verify ALL 5 items drain cleanly across subsequent boundaries with zero loss!
    delivered_order: list[str] = []
    cur_idx = 10
    while True:
        upds, msgs_out, cur_idx = materialize_late_scheduling_results(
            fake_records,
            conversation_id="main",
            turn_id="t1",
            request_id="req1",
            next_msg_index=cur_idx,
        )
        if not upds:
            break
        for ch in upds:
            fake_records[ch["id"]] = ch["value"]
            assert ch["value"]["schedule"]["delivered"] is True
            assert "content" not in ch["value"]["schedule"]
            assert "parts" not in ch["value"]["schedule"]
        for it in json.loads(msgs_out[0]["content"])["settled"]:
            delivered_order.append(it["callRef"])
    assert delivered_order == [f"c_late_{i}" for i in range(5)]

    # Single-item forward progress even when item #1 alone > max_row_bytes (small cap)
    single_rec = {
        "call:c_huge": {
            "callRef": "c_huge",
            "callId": "cid_h",
            "conversationId": "main",
            "turnId": "t2",
            "name": "big_tool",
            "status": "succeeded",
            "receiptContent": "H" * 10_000,
            "schedule": {"batchRef": "r2", "callId": "cid_h", "ack": "running", "terminalOrder": 1},
        }
    }
    upds_sp, msgs_sp, _ = materialize_late_scheduling_results(
        single_rec,
        conversation_id="main",
        turn_id="t2",
        request_id="r2",
        next_msg_index=0,
        max_row_bytes=1_024,
    )
    assert len(upds_sp) == 1 and len(msgs_sp) == 1 and msgs_sp[0]["role"] == "event"

    # 9b. commit_batch_receipts ACK chunking safety (> 768 KiB combined -> <= 512 KiB ACK chunks + receipts < 1 MiB)
    async def _run_ack_chunking_and_recovery_guard() -> None:
        j_ack = Journal(tmp_path / "ack_chunk" / "journal.jsonl")
        conv_init = {"conversationId": "main", "messageCount": 0, "updatedAt": "2026-01-01T00:00:00.000Z"}
        init_changes: list[dict[str, Any]] = [conversation_change(conv_init)]
        batch_entries: list[dict[str, Any]] = []
        batch_terminal: dict[str, dict[str, Any]] = {}

        # 2 finished receipts (~160 KiB each = 320 KiB) + 10 running ACK calls (~60 KiB inline rawArguments each = 600 KiB)
        # Combined > 920 KiB (> 768 KiB cap!), MUST chunk ACKs so ZERO 413!
        for i in range(2):
            cref = f"fin_{i}"
            batch_entries.append({"callRef": cref, "callId": f"id_f_{i}", "name": "fast_t"})
            batch_terminal[cref] = {"content": "F" * 160_000, "isError": False}
        for i in range(10):
            cref = f"run_{i}"
            batch_entries.append({"callRef": cref, "callId": f"id_r_{i}", "name": "slow_t"})
            j_ack.append([
                call_change({
                    "callRef": cref,
                    "callId": f"id_r_{i}",
                    "conversationId": "main",
                    "name": "slow_t",
                    "rawArguments": '{"x":"' + ("R" * 58_000) + '"}',
                    "status": "running",
                    "dispatchStarted": True,
                    "turnId": "t_ack",
                    "requestId": "req_ack",
                    "schedule": {"batchRef": "b_ack", "callId": f"id_r_{i}"},
                })
            ])
        j_ack.append(init_changes)

        class _FakeHost:
            def __init__(self, journal: Journal) -> None:
                self._journal = journal
                self.commit_count = 0

            def get_conversation(self, cid: str) -> dict[str, Any] | None:
                return self._journal.records.get(f"conversation:{cid}")

            def commit_changes(self, ch: list[dict[str, Any]]) -> None:
                self.commit_count += 1
                self._journal.append(ch)

            async def run_with_commit_lock(self, fn: Any) -> Any:
                return fn()

        class _FakeDriver:
            def __init__(self, host: _FakeHost) -> None:
                self.host = host
                self.cid = "main"

        fhost = _FakeHost(j_ack)
        fdrv = _FakeDriver(fhost)
        await commit_batch_receipts(fdrv, "t_ack", "req_ack", batch_entries, batch_terminal, True)
        # Must have split into >= 2 commits (ACK chunks + receipt commit), every row < 1 MiB!
        assert fhost.commit_count >= 2
        _assert_all_journal_rows_under_1mib(tmp_path / "ack_chunk" / "journal.jsonl")
        for i in range(10):
            assert j_ack.records.get(f"call:run_{i}")["schedule"]["ack"] == "running"
        j_ack.close()

        # 9c. Crash-recovery double-delivery guard:
        # Simulate SIGKILL between ACK chunk commit and PairReceipts while sibling A has active HITL approval!
        hitl_ready = asyncio.Event()
        sib_b_started = asyncio.Event()
        sib_b_release = asyncio.Event()

        t_hitl = define_tool(
            name="gated_a",
            description="Approval-gated sibling A",
            parameters={"type": "object"},
            approval_policy="always",
            execute=lambda _a, _c: "A_OK",
        )

        async def _exec_b(_a: Any, _c: Any) -> str:
            sib_b_started.set()
            await sib_b_release.wait()
            return "B_OK"

        t_sib_b = define_tool(
            name="slow_b",
            description="Sibling B",
            parameters={"type": "object"},
            execute=_exec_b,
        )
        p_sched = define_profile(
            id="psched",
            instructions="Scheduling recovery test",
            models={"default": "prov/m200k"},
            tools=["gated_a", "slow_b"],
            tool_scheduling={"maxConcurrentTools": 4},
        )

        step2_seen_msgs: list[dict[str, Any]] = []

        def _rec_guard_script(req: dict[str, Any], _idx: int) -> dict[str, Any]:
            tmsgs = [m for m in req["payload"]["messages"] if m["role"] == "tool"]
            if not tmsgs:
                return {
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "ca", "name": "gated_a", "arguments": "{}"},
                        {"id": "cb", "name": "slow_b", "arguments": "{}"},
                    ],
                }
            step2_seen_msgs.extend(req["payload"]["messages"])
            return {"text": "no-double-delivery", "stop": "stop"}

        srv_g1 = create_agent_server(
            data_dir=tmp_path / "rec_guard",
            profiles=[p_sched],
            providers=[_provider()],
            registered_tools=[t_hitl, t_sib_b],
            protocol=ScriptProto(_rec_guard_script),
            on_interaction=lambda _r: hitl_ready.set(),
        )
        try:
            sg1 = await srv_g1.create_session(session_id="s-guard", profile_id="psched")
            await sg1.submit("run gated_a and slow_b")
            await asyncio.wait_for(hitl_ready.wait(), timeout=5.0)
            await asyncio.wait_for(sib_b_started.wait(), timeout=5.0)

            # Simulate an ACK chunk having already committed schedule.ack="running" on sibling B right before SIGKILL!
            b_call_key = next(
                k for k in list(sg1._journal.records)
                if k.startswith("call:") and isinstance(sg1._journal.records.get(k), dict) and sg1._journal.records.get(k).get("name") == "slow_b"
            )
            b_rec = dict(sg1._journal.records.get(b_call_key))
            b_rec["schedule"] = {**(b_rec.get("schedule") or {}), "ack": "running"}
            sg1._journal.append([call_change(b_rec)])

            # Simulate abrupt SIGKILL (no graceful cancel)
            for drv in list(sg1.drivers.values()):
                if drv._turn_task is not None and not drv._turn_task.done():
                    drv._turn_task.cancel()
                    try:
                        await drv._turn_task
                    except (asyncio.CancelledError, Exception):
                        pass
            sib_b_release.set()
            sg1.interactions.close()
            sg1._journal.close()
            sg1._closed = True
            srv_g1._open_sessions.pop("s-guard", None)
            srv_g1._open_by_identity.clear()
        finally:
            await srv_g1.close()

        srv_g2 = create_agent_server(
            data_dir=tmp_path / "rec_guard",
            profiles=[p_sched],
            providers=[_provider()],
            registered_tools=[t_hitl, t_sib_b],
            protocol=ScriptProto(_rec_guard_script),
        )
        try:
            sg2 = await srv_g2.open_session("s-guard")
            rec_out = await sg2.recover()
            assert len(rec_out["resumedInteractions"]) == 1
            await sg2.interactions.resolve(rec_out["resumedInteractions"][0], {"approved": True})
            await sg2.when_idle(timeout_s=10.0)
            assert sg2.turns("main")[-1]["output"] == "no-double-delivery"

            # Sibling B MUST have schedule.delivered == True AND MUST NOT be double-delivered as tool_scheduling_results!
            b_after = sg2._journal.records.get(b_call_key)
            assert b_after["schedule"]["delivered"] is True
            late_sched_persisted = [
                m for m in sg2.messages("main")
                if m.get("role") == "tool" and m.get("name") == "tool_scheduling_results"
            ]
            assert late_sched_persisted == [], f"unexpected double delivery: {late_sched_persisted}"
            late_sched_wire = [
                tc for m in step2_seen_msgs
                if m.get("role") == "assistant"
                for tc in (m.get("toolCalls") or [])
                if tc.get("name") == "tool_scheduling_results"
            ]
            assert late_sched_wire == [], f"unexpected wire double delivery: {late_sched_wire}"
            await sg2.close()
        finally:
            await srv_g2.close()

    asyncio.run(_run_ack_chunking_and_recovery_guard())


# ---------------------------------------------------------------------------
# 10. Review Regressions: Surrogate rawArguments, Nullish Schedule Fallback,
#     and Already-ACK-Paired Recovery Guard
# ---------------------------------------------------------------------------


def test_v0_15_0_review_regressions_surrogates_nullish_schedule_and_ack_paired_recovery(
    tmp_path: Path,
) -> None:
    # 10a (P2): Nullish fallback (`None`) in _scheduled_call_content / _scheduled_call_parts
    non_running_nullish = {
        "callRef": "c_nullish",
        "status": "succeeded",
        "receiptContent": "FINAL_CONTENT",
        "receiptParts": [{"type": "text", "text": "PART_TEXT"}],
        "schedule": {
            "batchRef": "b1",
            "callId": "cid1",
            "ack": "running",
            "content": None,
            "parts": None,
        },
    }
    assert _scheduled_call_content(non_running_nullish) == "FINAL_CONTENT"
    assert _scheduled_call_parts(non_running_nullish) == [{"type": "text", "text": "PART_TEXT"}]

    running_nullish = {
        **non_running_nullish,
        "status": "running",
    }
    assert _scheduled_call_content(running_nullish) is None
    assert _scheduled_call_parts(running_nullish) is None

    legacy_non_null = {
        **non_running_nullish,
        "schedule": {
            "batchRef": "b1",
            "callId": "cid1",
            "ack": "running",
            "content": "",
            "parts": [{"type": "text", "text": "LEGACY_PART"}],
        },
    }
    assert _scheduled_call_content(legacy_non_null) == ""
    assert _scheduled_call_parts(legacy_non_null) == [{"type": "text", "text": "LEGACY_PART"}]

    async def _run() -> None:
        # 10b (P1): Lone UTF-16 surrogates in > 1 MiB AND <= 1 MiB rawArguments
        executed_args: list[dict[str, Any]] = []

        def _exec_echo(args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            executed_args.append(args)
            return {"ok": True, "echo": args["text"]}

        echo_t = define_tool(
            name="echo_sur",
            description="Echo text",
            parameters={
                "type": "object",
                "required": ["text"],
                "properties": {"text": {"type": "string"}},
            },
            execute=_exec_echo,
        )
        prof = define_profile(
            id="main",
            instructions="Surrogate test",
            models={"default": "prov/m200k"},
            tools=["echo_sur"],
        )

        # > 1 MiB rawArguments containing literal lone surrogate '\ud800'
        huge_surrogate_raw = '{"text":"' + ("A" * 1_100_000) + '\ud800"}'
        # <= 1 MiB rawArguments containing literal lone surrogate '\ud800'
        small_surrogate_raw = '{"text":"hello\ud800world"}'

        proto = ScriptProto([
            {"stop": "tools", "toolCalls": [{"id": "c_big_sur", "name": "echo_sur", "arguments": huge_surrogate_raw}]},
            {"stop": "tools", "toolCalls": [{"id": "c_small_sur", "name": "echo_sur", "arguments": small_surrogate_raw}]},
            {"text": "surrogates-handled-cleanly", "stop": "stop"},
        ])
        srv = create_agent_server(
            data_dir=tmp_path / "sur_srv",
            profiles=[prof],
            providers=[_provider()],
            registered_tools=[echo_t],
            protocol=proto,
        )
        try:
            sess = await srv.create_session(session_id="s-sur", profile_id="main")
            await sess.submit("test lone surrogates")
            await sess.when_idle(timeout_s=10.0)

            turns = sess.turns("main")
            assert turns[-1]["status"] == "completed"
            assert turns[-1]["output"] == "surrogates-handled-cleanly"

            msgs = sess.messages("main")
            asst_msgs = [m for m in msgs if m["role"] == "assistant" and m.get("toolCalls")]
            tool_msgs = [m for m in msgs if m["role"] == "tool"]
            assert len(asst_msgs) == 2 and len(tool_msgs) == 2

            # Step 1 (> 1 MiB with '\ud800'): argumentsOversized=True, argumentsBytes == _totalBytes, tool-arguments-too-large
            s1_summary = json.loads(asst_msgs[0]["toolCalls"][0]["arguments"])
            assert s1_summary["_argumentsOversized"] is True
            s1_receipt = json.loads(tool_msgs[0]["content"])
            assert s1_receipt["error"]["code"] == "tool-arguments-too-large"
            facts = sess.tool_facts("main", include_arguments=True)
            big_fact = next(f for f in facts if f["callId"] == "c_big_sur")
            assert big_fact["argumentsOversized"] is True
            assert big_fact["argumentsBytes"] == s1_summary["_totalBytes"]
            assert big_fact["status"] == "failed"
            assert big_fact["error"]["code"] == "tool-arguments-too-large"

            # Step 2 (<= 1 MiB with '\ud800'): sanitized '\ufffd' consistent across rawArguments, msg.toolCalls, executed args, AND non-None prepared
            assert len(executed_args) == 1
            assert executed_args[0] == {"text": "hello\ufffdworld"}
            assert asst_msgs[1]["toolCalls"][0]["arguments"] == '{"text":"hello\ufffdworld"}'
            small_fact = next(f for f in facts if f["callId"] == "c_small_sur")
            assert small_fact["rawArguments"] == '{"text":"hello\ufffdworld"}'
            assert small_fact["prepared"] == {"text": "hello\ufffdworld"}

            # Also verify defensive sanitize_utf8 fallback in BatchContext.write_call_terminal_locked (dispatch.py:138)
            committed_records: list[dict[str, Any]] = []

            class _MiniSurface:
                providers: dict[str, Any] = {}

            class _MiniJournal:
                records: dict[str, Any] = {}

            class _MiniHost:
                _journal = _MiniJournal()
                _surface = _MiniSurface()
                def get_conversation(self, _cid: str) -> dict[str, Any] | None:
                    return {"conversationId": _cid, "lifecycle": "active"}
                def effective_limits(self, _profile: Any) -> dict[str, Any]:
                    return {}
                def commit_changes(self, ch: list[dict[str, Any]]) -> None:
                    committed_records.extend(ch)

            class _MiniDriver:
                host = _MiniHost()
                cid = "main"

            bctx = BatchContext(
                driver=_MiniDriver(),
                turn_id="t_def",
                request_id="req_def",
                response_ref="resp_def",
                scheduling_enabled=False,
                profile=prof,
                pinned_core=None,
                scheduling_turn=None,
                batch_abort=asyncio.Event(),
            )
            bctx.write_call_terminal_locked(
                {
                    "callRef": "c_def_sur",
                    "callId": "cid_def_sur",
                    "name": "echo_sur",
                    "rawArguments": "X" * 10 + "\ud800",
                    "persistedRawArguments": None,
                    "isOversized": True,
                },
                status="not-executed",
                content=error_content("tool-arguments-too-large", "too large"),
                is_error=True,
            )
            assert committed_records[-1]["value"]["argumentsBytes"] == len(("X" * 10 + "\ufffd").encode("utf-8"))

            await sess.close()
        finally:
            await srv.close()

        # 10c (Cross-check recovery.py): Already-ACK-paired stray running call on the same turnId
        # as a surviving Step 2 HITL interaction MUST NOT get schedule.delivered = True on recover(),
        # so the surviving turn delivers its terminal interrupted-by-crash result via tool_scheduling_results!
        s1_started = asyncio.Event()
        s1_release = asyncio.Event()
        s2_hitl_ready = asyncio.Event()

        async def _slow_s1(_a: Any, _c: Any) -> str:
            s1_started.set()
            await s1_release.wait()
            return "LATE_S1"

        t_fast_s1 = define_tool(
            name="fast_s1",
            description="Step 1 fast sibling to trigger immediate ACK on slow_s1",
            parameters={"type": "object"},
            execute=lambda _a, _c: "FAST_S1_OK",
        )
        t_slow_s1 = define_tool(
            name="slow_s1",
            description="Step 1 slow scheduled tool",
            parameters={"type": "object"},
            execute=_slow_s1,
        )
        t_gated_s2 = define_tool(
            name="gated_s2",
            description="Step 2 approval-gated tool",
            parameters={"type": "object"},
            approval_policy="always",
            execute=lambda _a, _c: "S2_OK",
        )
        p_ack = define_profile(
            id="pack",
            instructions="ACK-paired recovery check",
            models={"default": "prov/m200k"},
            tools=["fast_s1", "slow_s1", "gated_s2"],
            tool_scheduling={"maxConcurrentTools": 4},
        )

        rec_step_msgs: list[list[dict[str, Any]]] = []

        def _ack_rec_script(req: dict[str, Any], _idx: int) -> dict[str, Any]:
            msgs_in = req["payload"]["messages"]
            tmsgs = [m for m in msgs_in if m["role"] == "tool"]
            if not tmsgs:
                return {
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "c_f1", "name": "fast_s1", "arguments": "{}"},
                        {"id": "c_s1", "name": "slow_s1", "arguments": "{}"},
                    ],
                }
            if not any(m.get("callId") == "c_s2" for m in tmsgs):
                return {"stop": "tools", "toolCalls": [{"id": "c_s2", "name": "gated_s2", "arguments": "{}"}]}
            rec_step_msgs.append(msgs_in)
            return {"text": "late-s1-delivered-after-recover", "stop": "stop"}

        srv_a1 = create_agent_server(
            data_dir=tmp_path / "rec_ack_paired",
            profiles=[p_ack],
            providers=[_provider()],
            registered_tools=[t_fast_s1, t_slow_s1, t_gated_s2],
            protocol=ScriptProto(_ack_rec_script),
            on_interaction=lambda _r: s2_hitl_ready.set(),
        )
        try:
            sa1 = await srv_a1.create_session(session_id="s-ack-paired", profile_id="pack")
            await sa1.submit("start slow_s1 then gated_s2")
            await asyncio.wait_for(s1_started.wait(), timeout=5.0)
            await asyncio.wait_for(s2_hitl_ready.wait(), timeout=5.0)

            s1_call_key = next(
                k for k in list(sa1._journal.records)
                if k.startswith("call:") and isinstance(sa1._journal.records.get(k), dict) and sa1._journal.records.get(k).get("name") == "slow_s1"
            )
            s1_before = sa1._journal.records.get(s1_call_key)
            assert s1_before["status"] == "running"
            assert s1_before["schedule"]["ack"] == "running"

            # Freeze exact on-disk state BEFORE cancelling in-memory tasks (simulating abrupt SIGKILL
            # while slow_s1 is genuinely still status="running" with schedule.ack="running" on disk!)
            import shutil
            crash_dir = tmp_path / "rec_ack_paired_crash"
            shutil.copytree(
                tmp_path / "rec_ack_paired",
                crash_dir,
                ignore=shutil.ignore_patterns(".lock", "*.lock"),
            )
            s1_release.set()
            await sa1.close()
        finally:
            await srv_a1.close()

        srv_a2 = create_agent_server(
            data_dir=crash_dir,
            profiles=[p_ack],
            providers=[_provider()],
            registered_tools=[t_fast_s1, t_slow_s1, t_gated_s2],
            protocol=ScriptProto(_ack_rec_script),
        )
        try:
            sa2 = await srv_a2.open_session("s-ack-paired")
            # Confirm on-disk pre-recovery state: slow_s1 is STILL genuinely status="running" with ack="running"!
            assert sa2._journal.records.get(s1_call_key)["status"] == "running"
            assert sa2._journal.records.get(s1_call_key)["schedule"]["ack"] == "running"

            rec_out = await sa2.recover()
            assert len(rec_out["resumedInteractions"]) == 1

            # Right after recover(), non-idempotent dispatched slow_s1 MUST be settled to failed
            # (interrupted-unknown, effectUncertain=True), MUST NOT have schedule.delivered == True yet
            # (since it was ALREADY ACK-paired!), and MUST still be picked up by collect_undelivered_late_settled!
            s1_post_recover = sa2._journal.records.get(s1_call_key)
            assert s1_post_recover["status"] == "failed"
            assert s1_post_recover["error"]["code"] == "interrupted-unknown"
            assert s1_post_recover.get("effectUncertain") is True
            assert s1_post_recover["schedule"].get("ack") == "running"
            assert s1_post_recover["schedule"].get("delivered") is not True
            undel = collect_undelivered_late_settled(
                sa2._journal.records,
                conversation_id="main",
                turn_id=s1_post_recover["turnId"],
            )
            assert any(c["callRef"] == s1_post_recover["callRef"] for c in undel)

            # Now resolve gated_s2 -> surviving turn completes and delivers slow_s1's crash result via tool_scheduling_results!
            await sa2.interactions.resolve(rec_out["resumedInteractions"][0], {"approved": True})
            await sa2.when_idle(timeout_s=10.0)
            assert sa2.turns("main")[-1]["output"] == "late-s1-delivered-after-recover"
            assert rec_step_msgs
            persisted_msgs = sa2.messages("main")
            sched_results = [
                m for m in persisted_msgs
                if m.get("role") == "event" and m.get("event") == "tool_scheduling_results"
            ]
            assert len(sched_results) == 1
            settled_items = json.loads(sched_results[0]["content"])["settled"]
            assert any(
                it["callRef"] == s1_post_recover["callRef"] and "interrupted-unknown" in it["content"]
                for it in settled_items
            )
            # Also verify the wire messages delivered to the model included the tool_scheduling_results event payload
            assert any(
                m.get("role") == "event" and m.get("event") == "tool_scheduling_results"
                and s1_post_recover["callRef"] in str(m.get("content", ""))
                for m in rec_step_msgs[-1]
            )
            assert sa2._journal.records.get(s1_call_key)["schedule"]["delivered"] is True
            await sa2.close()
        finally:
            await srv_a2.close()

    asyncio.run(_run())
