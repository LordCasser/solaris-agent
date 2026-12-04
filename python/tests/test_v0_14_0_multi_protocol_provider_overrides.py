"""Comprehensive verification suite for Solaris Agent v0.14.0 (Python):

Multi-Protocol Provider Per-Model Overrides (`model-catalog@0.6.0`).

Covers every item in design.md §5:
1. Version, dependency, schema, and 6-layer AST DAG (0 upward, 0 SCC) invariants.
2. Validation matrix & exact error codes (400 invalid-model / unsupported-provider /
   invalid-auth / invalid-endpoint / invalid-provider-url / invalid-output-limit-field),
   strict explicit-None rejection on all 5 override keys & endpoint/auth subfields,
   outputLimitField cross-protocol reset vs inheritance vs rejection, cross-level
   baseUrl <-> endpoint.url replacement (preserving inherited query/headers),
   empty endpoint: {}, headers: {} / query: {} clearing, step-7 managed-only header
   check & step-9 cross-level effectiveAuth.header vs effectiveHeaders check,
   validate_provider(resolve_effective_provider(p, e)), idempotency, and defensive
   synthetic/partial input safety.
3. Pinned bit-for-bit identical v0.13.0 single-protocol model_binding_hash, inherited-vs-inline
   hash equivalence, update_surface model-B isolation (zero 409 for model-A sessions),
   model-A drift & BINDING_KEY advancement, and case-only re-registration changed == False.
4. End-to-end live local aiohttp multi-protocol router hosting openai-responses,
   anthropic-messages, and chat-completions under ONE logical provider (`router`):
   - Multi-turn sampling & mid-session `steer` cross-protocol switching with
     `<provider>/<model>` same-origin reasoning stripping & Anthropic unsigned-tail
     downgrade;
   - Wire-level verification that incompatible provider `outputLimitField`
     (`max_completion_tokens`) NEVER leaks into `openai-responses` or `anthropic-messages`
     and `headers: {}` / `query: {}` clear inherited defaults on the wire;
   - BOTH child-default `conversation_spawn` AND explicit
     `conversation_spawn({ profileId, model: "router/claude-msg" })` against `models.allowed`
     with zero `400 model-not-allowed`, zero synthetic `--<protocol>` IDs, and persisted
     `activeBinding.model == "router/claude-msg"`;
   - All 5 sampling purposes (`turn`, `sideband`, `probe`, `compaction`, `recall`)
     resolving distinct `credentialRef`, auth header, URL, query, headers, and wire format;
   - Custom `Protocol` decorator observing effective `req["provider"]` and preserving
     runtime mutations (injected `x-trace-id` header + redirected URL) across delegation
     to `DefaultProtocol.stream(req)` and `DefaultProtocol._stream(req, entry)`;
   - Direct `DefaultProtocol.stream(raw)` & direct adapter `.stream(raw)` resolution;
   - Shared `wireModelId` across two protocols inside one logical provider routing
     unambiguously via `AgentServer` + `DefaultProtocol`, while direct `.stream(raw)`
     rejects ambiguous `wireModelId` with `400 invalid-model`.
"""

from __future__ import annotations

import ast
import asyncio
import json
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

import solaris_agent
from solaris_agent import (
    DefaultProtocol,
    SESSION_SCHEMA_VERSION,
    ServiceError,
    __version__,
    create_agent_server,
    define_profile,
    define_tool,
    resolve_effective_provider,
)
from solaris_agent.definitions import (
    model_binding_hash,
    resolve_effective_provider as def_resolve_effective_provider,
    strip_model_transport_overrides,
    validate_provider,
)
from solaris_agent.llm import (
    AnthropicMessages,
    ChatCompletions,
    OpenAIResponses,
    run_model_attempt,
)
from solaris_agent.storage.journal_index import INDEX_VERSION


# ---------------------------------------------------------------------------
# Helpers: SSE encoding & live local aiohttp multi-protocol router
# ---------------------------------------------------------------------------


def _sse_frame(data: dict[str, Any] | str, event: str | None = None) -> bytes:
    prefix = f"event: {event}\n" if event else ""
    body = data if isinstance(data, str) else json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    return f"{prefix}data: {body}\n\n".encode("utf-8")


def _chat_sse_text(text: str, *, tool_calls: list[dict[str, Any]] | None = None) -> list[bytes]:
    frames: list[bytes] = []
    if text:
        frames.append(_sse_frame({
            "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": None}],
        }))
    if tool_calls:
        for idx, tc in enumerate(tool_calls):
            frames.append(_sse_frame({
                "choices": [{
                    "index": 0,
                    "delta": {
                        "tool_calls": [{
                            "index": idx,
                            "id": tc["id"],
                            "type": "function",
                            "function": {"name": tc["name"], "arguments": tc["arguments"]},
                        }],
                    },
                    "finish_reason": None,
                }],
            }))
        finish = "tool_calls"
    else:
        finish = "stop"
    frames.append(_sse_frame({
        "choices": [{"index": 0, "delta": {}, "finish_reason": finish}],
    }))
    frames.append(_sse_frame({
        "choices": [],
        "usage": {"prompt_tokens": 11, "completion_tokens": 5},
    }))
    frames.append(_sse_frame("[DONE]"))
    return frames


def _responses_sse(
    *,
    text: str = "",
    reasoning_summary: str | None = None,
    reasoning_id: str | None = None,
    encrypted_content: str | None = None,
    tool_calls: list[dict[str, Any]] | None = None,
) -> list[bytes]:
    frames: list[bytes] = []
    out_idx = 0
    if reasoning_summary is not None or encrypted_content is not None:
        item_added: dict[str, Any] = {"type": "reasoning"}
        if reasoning_id:
            item_added["id"] = reasoning_id
        if encrypted_content:
            item_added["encrypted_content"] = encrypted_content
        frames.append(_sse_frame({
            "type": "response.output_item.added",
            "output_index": out_idx,
            "item": item_added,
        }, event="response.output_item.added"))
        if reasoning_summary:
            frames.append(_sse_frame({
                "type": "response.reasoning_summary_text.delta",
                "output_index": out_idx,
                "delta": reasoning_summary,
            }, event="response.reasoning_summary_text.delta"))
        item_done: dict[str, Any] = {
            "type": "reasoning",
            "summary": [{"type": "summary_text", "text": reasoning_summary}] if reasoning_summary else [],
        }
        if reasoning_id:
            item_done["id"] = reasoning_id
        if encrypted_content:
            item_done["encrypted_content"] = encrypted_content
        frames.append(_sse_frame({
            "type": "response.output_item.done",
            "output_index": out_idx,
            "item": item_done,
        }, event="response.output_item.done"))
        out_idx += 1

    if text:
        frames.append(_sse_frame({
            "type": "response.output_text.delta",
            "output_index": out_idx,
            "delta": text,
        }, event="response.output_text.delta"))
        out_idx += 1

    for tc in tool_calls or ():
        frames.append(_sse_frame({
            "type": "response.output_item.added",
            "output_index": out_idx,
            "item": {
                "type": "function_call",
                "call_id": tc["id"],
                "name": tc["name"],
                "arguments": "",
            },
        }, event="response.output_item.added"))
        frames.append(_sse_frame({
            "type": "response.function_call_arguments.delta",
            "output_index": out_idx,
            "delta": tc["arguments"],
        }, event="response.function_call_arguments.delta"))
        out_idx += 1

    frames.append(_sse_frame({
        "type": "response.completed",
        "response": {
            "status": "completed",
            "usage": {"input_tokens": 13, "output_tokens": 7},
        },
    }, event="response.completed"))
    return frames


def _anthropic_sse(
    *,
    text: str = "",
    thinking: str | None = None,
    signature: str | None = None,
    tool_calls: list[dict[str, Any]] | None = None,
) -> list[bytes]:
    frames: list[bytes] = [
        _sse_frame({
            "type": "message_start",
            "message": {"usage": {"input_tokens": 17, "output_tokens": 0}},
        }, event="message_start"),
    ]
    blk_idx = 0
    if thinking is not None:
        frames.append(_sse_frame({
            "type": "content_block_start",
            "index": blk_idx,
            "content_block": {"type": "thinking", "thinking": ""},
        }, event="content_block_start"))
        frames.append(_sse_frame({
            "type": "content_block_delta",
            "index": blk_idx,
            "delta": {"type": "thinking_delta", "thinking": thinking},
        }, event="content_block_delta"))
        if signature:
            frames.append(_sse_frame({
                "type": "content_block_delta",
                "index": blk_idx,
                "delta": {"type": "signature_delta", "signature": signature},
            }, event="content_block_delta"))
        frames.append(_sse_frame({
            "type": "content_block_stop",
            "index": blk_idx,
        }, event="content_block_stop"))
        blk_idx += 1

    if text:
        frames.append(_sse_frame({
            "type": "content_block_start",
            "index": blk_idx,
            "content_block": {"type": "text", "text": ""},
        }, event="content_block_start"))
        frames.append(_sse_frame({
            "type": "content_block_delta",
            "index": blk_idx,
            "delta": {"type": "text_delta", "text": text},
        }, event="content_block_delta"))
        frames.append(_sse_frame({
            "type": "content_block_stop",
            "index": blk_idx,
        }, event="content_block_stop"))
        blk_idx += 1

    for tc in tool_calls or ():
        frames.append(_sse_frame({
            "type": "content_block_start",
            "index": blk_idx,
            "content_block": {"type": "tool_use", "id": tc["id"], "name": tc["name"], "input": {}},
        }, event="content_block_start"))
        frames.append(_sse_frame({
            "type": "content_block_delta",
            "index": blk_idx,
            "delta": {"type": "input_json_delta", "partial_json": tc["arguments"]},
        }, event="content_block_delta"))
        frames.append(_sse_frame({
            "type": "content_block_stop",
            "index": blk_idx,
        }, event="content_block_stop"))
        blk_idx += 1

    stop_reason = "tool_use" if tool_calls else "end_turn"
    frames.append(_sse_frame({
        "type": "message_delta",
        "delta": {"stop_reason": stop_reason},
        "usage": {"output_tokens": 9},
    }, event="message_delta"))
    frames.append(_sse_frame({"type": "message_stop"}, event="message_stop"))
    return frames


async def _start_local_http_router(responder: Any) -> tuple[Any, str, list[dict[str, Any]]]:
    """Start a local aiohttp web server capturing every request's path, query, headers, and JSON body."""
    from aiohttp import web

    captured: list[dict[str, Any]] = []

    async def _handle(request: web.Request) -> web.StreamResponse:
        raw_body = await request.read()
        body = json.loads(raw_body.decode("utf-8")) if raw_body else {}
        parsed_url = urlsplit(str(request.raw_path))
        record = {
            "method": request.method,
            "path": parsed_url.path,
            "query": {k: v[0] if len(v) == 1 else v for k, v in parse_qs(parsed_url.query).items()},
            "raw_query": parsed_url.query,
            "headers": {k.lower(): v for k, v in request.headers.items()},
            "body": body,
        }
        captured.append(record)
        frames = responder(record)
        resp = web.StreamResponse(
            status=200,
            headers={"Content-Type": "text/event-stream; charset=utf-8"},
        )
        await resp.prepare(request)
        for frame in frames:
            await resp.write(frame)
        await resp.write_eof()
        return resp

    app = web.Application()
    app.router.add_route("POST", "/{tail:.*}", _handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
    return runner, f"http://127.0.0.1:{port}", captured


# ---------------------------------------------------------------------------
# 1. Version, Export, Dependency, and 6-Layer AST DAG Invariants
# ---------------------------------------------------------------------------


def test_v0_14_0_version_exports_zero_deps_and_6_layer_ast_dag() -> None:
    assert __version__ == "0.20.0"
    assert SESSION_SCHEMA_VERSION == 7
    assert INDEX_VERSION == 9
    assert resolve_effective_provider is def_resolve_effective_provider
    assert "resolve_effective_provider" in solaris_agent.__all__

    py_root = Path(__file__).resolve().parent.parent
    pyproject = (py_root / "pyproject.toml").read_text(encoding="utf-8")
    assert 'version = "0.20.0"' in pyproject
    assert "dependencies = []" in pyproject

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
    upward_violations: list[tuple[str, str, int, int]] = []
    known_files: set[str] = set()
    for py_file in sorted(src_root.rglob("*.py")):
        rel = py_file.relative_to(src_root)
        parts = list(rel.with_suffix("").parts)
        mod_name = "solaris_agent" if parts == ["__init__"] else "solaris_agent." + ".".join(
            parts[:-1] if parts[-1] == "__init__" else parts
        )
        known_files.add(mod_name)

    for py_file in sorted(src_root.rglob("*.py")):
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
                            upward_violations.append((mod_name, target_mod, layer_of[top], layer_of[target_top]))
        graph[mod_name] = deps

    assert upward_violations == [], f"Upward layer imports detected: {upward_violations}"

    # Tarjan SCC check over module graph (restricting edges to known internal modules)
    internal_nodes = set(graph)
    index_counter = 0
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()
    sccs: list[list[str]] = []

    def _strongconnect(v: str) -> None:
        nonlocal index_counter
        indices[v] = index_counter
        lowlink[v] = index_counter
        index_counter += 1
        stack.append(v)
        on_stack.add(v)
        for w in graph.get(v, ()):
            if w not in internal_nodes or w == v:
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

    for node_name in sorted(internal_nodes):
        if node_name not in indices:
            _strongconnect(node_name)

    assert sccs == [], f"Cyclic SCCs detected: {sccs}"


# ---------------------------------------------------------------------------
# 2. Validation, Explicit-None Rejection, Cross-Level Rules & Resolution
# ---------------------------------------------------------------------------


def _base_provider(**overrides: Any) -> dict[str, Any]:
    return {
        "id": "router",
        "type": "chat-completions",
        "baseUrl": "https://chat.example.test/v1",
        "auth": {"scheme": "bearer", "credentialRef": "cred-chat"},
        "models": [
            {"id": "chat-base", "contextTokens": 32000, "maxOutputTokens": 4096},
        ],
        **overrides,
    }


def test_v0_14_0_validation_explicit_none_and_error_codes() -> None:
    base_m = {"id": "m1", "contextTokens": 32000, "maxOutputTokens": 4096}

    # Unknown model key -> 400 invalid-model
    with pytest.raises(ServiceError) as ei:
        validate_provider(_base_provider(models=[{**base_m, "unknownOverride": "x"}]))
    assert ei.value.code == "invalid-model" and ei.value.status == 400

    # Strict explicit-None rejection on ALL 5 override keys & nested endpoint/auth fields
    none_cases: list[tuple[dict[str, Any], str]] = [
        ({**base_m, "type": None}, "unsupported-provider"),
        ({**base_m, "auth": None}, "invalid-auth"),
        ({**base_m, "auth": {"scheme": "x-api-key", "credentialRef": "k", "header": None}}, "invalid-auth"),
        ({**base_m, "baseUrl": None}, "invalid-provider-url"),
        ({**base_m, "endpoint": None}, "invalid-endpoint"),
        ({**base_m, "endpoint": {"url": None}}, "invalid-provider-url"),
        ({**base_m, "endpoint": {"query": None}}, "invalid-endpoint"),
        ({**base_m, "endpoint": {"headers": None}}, "invalid-endpoint"),
        ({**base_m, "outputLimitField": None}, "invalid-output-limit-field"),
    ]
    for bad_model, expected_code in none_cases:
        with pytest.raises(ServiceError) as exc_info:
            validate_provider(_base_provider(models=[bad_model]))
        assert exc_info.value.code == expected_code, f"model={bad_model!r} got {exc_info.value.code}"
        assert exc_info.value.status == 400

    # Invalid model.type -> 400 unsupported-provider
    for bad_type in ("gemini-native", "", 123, True):
        with pytest.raises(ServiceError) as exc_info:
            validate_provider(_base_provider(models=[{**base_m, "type": bad_type}]))
        assert exc_info.value.code == "unsupported-provider" and exc_info.value.status == 400

    # Invalid model.auth -> 400 invalid-auth
    for bad_auth in (
        {"scheme": "oauth", "credentialRef": "k"},
        {"scheme": "bearer", "credentialRef": ""},
        {"scheme": "bearer", "credentialRef": "k", "header": "x-custom"},
        {"scheme": "x-api-key", "credentialRef": "k", "header": "authorization"},
        {"scheme": "x-api-key", "credentialRef": "k", "header": "cookie"},
        {"scheme": "x-api-key", "credentialRef": "k", "extra": 1},
    ):
        with pytest.raises(ServiceError) as exc_info:
            validate_provider(_base_provider(models=[{**base_m, "auth": bad_auth}]))
        assert exc_info.value.code == "invalid-auth" and exc_info.value.status == 400

    # Invalid model.endpoint shape -> 400 invalid-endpoint
    for bad_ep in ("https://x.test", [], {"unknown": "v"}, {"query": {"": "v"}}, {"headers": {"authorization": "x"}}):
        with pytest.raises(ServiceError) as exc_info:
            validate_provider(_base_provider(models=[{**base_m, "endpoint": bad_ep}]))
        assert exc_info.value.code == "invalid-endpoint" and exc_info.value.status == 400

    # Managed header / x-api-key / intra-object case-insensitive duplicate on model.endpoint.headers -> 400 invalid-endpoint
    for bad_hdrs in (
        {"X-API-Key": "leak"},
        {"Content-Type": "application/json"},
        {"Host": "evil.test"},
        {"X-Tenant": "a", "x-tenant": "b"},
    ):
        with pytest.raises(ServiceError) as exc_info:
            validate_provider(_base_provider(models=[{**base_m, "endpoint": {"headers": bad_hdrs}}]))
        assert exc_info.value.code == "invalid-endpoint" and exc_info.value.status == 400

    # Simultaneous model.baseUrl + model.endpoint.url -> 400 invalid-provider-url
    with pytest.raises(ServiceError) as exc_info:
        validate_provider(_base_provider(models=[{
            **base_m,
            "baseUrl": "https://a.test/v1",
            "endpoint": {"url": "https://b.test/v1/chat/completions"},
        }]))
    assert exc_info.value.code == "invalid-provider-url" and exc_info.value.status == 400

    # Invalid URLs on model.baseUrl and model.endpoint.url -> 400 invalid-provider-url
    for bad_url in ("ftp://bad.test", "https://bad.test/v1?a=1", "https://user:pass@bad.test/v1", "not-a-url"):
        with pytest.raises(ServiceError) as exc_a:
            validate_provider(_base_provider(models=[{**base_m, "baseUrl": bad_url}]))
        assert exc_a.value.code == "invalid-provider-url"
        with pytest.raises(ServiceError) as exc_b:
            validate_provider(_base_provider(models=[{**base_m, "endpoint": {"url": bad_url}}]))
        assert exc_b.value.code == "invalid-provider-url"


def test_v0_14_0_output_limit_field_cross_level_address_and_auth_header_rules() -> None:
    base_m = {"id": "m1", "contextTokens": 32000, "maxOutputTokens": 4096}

    # 1. outputLimitField cross-protocol reset vs same-protocol inheritance vs explicit rejection
    p_chat_mct = validate_provider(_base_provider(
        type="chat-completions",
        outputLimitField="max_completion_tokens",
        models=[
            base_m,
            {**base_m, "id": "same-explicit", "type": "chat-completions"},
            {**base_m, "id": "to-anth", "type": "anthropic-messages"},
            {**base_m, "id": "to-resp", "type": "openai-responses"},
            {**base_m, "id": "chat-override", "outputLimitField": "max_tokens"},
        ],
    ))
    assert resolve_effective_provider(p_chat_mct, p_chat_mct["models"][0])["outputLimitField"] == "max_completion_tokens"
    assert resolve_effective_provider(p_chat_mct, p_chat_mct["models"][1])["outputLimitField"] == "max_completion_tokens"
    # Cross-protocol resets by omitting outputLimitField!
    assert "outputLimitField" not in resolve_effective_provider(p_chat_mct, p_chat_mct["models"][2])
    assert "outputLimitField" not in resolve_effective_provider(p_chat_mct, p_chat_mct["models"][3])
    assert resolve_effective_provider(p_chat_mct, p_chat_mct["models"][4])["outputLimitField"] == "max_tokens"

    # Implicit provider type ("chat-completions") + model explicit type="chat-completions" inherits provider outputLimitField
    p_implicit_chat = validate_provider({
        "id": "p",
        "baseUrl": "https://api.example.test/v1",
        "outputLimitField": "max_tokens",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{**base_m, "type": "chat-completions"}],
    })
    assert resolve_effective_provider(p_implicit_chat, p_implicit_chat["models"][0])["outputLimitField"] == "max_tokens"

    # Incompatible explicit model.outputLimitField -> 400 invalid-output-limit-field
    for bad_model in (
        {**base_m, "type": "anthropic-messages", "outputLimitField": "max_completion_tokens"},
        {**base_m, "type": "anthropic-messages", "outputLimitField": "max_output_tokens"},
        {**base_m, "type": "openai-responses", "outputLimitField": "max_tokens"},
        {**base_m, "type": "openai-responses", "outputLimitField": "max_completion_tokens"},
        {**base_m, "outputLimitField": "max_output_tokens"},
    ):
        with pytest.raises(ServiceError) as ei:
            validate_provider(_base_provider(models=[bad_model]))
        assert ei.value.code == "invalid-output-limit-field" and ei.value.status == 400

    # 2. Cross-level baseUrl <-> endpoint.url replacement, empty endpoint: {}, clearing headers/query
    p_ep_prov = validate_provider({
        "id": "gw",
        "type": "chat-completions",
        "endpoint": {
            "url": "https://gw.example.test/exact/chat",
            "query": {"api-version": "2026-01"},
            "headers": {"X-Shared": "from-prov"},
        },
        "auth": {"scheme": "bearer", "credentialRef": "k-prov"},
        "models": [
            # entry.baseUrl clears inherited endpoint.url while preserving inherited query & headers
            {**base_m, "id": "m-baseurl", "baseUrl": "https://alt.example.test/v1"},
            # entry.endpoint: {} is valid and inherits provider url, query, headers
            {**base_m, "id": "m-empty-ep", "endpoint": {}},
            # entry.endpoint with headers: {} & query: {} clears inherited defaults
            {**base_m, "id": "m-cleared", "endpoint": {"headers": {}, "query": {}}},
        ],
    })
    eff_baseurl = resolve_effective_provider(p_ep_prov, p_ep_prov["models"][0])
    assert eff_baseurl["baseUrl"] == "https://alt.example.test/v1"
    assert "url" not in eff_baseurl["endpoint"]
    assert eff_baseurl["endpoint"]["query"] == {"api-version": "2026-01"}
    assert eff_baseurl["endpoint"]["headers"] == {"X-Shared": "from-prov"}
    assert validate_provider(eff_baseurl)

    eff_empty_ep = resolve_effective_provider(p_ep_prov, p_ep_prov["models"][1])
    assert "baseUrl" not in eff_empty_ep
    assert eff_empty_ep["endpoint"] == {
        "url": "https://gw.example.test/exact/chat",
        "query": {"api-version": "2026-01"},
        "headers": {"X-Shared": "from-prov"},
    }
    assert validate_provider(eff_empty_ep)

    eff_cleared = resolve_effective_provider(p_ep_prov, p_ep_prov["models"][2])
    assert eff_cleared["endpoint"] == {
        "url": "https://gw.example.test/exact/chat",
        "query": {},
        "headers": {},
    }
    assert validate_provider(eff_cleared)

    # Provider has endpoint.url ONLY (no query/headers) + model has baseUrl -> eff omits endpoint completely
    p_ep_only = validate_provider({
        "id": "gw2",
        "endpoint": {"url": "https://gw.example.test/exact"},
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{**base_m, "baseUrl": "https://alt.example.test/v1"}],
    })
    eff_no_ep = resolve_effective_provider(p_ep_only, p_ep_only["models"][0])
    assert eff_no_ep["baseUrl"] == "https://alt.example.test/v1"
    assert "endpoint" not in eff_no_ep
    assert validate_provider(eff_no_ep)

    # 3. Cross-level auth.header vs endpoint.headers conflict & non-conflict
    # 3a. Provider endpoint.headers conflicts with model auth.header when headers inherited -> 400 invalid-endpoint
    with pytest.raises(ServiceError) as ei:
        validate_provider(_base_provider(
            endpoint={"headers": {"x-gw-auth": "v"}},
            models=[{
                **base_m,
                "auth": {"scheme": "x-api-key", "header": "X-GW-Auth", "credentialRef": "k2"},
            }],
        ))
    assert ei.value.code == "invalid-endpoint" and ei.value.status == 400

    # 3b. Same provider, EXCEPT model clears headers: {} -> ACCEPTED!
    p_cleared_ok = validate_provider(_base_provider(
        endpoint={"headers": {"x-gw-auth": "v"}},
        models=[{
            **base_m,
            "auth": {"scheme": "x-api-key", "header": "X-GW-Auth", "credentialRef": "k2"},
            "endpoint": {"headers": {}},
        }],
    ))
    assert validate_provider(resolve_effective_provider(p_cleared_ok, p_cleared_ok["models"][0]))

    # 3c. Provider auth.header conflicts with model endpoint.headers when auth inherited -> 400 invalid-endpoint
    with pytest.raises(ServiceError) as ei:
        validate_provider(_base_provider(
            auth={"scheme": "x-api-key", "header": "x-gw-key", "credentialRef": "k"},
            models=[{
                **base_m,
                "endpoint": {"headers": {"X-GW-Key": "tag"}},
            }],
        ))
    assert ei.value.code == "invalid-endpoint" and ei.value.status == 400

    # 3d. Step-7 MUST NOT pass provider.auth.header: model overrides auth to bearer while declaring x-gw-key -> ACCEPTED!
    p_step7_ok = validate_provider(_base_provider(
        auth={"scheme": "x-api-key", "header": "x-gw-key", "credentialRef": "k"},
        models=[
            base_m,
            {
                **base_m,
                "id": "bearer-tag",
                "auth": {"scheme": "bearer", "credentialRef": "k-bearer"},
                "endpoint": {"headers": {"x-gw-key": "tag"}},
            },
            {
                **base_m,
                "id": "other-apikey-tag",
                "auth": {"scheme": "x-api-key", "header": "x-other-key", "credentialRef": "k-other"},
                "endpoint": {"headers": {"x-gw-key": "tag"}},
            },
        ],
    ))
    # validate_provider(resolve_effective_provider(p, m)) passes for EVERY sibling model despite diverse auth/headers!
    for idx, entry in enumerate(p_step7_ok["models"]):
        eff = resolve_effective_provider(p_step7_ok, entry)
        assert validate_provider(eff)
        # 100% idempotent with both raw entry and stripped eff["models"][idx]
        assert resolve_effective_provider(eff, entry) == eff
        assert resolve_effective_provider(eff, eff["models"][idx]) == eff

    # 3e. Same-model auth.header vs endpoint.headers conflict -> 400 invalid-endpoint
    with pytest.raises(ServiceError) as ei:
        validate_provider(_base_provider(
            models=[{
                **base_m,
                "auth": {"scheme": "x-api-key", "header": "X-Self", "credentialRef": "k"},
                "endpoint": {"headers": {"x-self": "1"}},
            }],
        ))
    assert ei.value.code == "invalid-endpoint" and ei.value.status == 400

    # 4. Defensive synthetic/partial dict inputs never crash
    assert resolve_effective_provider(None, None) is None
    assert resolve_effective_provider({"id": "synth", "type": "custom-synth"}, None) == {
        "id": "synth",
        "type": "custom-synth",
    }
    assert resolve_effective_provider({"id": "p", "endpoint": "not-a-dict"}, {"endpoint": 42}) == {
        "id": "p",
        "type": "chat-completions",
    }
    assert strip_model_transport_overrides(None) is None

    # 5. Model with baseUrl + endpoint.{query,headers} (no url), reverse outputLimitField reset, and exact error order
    p_combo = validate_provider({
        "id": "rev",
        "type": "openai-responses",
        "outputLimitField": "max_output_tokens",
        "endpoint": {"url": "https://rev.example.test/responses", "query": {"a": "1"}, "headers": {"x-p": "1"}},
        "auth": {"scheme": "bearer", "credentialRef": "k-rev"},
        "models": [
            {
                **base_m,
                "id": "to-chat",
                "type": "chat-completions",
                "baseUrl": "https://chat.example.test/v1",
                "endpoint": {"headers": {"x-m": "2"}},
            },
        ],
    })
    eff_combo = resolve_effective_provider(p_combo, p_combo["models"][0])
    assert eff_combo["type"] == "chat-completions"
    assert "outputLimitField" not in eff_combo
    assert eff_combo["baseUrl"] == "https://chat.example.test/v1"
    assert eff_combo["endpoint"] == {"query": {"a": "1"}, "headers": {"x-m": "2"}}
    assert validate_provider(eff_combo)

    # Validation ordering: Step 3 (type) before Step 4 (auth); Step 7 (headers) before Step 8 (outputLimitField); Step 8 before Step 9 (cross-level auth.header)
    with pytest.raises(ServiceError) as ei_34:
        validate_provider(_base_provider(models=[{**base_m, "type": "bad-type", "auth": None}]))
    assert ei_34.value.code == "unsupported-provider"

    with pytest.raises(ServiceError) as ei_78:
        validate_provider(_base_provider(models=[{
            **base_m,
            "endpoint": {"headers": {"X-Dup": "1", "x-dup": "2"}},
            "outputLimitField": "max_output_tokens",
        }]))
    assert ei_78.value.code == "invalid-endpoint"

    with pytest.raises(ServiceError) as ei_89:
        validate_provider(_base_provider(
            endpoint={"headers": {"x-gw-auth": "v"}},
            models=[{
                **base_m,
                "auth": {"scheme": "x-api-key", "header": "X-GW-Auth", "credentialRef": "k2"},
                "outputLimitField": "max_output_tokens",
            }],
        ))
    assert ei_89.value.code == "invalid-output-limit-field"


# ---------------------------------------------------------------------------
# 3. Pinned model_binding_hash v6 Invariance, Equivalence & update_surface
# ---------------------------------------------------------------------------


def test_v0_14_0_pinned_binding_hash_invariance_equivalence_and_update_surface(tmp_path: Path) -> None:
    # Exact pinned v0.13.0 SHA-256 vector for single-protocol provider
    single_prov = validate_provider({
        "id": "gateway",
        "baseUrl": "https://gateway.example.test/v1",
        "auth": {"scheme": "x-api-key", "credentialRef": "gateway-key"},
        "models": [{"id": "org/text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
    pinned = "2870d39fe5d532e8048dc4495c779801db8349b4d4e2abaf1f2679b1affe8691"
    assert model_binding_hash("gateway/org/text", single_prov, single_prov["models"][0]) == pinned

    # Hash equivalence between inherited vs identical inline overrides
    inherited_prov = validate_provider({
        "id": "router",
        "type": "openai-responses",
        "baseUrl": "https://resp.example.test/v1",
        "endpoint": {"query": {"api": "2026"}, "headers": {"X-Org": "Acme"}},
        "outputLimitField": "max_output_tokens",
        "auth": {"scheme": "bearer", "credentialRef": "cred-resp"},
        "models": [{"id": "gpt-resp", "contextTokens": 64000, "maxOutputTokens": 4096}],
    })
    inline_prov = validate_provider({
        "id": "router",
        "type": "chat-completions",
        "baseUrl": "https://chat.example.test/v1",
        "endpoint": {"query": {"api": "old"}, "headers": {"X-Old": "legacy"}},
        "outputLimitField": "max_completion_tokens",
        "auth": {"scheme": "x-api-key", "credentialRef": "cred-chat"},
        "models": [
            {
                "id": "gpt-resp",
                "contextTokens": 64000,
                "maxOutputTokens": 4096,
                "type": "openai-responses",
                "baseUrl": "https://resp.example.test/v1",
                "endpoint": {"query": {"api": "2026"}, "headers": {"x-org": "Acme"}},
                "auth": {"scheme": "bearer", "credentialRef": "cred-resp"},
            },
            {
                "id": "claude-msg",
                "contextTokens": 200000,
                "maxOutputTokens": 8192,
                "type": "anthropic-messages",
                "endpoint": {"url": "https://anth.example.test/v1/messages", "headers": {"X-Tenant": "T1"}},
                "auth": {"scheme": "x-api-key", "header": "X-GW-Key", "credentialRef": "cred-anth"},
            },
        ],
    })
    h_inherited = model_binding_hash("router/gpt-resp", inherited_prov, inherited_prov["models"][0])
    h_inline = model_binding_hash("router/gpt-resp", inline_prov, inline_prov["models"][0])
    assert h_inherited == h_inline

    # update_surface: case-only header/auth.header -> changed == False, model-B edit isolates model-A
    async def run() -> None:
        class _StaticProto:
            async def stream(self, _req: dict[str, Any]):
                yield {
                    "type": "result",
                    "text": "ok",
                    "blocks": [{"type": "text", "text": "ok"}],
                    "stop": "stop",
                    "usage": {"input": 5, "output": 2},
                    "finalFields": ["input", "output"],
                }

        prof = define_profile(
            id="main",
            instructions="Surface isolation",
            models={"default": "router/gpt-resp", "allowed": ["router/gpt-resp", "router/claude-msg"]},
        )
        data_dir = tmp_path / "surface_vol"
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[inline_prov],
            protocol=_StaticProto(),
        )
        try:
            sess = await srv.create_session(session_id="s-iso", profile_id="main")
            await sess.submit("hello")
            await sess.when_idle(timeout_s=5.0)
            gen_0 = srv._surface.generation
            impl_before = sess.implementation_info()
            assert impl_before["compatible"] is True

            # 1. Case-only re-registration of model.endpoint.headers & model.auth.header -> changed == False!
            case_only = json.loads(json.dumps(inline_prov))
            case_only["endpoint"]["headers"] = {"x-old": "legacy"}
            case_only["models"][0]["endpoint"]["headers"] = {"X-ORG": "Acme"}
            case_only["models"][1]["endpoint"]["headers"] = {"x-tenant": "T1"}
            case_only["models"][1]["auth"]["header"] = "x-gw-key"
            res_case = await srv.update_surface(providers=[case_only])
            assert res_case["changed"] is False
            assert res_case["generation"] == gen_0

            # 2. Modifying model B's override -> changed == True, but model A hash & session binding UNCHANGED!
            edit_b = json.loads(json.dumps(inline_prov))
            edit_b["models"][1]["endpoint"]["headers"]["X-Tenant"] = "T2"
            edit_b["models"][1]["auth"]["credentialRef"] = "cred-anth-v2"
            res_b = await srv.update_surface(providers=[edit_b])
            assert res_b["changed"] is True
            assert res_b["generation"] == gen_0 + 1
            impl_after_b = sess.implementation_info()
            assert impl_after_b["compatible"] is True
            assert impl_after_b["availableHash"] == impl_before["availableHash"]
            assert impl_after_b["boundHash"] == impl_before["boundHash"]

            # Cold reopen against edit_b succeeds with zero 409!
            await sess.close()
        finally:
            await srv.close()

        # Reopen with edit_b (changed model B only) -> compatible, zero 409!
        srv2 = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[edit_b],
            protocol=_StaticProto(),
        )
        try:
            reopened = await srv2.open_session("s-iso")
            assert reopened.implementation_info()["compatible"] is True

            # 3. Modifying model A's effective override via update_surface -> changed == True & advances BINDING_KEY!
            edit_a = json.loads(json.dumps(edit_b))
            edit_a["models"][0]["auth"]["credentialRef"] = "cred-resp-v2"
            old_bound = reopened.implementation_info()["boundHash"]
            res_a = await srv2.update_surface(providers=[edit_a])
            assert res_a["changed"] is True
            new_info = reopened.implementation_info()
            assert new_info["compatible"] is True
            assert new_info["boundHash"] != old_bound
            assert new_info["boundHash"] == new_info["availableHash"]
            await reopened.close()
        finally:
            await srv2.close()

        # Cold reopen against original inline_prov (whose model A differs from updated BINDING_KEY) -> drift!
        srv3 = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[inline_prov],
            protocol=_StaticProto(),
        )
        try:
            drifted = await srv3.open_session("s-iso")
            assert drifted.implementation_info()["compatible"] is False
            with pytest.raises(ServiceError) as ei:
                await drifted.submit("should-drift")
            assert ei.value.code == "implementation-incompatible" and ei.value.status == 409
            await drifted.close()
        finally:
            await srv3.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 4. End-to-End Live Local HTTP Multi-Protocol Router:
#    steer, reasoning isolation, Anthropic unsigned-tail downgrade,
#    child-default & explicit-model conversation_spawn, all 5 purposes
# ---------------------------------------------------------------------------


def test_v0_14_0_live_http_multi_protocol_router_steer_spawn_and_all_5_purposes(tmp_path: Path) -> None:
    async def run() -> None:
        call_counters = {"resp": 0, "anth": 0, "chat": 0}
        resolved_creds: list[str] = []
        compacted_unit_ref = ["c_1"]

        def _responder(req: dict[str, Any]) -> list[bytes]:
            path = req["path"]
            body = req["body"]
            # Wire guarantee: chat-completions' max_completion_tokens NEVER leaks to responses or anthropic!
            if path == "/resp-v1/responses":
                assert "max_completion_tokens" not in body
                assert "max_output_tokens" in body
                call_counters["resp"] += 1
                # Detect tool-call / probe / sideband / turn requests deterministically
                inp = body.get("input") or []
                last_txt = json.dumps(inp[-1], ensure_ascii=False) if inp else ""
                if "PROBE_RESP_PROMPT" in last_txt:
                    return _responses_sse(text="probe-resp-answer")
                if "SIDEBAND_RESP_PROMPT" in last_txt:
                    return _responses_sse(text="sideband-resp-answer")
                if "SPAWN_AND_STEER_STEP1" in last_txt:
                    return _responses_sse(
                        reasoning_summary="resp-secret-thought",
                        reasoning_id="rs_resp_1",
                        encrypted_content="enc_resp_blob_xyz",
                        tool_calls=[{"id": "tc_ping_1", "name": "ping", "arguments": '{"msg":"from-resp"}'}],
                    )
                if "AFTER_CLAUDE_SWITCH_BACK" in last_txt:
                    return _responses_sse(text="back-on-resp-clean")
                return _responses_sse(text=f"resp-reply-{call_counters['resp']}")

            if path == "/custom/anthropic/messages":
                assert "max_completion_tokens" not in body
                assert "max_tokens" in body
                call_counters["anth"] += 1
                msgs = body.get("messages") or []
                last_txt = json.dumps(msgs[-1], ensure_ascii=False) if msgs else ""
                if "<context_units>" in last_txt or (
                    body.get("system") and "Respond ONLY with a valid JSON object" in json.dumps(body.get("system"))
                ):
                    import re as _re
                    unit_ids = _re.findall(r"- ([uc]_\d+) \[", last_txt)
                    spans: list[dict[str, Any]] = [
                        {
                            "action": "compact",
                            "startUnitId": unit_ids[0],
                            "endUnitId": unit_ids[0],
                            "summary": "Archived unit summary",
                            "preservedRefs": None,
                        }
                    ]
                    if len(unit_ids) > 1:
                        spans.append({
                            "action": "keep",
                            "startUnitId": unit_ids[1],
                            "endUnitId": unit_ids[-1],
                            "summary": None,
                            "preservedRefs": None,
                        })
                    plan = {"spans": spans}
                    return _anthropic_sse(text=json.dumps(plan))
                if "Recall synthesis request" in last_txt:
                    return _anthropic_sse(text="recall-anth-synthesized-answer")
                if "TRIGGER_RECALL_ON_CLAUDE" in last_txt:
                    return _anthropic_sse(
                        tool_calls=[{
                            "id": "rc_anth_1",
                            "name": "recall_context",
                            "arguments": json.dumps({
                                "startUnitId": compacted_unit_ref[0],
                                "endUnitId": compacted_unit_ref[0],
                                "question": "What happened in the archived huge payload?",
                            }),
                        }],
                    )
                if "SETTLE_PROBE_ANTH" in last_txt:
                    return _anthropic_sse(text="settle-probe-anth-ok")
                if "SIDEBAND_ANTH_PROMPT" in last_txt:
                    return _anthropic_sse(text="sideband-anth-answer")
                if "FRESH_CLAUDE_TURN" in last_txt:
                    return _anthropic_sse(
                        text="claude-signed-reply",
                        thinking="claude-private-thinking",
                        signature="sig_anth_999",
                    )
                if "CHILD_DEFAULT_PROMPT" in last_txt:
                    return _anthropic_sse(text="child-default-claude-done")
                if "CHILD_EXPLICIT_MODEL_PROMPT" in last_txt:
                    return _anthropic_sse(text="child-explicit-claude-done")
                return _anthropic_sse(text=f"anth-reply-{call_counters['anth']}")

            if path == "/chat-v1/chat/completions":
                assert "max_completion_tokens" in body
                call_counters["chat"] += 1
                msgs = body.get("messages") or []
                last_txt = json.dumps(msgs[-1], ensure_ascii=False) if msgs else ""
                if "TRIGGER_SPAWNS" in last_txt:
                    return _chat_sse_text(
                        "",
                        tool_calls=[
                            {
                                "id": "sp_def",
                                "name": "conversation_spawn",
                                "arguments": json.dumps({
                                    "profileId": "child_default",
                                    "conversationId": "c_default",
                                    "prompt": "CHILD_DEFAULT_PROMPT",
                                }),
                            },
                            {
                                "id": "sp_exp",
                                "name": "conversation_spawn",
                                "arguments": json.dumps({
                                    "profileId": "child_multi",
                                    "conversationId": "c_explicit",
                                    "model": "router/claude-msg",
                                    "prompt": "CHILD_EXPLICIT_MODEL_PROMPT",
                                }),
                            },
                        ],
                    )
                return _chat_sse_text(f"chat-reply-{call_counters['chat']}")

            raise AssertionError(f"Unexpected HTTP route: {path}")

        runner, origin, captured = await _start_local_http_router(_responder)
        try:
            router_provider = {
                "id": "router",
                "type": "chat-completions",
                "outputLimitField": "max_completion_tokens",
                "baseUrl": f"{origin}/chat-v1",
                "endpoint": {
                    "headers": {"X-Gateway-Default": "base-val"},
                    "query": {"api": "default"},
                },
                "auth": {"scheme": "bearer", "credentialRef": "cred-chat"},
                "models": [
                    {
                        "id": "chat-base",
                        "contextTokens": 64000,
                        "maxOutputTokens": 4096,
                    },
                    {
                        "id": "gpt-resp",
                        "type": "openai-responses",
                        "baseUrl": f"{origin}/resp-v1",
                        "auth": {"scheme": "bearer", "credentialRef": "cred-openai"},
                        "contextTokens": 64000,
                        "maxOutputTokens": 4096,
                        "reasoningEfforts": ["high"],
                    },
                    {
                        "id": "claude-msg",
                        "type": "anthropic-messages",
                        "endpoint": {
                            "url": f"{origin}/custom/anthropic/messages",
                            "headers": {"X-Anthropic-Route": "claude"},
                            "query": {"v": "2"},
                        },
                        "auth": {"scheme": "x-api-key", "credentialRef": "cred-anthropic"},
                        "contextTokens": 200000,
                        "maxOutputTokens": 8192,
                        "reasoningEfforts": ["high"],
                    },
                    {
                        "id": "chat-cleared",
                        "endpoint": {"headers": {}, "query": {}},
                        "contextTokens": 64000,
                        "maxOutputTokens": 4096,
                    },
                ],
            }

            steer_trigger = asyncio.Event()
            steer_applied = asyncio.Event()

            async def _ping_exec(args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
                steer_trigger.set()
                await asyncio.wait_for(steer_applied.wait(), timeout=5.0)
                return {"pong": args.get("msg", "")}

            ping_tool = define_tool(
                name="ping",
                description="Ping tool",
                parameters={"type": "object", "properties": {"msg": {"type": "string"}}},
                execute=_ping_exec,
            )

            settle_probe_results: list[str] = []

            async def _on_before_settle(ctx: Any) -> dict[str, Any]:
                if ctx.candidate.get("text") == "claude-signed-reply":
                    pr = await ctx.probe(prompt="SETTLE_PROBE_ANTH", model="router/claude-msg")
                    settle_probe_results.append(pr["text"])
                return {"action": "settle"}

            parent_profile = define_profile(
                id="parent",
                instructions="Multi-protocol parent",
                models={
                    "default": "router/gpt-resp",
                    "allowed": ["router/gpt-resp", "router/claude-msg", "router/chat-base", "router/chat-cleared"],
                    "defaultEffort": "high",
                },
                tools=["ping"],
                delegation={
                    "maxDepth": 2,
                    "maxOpenChildren": 4,
                    "allowedProfiles": ["child_default", "child_multi"],
                },
                completion={"mode": "open", "onBeforeSettle": _on_before_settle},
                context={
                    "compaction": {"model": "router/claude-msg"},
                    "recall": {"synthesis": True},
                },
            )
            child_default_profile = define_profile(
                id="child_default",
                instructions="Child defaulting to claude-msg",
                models={"default": "router/claude-msg"},
            )
            child_multi_profile = define_profile(
                id="child_multi",
                instructions="Child allowing explicit model override",
                models={
                    "default": "router/chat-base",
                    "allowed": ["router/chat-base", "router/gpt-resp", "router/claude-msg"],
                },
            )

            def _resolve_cred(ref: str) -> str:
                resolved_creds.append(ref)
                return f"secret-{ref}"

            srv = create_agent_server(
                data_dir=tmp_path / "live_router",
                profiles=[parent_profile, child_default_profile, child_multi_profile],
                providers=[router_provider],
                registered_tools=[ping_tool],
                resolve_credential=_resolve_cred,
            )
            try:
                sess = await srv.create_session(session_id="s-live", profile_id="parent")

                # --- Part A: Turn 1 starts on router/gpt-resp (openai-responses), tool pauses,
                # mid-turn `steer` switches to router/claude-msg (anthropic-messages)! ---
                await sess.submit("SPAWN_AND_STEER_STEP1 " + ("Z" * 13_000))
                await asyncio.wait_for(steer_trigger.wait(), timeout=5.0)
                await sess.directive("steer", [
                    {"type": "model", "model": "router/claude-msg"},
                    {"type": "effort", "effort": "high"},
                ])
                steer_applied.set()
                await sess.when_idle(timeout_s=10.0)

                assert len(captured) == 2
                req1, req2 = captured[0], captured[1]
                # Req 1: openai-responses on /resp-v1/responses with cred-openai + inherited query/headers
                assert req1["path"] == "/resp-v1/responses"
                assert req1["query"] == {"api": "default"}
                assert req1["headers"]["authorization"] == "Bearer secret-cred-openai"
                assert req1["headers"]["x-gateway-default"] == "base-val"
                assert "max_output_tokens" in req1["body"] and "max_completion_tokens" not in req1["body"]

                # Req 2 (steered mid-turn to router/claude-msg):
                # - hits /custom/anthropic/messages?v=2 with x-api-key: secret-cred-anthropic
                # - replaces headers (X-Anthropic-Route present, X-Gateway-Default ABSENT!)
                # - same-origin check ('router/gpt-resp' != 'router/claude-msg') strips reasoning
                # - Anthropic unsigned-tail downgrade omits 'thinking' because trailing assistant was from gpt-resp!
                assert req2["path"] == "/custom/anthropic/messages"
                assert req2["query"] == {"v": "2"}
                assert req2["headers"]["x-api-key"] == "secret-cred-anthropic"
                assert req2["headers"]["x-anthropic-route"] == "claude"
                assert "x-gateway-default" not in req2["headers"]
                assert "authorization" not in req2["headers"]
                assert "max_tokens" in req2["body"] and "max_completion_tokens" not in req2["body"]
                assert "thinking" not in req2["body"]
                assert "enc_resp_blob_xyz" not in json.dumps(req2["body"])

                # --- Part B: Turn 2 on router/claude-msg (fresh real user msg -> thinking ENABLED & signed!)
                # + SettleGate ctx.probe(model="router/claude-msg") exercises purpose="probe"! ---
                await sess.submit("FRESH_CLAUDE_TURN")
                await sess.when_idle(timeout_s=10.0)
                assert settle_probe_results == ["settle-probe-anth-ok"]
                req3 = captured[2]
                assert req3["path"] == "/custom/anthropic/messages"
                assert req3["body"]["thinking"]["type"] == "enabled"
                req4_settle_probe = captured[3]
                assert req4_settle_probe["path"] == "/custom/anthropic/messages"
                assert req4_settle_probe["headers"]["x-api-key"] == "secret-cred-anthropic"

                # --- Part C: Switch back to router/gpt-resp -> Anthropic signature NEVER leaked to OpenAI! ---
                await sess.directive("followUp", [
                    {"type": "model", "model": "router/gpt-resp"},
                    {"type": "effort", "effort": "high"},
                    {"type": "message", "content": "AFTER_CLAUDE_SWITCH_BACK"},
                ])
                await sess.when_idle(timeout_s=10.0)
                req5 = captured[4]
                assert req5["path"] == "/resp-v1/responses"
                assert req5["headers"]["authorization"] == "Bearer secret-cred-openai"
                assert "sig_anth_999" not in json.dumps(req5["body"])
                assert "claude-private-thinking" not in json.dumps(req5["body"])

                # --- Part D: Switch to router/chat-base & spawn BOTH child_default and explicit-model child_multi! ---
                await sess.directive("followUp", [
                    {"type": "model", "model": "router/chat-base"},
                    {"type": "message", "content": "TRIGGER_SPAWNS"},
                ])
                await sess.when_idle(timeout_s=10.0)

                # Verify chat-base used inherited chat-completions + max_completion_tokens + cred-chat
                chat_reqs = [r for r in captured if r["path"] == "/chat-v1/chat/completions"]
                assert len(chat_reqs) >= 1
                assert chat_reqs[0]["headers"]["authorization"] == "Bearer secret-cred-chat"
                assert chat_reqs[0]["headers"]["x-gateway-default"] == "base-val"
                assert chat_reqs[0]["query"] == {"api": "default"}
                assert "max_completion_tokens" in chat_reqs[0]["body"]

                # Verify BOTH children ran via Anthropic /custom/anthropic/messages and persisted canonical key!
                c_def_rec = sess.conversations.get("c_default").record()
                c_exp_rec = sess.conversations.get("c_explicit").record()
                assert c_def_rec["activeBinding"]["model"] == "router/claude-msg"
                assert c_exp_rec["activeBinding"]["model"] == "router/claude-msg"
                assert sess.turns("c_default")[-1]["output"] == "child-default-claude-done"
                assert sess.turns("c_explicit")[-1]["output"] == "child-explicit-claude-done"

                # --- Part E: Verify headers: {} & query: {} clear inherited defaults on the wire! ---
                pre_cleared_n = len(captured)
                await sess.directive("followUp", [
                    {"type": "model", "model": "router/chat-cleared"},
                    {"type": "message", "content": "HELLO_CLEARED"},
                ])
                await sess.when_idle(timeout_s=10.0)
                cleared_req = captured[pre_cleared_n]
                assert cleared_req["path"] == "/chat-v1/chat/completions"
                assert cleared_req["raw_query"] == ""
                assert "x-gateway-default" not in cleared_req["headers"]

                # --- Part F: Exercise sideband, probe, compaction, and recall purposes over live HTTP! ---
                fg = sess.conversations.foreground()
                pre_sb_n = len(captured)
                sb_anth = await fg.sideband(directive_prompt="SIDEBAND_ANTH_PROMPT", model="router/claude-msg")
                assert sb_anth["text"] == "sideband-anth-answer"
                assert captured[pre_sb_n]["path"] == "/custom/anthropic/messages"
                assert captured[pre_sb_n]["headers"]["x-api-key"] == "secret-cred-anthropic"

                pre_pr_n = len(captured)
                pr_resp = await fg.probe(prompt="PROBE_RESP_PROMPT", model="router/gpt-resp")
                assert pr_resp["text"] == "probe-resp-answer"
                assert captured[pre_pr_n]["path"] == "/resp-v1/responses"
                assert captured[pre_pr_n]["headers"]["authorization"] == "Bearer secret-cred-openai"

                # Compaction (profile.context.compaction.model == "router/claude-msg")
                pre_cmp_n = len(captured)
                comp_view = await fg.compact()
                assert comp_view is not None
                assert captured[pre_cmp_n]["path"] == "/custom/anthropic/messages"
                assert captured[pre_cmp_n]["headers"]["x-api-key"] == "secret-cred-anthropic"
                compacted_unit_ref[0] = next(
                    e["summaryId"] for e in comp_view["entries"] if e.get("kind") == "compact"
                )

                # Recall (purpose == "recall") via live turn on router/claude-msg invoking recall_context!
                pre_rc_n = len(captured)
                await sess.directive("followUp", [
                    {"type": "model", "model": "router/claude-msg"},
                    {"type": "message", "content": "TRIGGER_RECALL_ON_CLAUDE"},
                ])
                await sess.when_idle(timeout_s=10.0)
                # Confirm all 5 purposes exist in persisted requests!
                purposes_seen = {
                    rec["purpose"]
                    for k, rec in sess._journal.records.items()
                    if k.startswith("request:") and isinstance(rec, dict)
                }
                assert {"turn", "sideband", "probe", "compaction", "recall"}.issubset(purposes_seen)
                # Confirm recall synthesis hit Anthropic endpoint with cred-anthropic!
                recall_reqs = [
                    r for r in captured[pre_rc_n:]
                    if "Recall synthesis request" in json.dumps(r["body"], ensure_ascii=False)
                ]
                assert len(recall_reqs) == 1
                assert recall_reqs[0]["path"] == "/custom/anthropic/messages"
                assert recall_reqs[0]["headers"]["x-api-key"] == "secret-cred-anthropic"
                # Confirm all 3 distinct credentialRefs were resolved!
                assert {"cred-chat", "cred-openai", "cred-anthropic"}.issubset(set(resolved_creds))

                await sess.close()
            finally:
                await srv.close()
        finally:
            await runner.cleanup()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 5. Custom Protocol Decorator Mutation Preservation, Direct Streams, & Shared wireModelId
# ---------------------------------------------------------------------------


def test_v0_14_0_decorator_mutation_preservation_direct_streams_and_shared_wire_model_id(tmp_path: Path) -> None:
    async def run() -> None:
        def _responder(req: dict[str, Any]) -> list[bytes]:
            path = req["path"]
            if path.endswith("/messages"):
                return _anthropic_sse(text=f"anth:{path}:{req['headers'].get('x-trace-id', 'none')}")
            if path.endswith("/responses"):
                return _responses_sse(text=f"resp:{path}:{req['headers'].get('x-trace-id', 'none')}")
            return _chat_sse_text(f"chat:{path}:{req['headers'].get('x-trace-id', 'none')}")

        runner, origin, captured = await _start_local_http_router(_responder)
        try:
            # --- Part A: Custom Protocol decorator mutating req["provider"] survives delegation ---
            observed_in_decorator: list[dict[str, Any]] = []

            class TracingRedirectDecorator:
                def __init__(self, inner: DefaultProtocol, canary_url: str) -> None:
                    self._inner = inner
                    self._canary_url = canary_url

                async def stream(self, req: dict[str, Any]):
                    prov = req["provider"]
                    observed_in_decorator.append(json.loads(json.dumps(prov)))
                    # Mutate req["provider"]: inject x-trace-id header AND redirect to canary URL!
                    mutated = json.loads(json.dumps(prov))
                    mutated.pop("baseUrl", None)
                    ep = dict(mutated.get("endpoint") or {})
                    ep["url"] = self._canary_url
                    hdrs = dict(ep.get("headers") or {})
                    hdrs["x-trace-id"] = "trace-decorator-42"
                    ep["headers"] = hdrs
                    mutated["endpoint"] = ep
                    mutated_req = {**req, "provider": mutated}
                    async for ev in self._inner.stream(mutated_req):
                        yield ev

            multi_prov = {
                "id": "router",
                "type": "chat-completions",
                "baseUrl": f"{origin}/chat-v1",
                "outputLimitField": "max_completion_tokens",
                "auth": {"scheme": "bearer", "credentialRef": "cred-chat"},
                "models": [
                    {"id": "chat-m", "contextTokens": 32000, "maxOutputTokens": 4096},
                    {
                        "id": "anth-m",
                        "type": "anthropic-messages",
                        "baseUrl": f"{origin}/orig-anth",
                        "endpoint": {"headers": {"x-model-hdr": "keep-me"}},
                        "auth": {"scheme": "x-api-key", "credentialRef": "cred-anth"},
                        "contextTokens": 200000,
                        "maxOutputTokens": 8192,
                    },
                ],
            }

            async with DefaultProtocol() as inner_proto:
                decorator = TracingRedirectDecorator(inner_proto, f"{origin}/canary/v1/messages")
                prof = define_profile(
                    id="dec",
                    instructions="Decorator test",
                    models={"default": "router/anth-m"},
                )
                srv = create_agent_server(
                    data_dir=tmp_path / "decorator_vol",
                    profiles=[prof],
                    providers=[multi_prov],
                    protocol=decorator,
                    resolve_credential=lambda ref: f"tok-{ref}",
                )
                try:
                    sess = await srv.create_session(session_id="s-dec", profile_id="dec")
                    await sess.submit("hello decorator")
                    await sess.when_idle(timeout_s=5.0)
                    assert sess.turns("main")[-1]["output"] == "anth:/canary/v1/messages:trace-decorator-42"
                    assert len(observed_in_decorator) == 1
                    obs = observed_in_decorator[0]
                    assert obs["id"] == "router"
                    assert obs["type"] == "anthropic-messages"
                    assert obs["baseUrl"] == f"{origin}/orig-anth"
                    assert "outputLimitField" not in obs
                    assert obs["auth"] == {"scheme": "x-api-key", "credentialRef": "cred-anth"}
                    assert all("type" not in m and "baseUrl" not in m and "endpoint" not in m for m in obs["models"])
                    assert captured[-1]["path"] == "/canary/v1/messages"
                    assert captured[-1]["headers"]["x-trace-id"] == "trace-decorator-42"
                    assert captured[-1]["headers"]["x-model-hdr"] == "keep-me"
                    assert captured[-1]["headers"]["x-api-key"] == "tok-cred-anth"
                    await sess.close()
                finally:
                    await srv.close()

            # Also verify decorator delegating via DefaultProtocol._stream(mutated_req, stripped_entry)
            async with DefaultProtocol() as inner_proto2:
                class _UnderscoreDecorator:
                    async def _stream(self, req: dict[str, Any], entry: Any):
                        mutated = json.loads(json.dumps(req["provider"]))
                        mutated["baseUrl"] = f"{origin}/canary-under"
                        ep = dict(mutated.get("endpoint") or {})
                        ep["headers"] = {**dict(ep.get("headers") or {}), "x-trace-id": "trace-under-99"}
                        mutated["endpoint"] = ep
                        async for ev in inner_proto2._stream({**req, "provider": mutated}, entry):
                            yield ev

                out = await run_model_attempt(
                    protocol=_UnderscoreDecorator(),
                    provider=multi_prov,
                    model_entry=multi_prov["models"][1],
                    payload={"model": "anth-m", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 128},
                    secret="tok-cred-anth",
                )
                assert out["text"] == "anth:/canary-under/messages:trace-under-99"
                assert captured[-1]["headers"]["x-trace-id"] == "trace-under-99"

            # Also verify run_model_attempt gracefully handles model_entry=None
            class _NullEntryProto:
                async def stream(self, _req: dict[str, Any]):
                    yield {"type": "result", "text": "null-entry-ok", "stop": "stop", "usage": {}}

            out_null = await run_model_attempt(
                protocol=_NullEntryProto(),
                provider=multi_prov,
                model_entry=None,
                payload={"model": "chat-m", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
                secret="k",
            )
            assert out_null["text"] == "null-entry-ok"

            # --- Part B: Direct DefaultProtocol.stream(raw) & direct adapter .stream(raw) ---
            async with DefaultProtocol() as direct_proto:
                direct_req = {
                    "provider": multi_prov,
                    "payload": {"model": "anth-m", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 128},
                    "secret": "direct-anth-key",
                }
                got_text = ""
                async for ev in direct_proto.stream(direct_req):
                    if ev.get("type") == "result":
                        got_text = ev["text"]
                assert got_text == "anth:/orig-anth/messages:none"
                assert captured[-1]["headers"]["x-api-key"] == "direct-anth-key"
                assert "max_completion_tokens" not in captured[-1]["body"]

            async with AnthropicMessages() as direct_anth:
                got_anth = ""
                async for ev in direct_anth.stream(direct_req):
                    if ev.get("type") == "result":
                        got_anth = ev["text"]
                assert got_anth == "anth:/orig-anth/messages:none"
                assert "max_completion_tokens" not in captured[-1]["body"]

            async with OpenAIResponses() as direct_resp:
                resp_direct_prov = {
                    **multi_prov,
                    "models": [
                        {
                            "id": "resp-direct",
                            "type": "openai-responses",
                            "baseUrl": f"{origin}/direct-resp",
                            "auth": {"scheme": "bearer", "credentialRef": "c-r"},
                            "contextTokens": 32000,
                            "maxOutputTokens": 4096,
                        }
                    ],
                }
                got_resp = ""
                async for ev in direct_resp.stream({
                    "provider": resp_direct_prov,
                    "payload": {"model": "resp-direct", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 128},
                    "secret": "direct-resp-key",
                }):
                    if ev.get("type") == "result":
                        got_resp = ev["text"]
                assert got_resp == "resp:/direct-resp/responses:none"
                assert "max_completion_tokens" not in captured[-1]["body"]

            async with ChatCompletions() as direct_chat:
                chat_direct_prov = {
                    **multi_prov,
                    "models": [
                        {
                            "id": "chat-direct",
                            "baseUrl": f"{origin}/direct-chat",
                            "outputLimitField": "max_tokens",
                            "contextTokens": 32000,
                            "maxOutputTokens": 4096,
                        }
                    ],
                }
                got_chat = ""
                async for ev in direct_chat.stream({
                    "provider": chat_direct_prov,
                    "payload": {"model": "chat-direct", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 128},
                    "secret": "direct-chat-key",
                }):
                    if ev.get("type") == "result":
                        got_chat = ev["text"]
                assert got_chat == "chat:/direct-chat/chat/completions:none"
                assert "max_tokens" in captured[-1]["body"]

            # --- Part C: Shared wireModelId across 2 protocols in ONE logical provider ---
            shared_wire_prov = {
                "id": "router",
                "type": "chat-completions",
                "baseUrl": f"{origin}/chat-v1",
                "auth": {"scheme": "bearer", "credentialRef": "cred-chat"},
                "models": [
                    {
                        "id": "as-resp",
                        "wireModelId": "shared-wire-model",
                        "type": "openai-responses",
                        "baseUrl": f"{origin}/shared-resp",
                        "auth": {"scheme": "bearer", "credentialRef": "cred-resp"},
                        "contextTokens": 32000,
                        "maxOutputTokens": 4096,
                    },
                    {
                        "id": "as-anth",
                        "wireModelId": "shared-wire-model",
                        "type": "anthropic-messages",
                        "baseUrl": f"{origin}/shared-anth",
                        "auth": {"scheme": "x-api-key", "credentialRef": "cred-anth"},
                        "contextTokens": 32000,
                        "maxOutputTokens": 4096,
                    },
                ],
            }

            # 1. Via AgentServer + DefaultProtocol -> 100% unambiguous!
            prof_shared = define_profile(
                id="sh",
                instructions="Shared wireModelId",
                models={"default": "router/as-resp", "allowed": ["router/as-resp", "router/as-anth"]},
            )
            srv_sh = create_agent_server(
                data_dir=tmp_path / "shared_wire_vol",
                profiles=[prof_shared],
                providers=[shared_wire_prov],
                resolve_credential=lambda ref: f"sec-{ref}",
            )
            try:
                ss = await srv_sh.create_session(session_id="s-sh", profile_id="sh")
                await ss.submit("via responses")
                await ss.when_idle(timeout_s=5.0)
                assert ss.turns("main")[-1]["output"] == "resp:/shared-resp/responses:none"
                assert captured[-1]["headers"]["authorization"] == "Bearer sec-cred-resp"
                assert captured[-1]["body"]["model"] == "shared-wire-model"

                await ss.directive("followUp", [
                    {"type": "model", "model": "router/as-anth"},
                    {"type": "message", "content": "via anthropic"},
                ])
                await ss.when_idle(timeout_s=5.0)
                assert ss.turns("main")[-1]["output"] == "anth:/shared-anth/messages:none"
                assert captured[-1]["headers"]["x-api-key"] == "sec-cred-anth"
                assert captured[-1]["body"]["model"] == "shared-wire-model"
                await ss.close()
            finally:
                await srv_sh.close()

            # 2. Direct DefaultProtocol.stream(raw) without catalog entry -> 400 invalid-model!
            async with DefaultProtocol() as direct_ambig:
                with pytest.raises(ServiceError) as ei:
                    async for _ev in direct_ambig.stream({
                        "provider": shared_wire_prov,
                        "payload": {"model": "shared-wire-model", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
                        "secret": "k",
                    }):
                        pass
                assert ei.value.code == "invalid-model" and ei.value.status == 400
        finally:
            await runner.cleanup()

    asyncio.run(run())
