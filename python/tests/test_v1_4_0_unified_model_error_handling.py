"""v1.4.0 Unified Model Error Handling: Layer 1a (SSE provider_protocol_error),
Layer 1b (UpstreamRawError zero-barrier passthrough), and Layer 2 (model_error_policy).
"""

from __future__ import annotations

from collections.abc import Mapping
import asyncio
from dataclasses import FrozenInstanceError
import functools
import json
from pathlib import Path
import re
import time
from types import MappingProxyType
from typing import Any
import warnings

import pytest

import solaris_agent
from solaris_agent import (
    DEFAULT_MODEL_ERROR_POLICY,
    DefaultModelErrorDecision,
    DefaultProtocol,
    ModelError,
    ModelErrorContext,
    ModelErrorDecision,
    ModelErrorSnapshot,
    ProxyConfig,
    ServiceError,
    UpstreamRawError,
    create_agent_server,
    create_skill_loader,
    define_profile,
    define_tool,
)
from solaris_agent.llm import (
    INVALID_STREAM_REASONS,
    RETRYABLE_MODEL_CODES,
    TRANSPORT_SOURCES,
    ChatCompletions,
    OpenAIResponses,
    AnthropicMessages,
    public_diagnostics,
)
from solaris_agent.llm.transport_diagnostics import MAX_RAW_BODY_BYTES, format_raw_cause, scrub_url_credentials
from solaris_agent.observation.indexed_reads import MODEL_RETRYABLE_MAP, model_retryable
from solaris_agent.runtime.model_error_policy import evaluate_model_error_policy
from solaris_agent.surface.snapshot import IN_COMMIT_LOCK_SESSIONS


# ============================================================================
# Helpers
# ============================================================================


async def _start_raw_http_server(handler):
    async def _conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            length = 0
            for line in head.split(b"\r\n"):
                if line.lower().startswith(b"content-length:"):
                    length = int(line.split(b":", 1)[1].strip())
                    break
            body = await reader.readexactly(length) if length > 0 else b""
            await handler(head, body, reader, writer)
        except (
            asyncio.CancelledError,
            asyncio.IncompleteReadError,
            BrokenPipeError,
            ConnectionResetError,
            ConnectionAbortedError,
        ):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                pass

    server = await asyncio.start_server(_conn, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    return server, f"http://127.0.0.1:{port}/v1"


def _http_response(
    status: int,
    reason: str,
    body: bytes,
    *,
    content_type: str = "application/json",
    extra_headers: list[str] | None = None,
) -> bytes:
    headers = [
        f"HTTP/1.1 {status} {reason}",
        f"Content-Type: {content_type}",
        f"Content-Length: {len(body)}",
        "Connection: close",
    ]
    if extra_headers:
        headers.extend(extra_headers)
    return ("\r\n".join(headers) + "\r\n\r\n").encode("ascii") + body


def _make_provider(base_url: str = "https://api.example.invalid/v1", proto_type: str = "chat-completions") -> dict[str, Any]:
    return {
        "id": "prov",
        "type": proto_type,
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "api-key"},
        "models": [{"id": "m", "contextTokens": 32_000, "maxOutputTokens": 1024}],
    }


def _chat_sse_reply(text: str, *, prompt_tokens: int = 10, completion_tokens: int = 5) -> bytes:
    c1 = json.dumps(
        {"choices": [{"index": 0, "delta": {"content": text}, "finish_reason": None}]},
        separators=(",", ":"),
    )
    c2 = json.dumps(
        {
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": completion_tokens},
        },
        separators=(",", ":"),
    )
    return f"data: {c1}\n\ndata: {c2}\n\ndata: [DONE]\n\n".encode("utf-8")


def _responses_sse_reply(text: str) -> bytes:
    e1 = json.dumps({"type": "response.output_text.delta", "output_index": 0, "content_index": 0, "delta": text}, separators=(",", ":"))
    e2 = json.dumps(
        {
            "type": "response.completed",
            "response": {
                "status": "completed",
                "output": [],
                "usage": {"input_tokens": 10, "output_tokens": 5},
            },
        },
        separators=(",", ":"),
    )
    return f"data: {e1}\n\ndata: {e2}\n\n".encode("utf-8")


def _anthropic_sse_reply(text: str) -> bytes:
    frames = [
        {"type": "message_start", "message": {"usage": {"input_tokens": 10}}},
        {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
        {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": text}},
        {"type": "content_block_stop", "index": 0},
        {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 5}},
        {"type": "message_stop"},
    ]
    return "".join(f"data: {json.dumps(f, separators=(',', ':'))}\n\n" for f in frames).encode("utf-8")


def _sse_reply_for(proto_type: str, text: str) -> bytes:
    if proto_type == "openai-responses":
        return _responses_sse_reply(text)
    if proto_type == "anthropic-messages":
        return _anthropic_sse_reply(text)
    return _chat_sse_reply(text)


async def _drain_watch(watch) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    while watch._queue:
        out.append(await watch.__anext__())
    return out


class _ScriptedProto:
    def __init__(self, script: list[Any]) -> None:
        self._script = list(script)
        self.calls: list[dict[str, Any]] = []

    async def stream(self, req: dict[str, Any]):
        self.calls.append(req)
        item = self._script.pop(0) if self._script else {"text": "default-ok", "stop": "stop"}
        if callable(item):
            item = item(req)
        if isinstance(item, BaseException):
            raise item
        if isinstance(item, list):
            for ev in item:
                if isinstance(ev, BaseException):
                    raise ev
                if callable(ev):
                    res = ev()
                    if asyncio.iscoroutine(res):
                        await res
                    continue
                yield ev
            return
        text = item.get("text", "")
        yield {
            "type": "result",
            "text": text,
            "blocks": [{"type": "text", "text": text}] if text else [],
            "stop": item.get("stop", "stop"),
            **({"toolCalls": item["toolCalls"]} if item.get("toolCalls") else {}),
            "usage": item.get("usage", {"input": 10, "output": 5}),
            "finalFields": item.get("finalFields", ["input", "output"]),
        }


# ============================================================================
# 1. Public Exports & Closed Enumerations Invariance
# ============================================================================


def test_v1_4_0_public_exports_and_closed_enumerations_invariance() -> None:
    expected_exports = (
        "DEFAULT_MODEL_ERROR_POLICY",
        "DefaultModelErrorAction",
        "DefaultModelErrorDecision",
        "ModelErrorAction",
        "ModelErrorContext",
        "ModelErrorDecision",
        "ModelErrorPolicy",
        "ModelErrorPolicyResolver",
        "ModelErrorPurpose",
        "ModelErrorSnapshot",
        "ModelProtocol",
        "UpstreamRawError",
    )
    for sym in expected_exports:
        assert sym in solaris_agent.__all__, f"missing export in __all__: {sym}"
        assert hasattr(solaris_agent, sym), f"missing attribute on solaris_agent: {sym}"

    assert DEFAULT_MODEL_ERROR_POLICY == "default"
    assert ModelErrorDecision.default() == ModelErrorDecision(action="default", delay_ms=None)
    assert ModelErrorDecision.retry() == ModelErrorDecision(action="retry", delay_ms=None)
    assert ModelErrorDecision.retry(250) == ModelErrorDecision(action="retry", delay_ms=250)
    assert ModelErrorDecision.compact_and_retry() == ModelErrorDecision(action="compact_and_retry", delay_ms=None)
    assert ModelErrorDecision.fail() == ModelErrorDecision(action="fail", delay_ms=None)

    # Strictly unchanged closed enumerations (4 / 11 / 7 / 16)
    assert RETRYABLE_MODEL_CODES == frozenset({
        "transport",
        "rate-limit",
        "incomplete-stream",
        "stream-idle-timeout",
    })
    assert len(RETRYABLE_MODEL_CODES) == 4
    assert len(MODEL_RETRYABLE_MAP) == 15
    assert sum(1 for v in MODEL_RETRYABLE_MAP.values() if v is True) == 4
    assert sum(1 for v in MODEL_RETRYABLE_MAP.values() if v is False) == 11
    assert model_retryable("invalid-model-error-policy") is None
    assert len(TRANSPORT_SOURCES) == 7
    assert len(INVALID_STREAM_REASONS) == 16


# ============================================================================
# 2. Layer 1a: E2E SSE provider_protocol_error Recovery, Mid-Stream, Exhaustion, Stop & Exclusions
# ============================================================================


@pytest.mark.parametrize("proto_type", ["chat-completions", "openai-responses", "anthropic-messages"])
def test_v1_4_0_layer1a_e2e_provider_protocol_error_recovery_and_exclusions(
    tmp_path: Path, proto_type: str
) -> None:
    async def run() -> None:
        # 1) Pre-delta recovery for type, error_type, string code, and flat envelope
        frames = [
            json.dumps({"error": {"type": "provider_protocol_error", "message": "Provider returned an invalid or incomplete event stream."}}),
            json.dumps({"error": {"error_type": "provider_protocol_error", "message": "stream reset"}}),
            json.dumps({"error": {"code": "provider_protocol_error", "message": "stream reset"}}),
            json.dumps({"type": "error", "code": "provider_protocol_error", "message": "flat reset"}),
        ]
        responses: list[bytes] = []
        for idx_f, f in enumerate(frames):
            responses.append(
                _http_response(200, "OK", f"data: {f}\n\n".encode("utf-8"), content_type="text/event-stream")
            )
            responses.append(
                _http_response(200, "OK", _sse_reply_for(proto_type, f"ok-{idx_f}"), content_type="text/event-stream")
            )

        cursor = 0

        async def _handler(_h, _b, _r, writer):
            nonlocal cursor
            writer.write(responses[cursor])
            cursor += 1
            await writer.drain()

        http_srv, base_url = await _start_raw_http_server(_handler)
        proto = DefaultProtocol()
        prof = define_profile(
            id="p",
            instructions="Layer 1a E2E",
            models={"default": "prov/m"},
            limits={"modelRetry": {"maxAttempts": 2, "initialDelayMs": 0, "maxDelayMs": 0}},
        )
        srv = create_agent_server(
            data_dir=tmp_path / f"l1a_{proto_type}",
            profiles=[prof],
            providers=[_make_provider(base_url, proto_type)],
            protocol=proto,
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            sess = await srv.create_session(profile_id="p")
            for idx_f in range(len(frames)):
                await sess.submit(f"turn-{idx_f}")
                await sess.when_idle(timeout_s=5.0)
                t = sess.turns("main")[-1]
                assert t["status"] == "completed" and t["output"] == f"ok-{idx_f}"

            assert cursor == len(frames) * 2
            failed_atts = [
                v for k, v in sess._journal.records.items()
                if k.startswith("attempt:") and v.get("status") == "failed"
            ]
            assert len(failed_atts) == len(frames)
            for att in failed_atts:
                assert att["error"]["code"] == "transport"
                assert att["error"]["details"]["transport"]["source"] == "sse-error-token"
                up = att["error"]["details"]["upstream"]
                assert up.get("type") == "provider_protocol_error" or up.get("code") == "provider_protocol_error"
            await sess.close()
        finally:
            await srv.close()
            await proto.close()
            http_srv.close()
            await http_srv.wait_closed()

    asyncio.run(run())


def test_v1_4_0_layer1a_mid_stream_recovery_exhaustion_policy_fail_and_backoff_stop(tmp_path: Path) -> None:
    async def run() -> None:
        tool_exec_count = 0

        def _count_tool(args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            nonlocal tool_exec_count
            tool_exec_count += 1
            return {"count": tool_exec_count, "v": args["v"]}

        counter_tool = define_tool(
            name="count_once",
            description="Counts executions",
            parameters={"type": "object", "required": ["v"], "properties": {"v": {"type": "string"}}},
            execute=_count_tool,
        )

        # Step 1: tool call; Step 2 attempt 1: delta + usage + provider_protocol_error; Step 2 attempt 2: final reply
        tc_sse = (
            "data: "
            + json.dumps({
                "choices": [{
                    "index": 0,
                    "delta": {"tool_calls": [{"index": 0, "id": "call_1", "type": "function", "function": {"name": "count_once", "arguments": '{"v":"a"}'}}]},
                    "finish_reason": None,
                }]
            })
            + "\n\ndata: "
            + json.dumps({"choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}], "usage": {"prompt_tokens": 5, "completion_tokens": 4}})
            + "\n\ndata: [DONE]\n\n"
        ).encode("utf-8")
        mid_fail_sse = (
            "data: "
            + json.dumps({"choices": [{"index": 0, "delta": {"content": "BROKEN_DRAFT_"}, "finish_reason": None}]})
            + "\n\ndata: "
            + json.dumps({"choices": [], "usage": {"prompt_tokens": 20}})
            + "\n\ndata: "
            + json.dumps({"error": {"type": "provider_protocol_error", "message": "Provider returned an invalid or incomplete event stream."}})
            + "\n\n"
        ).encode("utf-8")
        clean_reply_sse = _chat_sse_reply("FINAL_CLEAN_ANSWER", prompt_tokens=22, completion_tokens=8)

        # Plus: persistent failures (exhausted), and excluded inputs (prose-only, api_error, embedded 401, malformed JSON, EOF, 200 non-SSE)
        sse_ppe = ("data: " + json.dumps({"error": {"type": "provider_protocol_error", "message": "broken"}}) + "\n\n").encode("utf-8")
        queue = [
            # Turn 1: tool -> mid-stream fail -> clean retry
            _http_response(200, "OK", tc_sse, content_type="text/event-stream"),
            _http_response(200, "OK", mid_fail_sse, content_type="text/event-stream"),
            _http_response(200, "OK", clean_reply_sse, content_type="text/event-stream"),
            # Turn 2: persistent provider_protocol_error exhausts maxAttempts=2
            _http_response(200, "OK", sse_ppe, content_type="text/event-stream"),
            _http_response(200, "OK", sse_ppe, content_type="text/event-stream"),
            # Turn 3: prose-only mention -> model-error (no retry)
            _http_response(200, "OK", ("data: " + json.dumps({"error": {"message": "provider_protocol_error occurred"}}) + "\n\n").encode("utf-8"), content_type="text/event-stream"),
            # Turn 4: api_error + code provider_protocol_error -> model-error (no retry)
            _http_response(200, "OK", ("data: " + json.dumps({"error": {"type": "api_error", "code": "provider_protocol_error"}}) + "\n\n").encode("utf-8"), content_type="text/event-stream"),
            # Turn 5: embedded 401 -> model-auth (no retry)
            _http_response(200, "OK", ("data: " + json.dumps({"error": {"type": "provider_protocol_error", "code": 401}}) + "\n\n").encode("utf-8"), content_type="text/event-stream"),
            # Turn 6: malformed SSE JSON -> invalid-stream (no retry)
            _http_response(200, "OK", b"data: {broken\n\n", content_type="text/event-stream"),
            # Turn 7: HTTP 200 non-SSE JSON -> invalid-request (no retry)
            _http_response(200, "OK", json.dumps({"error": {"type": "provider_protocol_error"}}).encode("utf-8"), content_type="application/json"),
            # Turn 8: EOF without finish -> incomplete-stream (retried twice)
            _http_response(200, "OK", ("data: " + json.dumps({"choices": [{"index": 0, "delta": {"content": "cut"}, "finish_reason": None}]}) + "\n\n").encode("utf-8"), content_type="text/event-stream"),
            _http_response(200, "OK", ("data: " + json.dumps({"choices": [{"index": 0, "delta": {"content": "cut2"}, "finish_reason": None}]}) + "\n\n").encode("utf-8"), content_type="text/event-stream"),
        ]
        q_idx = 0

        async def _handler(_h, _b, _r, writer):
            nonlocal q_idx
            writer.write(queue[q_idx])
            q_idx += 1
            await writer.drain()

        http_srv, base_url = await _start_raw_http_server(_handler)
        proto = DefaultProtocol()
        prof = define_profile(
            id="p",
            instructions="mid-stream and exclusions",
            models={"default": "prov/m"},
            tools=["count_once"],
            limits={"modelRetry": {"maxAttempts": 2, "initialDelayMs": 0, "maxDelayMs": 0, "retryOnMidStream": True}},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "l1a_mid",
            profiles=[prof],
            providers=[_make_provider(base_url)],
            registered_tools=[counter_tool],
            protocol=proto,
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            sess = await srv.create_session(profile_id="p")
            ws = sess.watch()
            await ws.__anext__()

            # Turn 1: tool executed ONCE, mid-stream failure retried cleanly, draft excluded
            await sess.submit("run tool then answer")
            await sess.when_idle(timeout_s=5.0)
            assert tool_exec_count == 1
            t1 = sess.turns("main")[-1]
            assert t1["status"] == "completed" and t1["output"] == "FINAL_CLEAN_ANSWER"
            msgs = sess.messages("main")
            final_asst = [m for m in msgs if m["role"] == "assistant" and not m.get("toolCalls")][-1]
            assert final_asst["content"] == "FINAL_CLEAN_ANSWER"
            assert "BROKEN_DRAFT_" not in final_asst["content"]
            evs1 = await _drain_watch(ws)
            ar1 = [e for e in evs1 if e["type"] == "attempt_retry"]
            assert len(ar1) == 1
            assert ar1[0]["hadDelta"] is True
            assert ar1[0]["code"] == "transport"
            assert ar1[0]["details"]["transport"]["source"] == "sse-error-token"
            assert ar1[0]["details"]["upstream"]["type"] == "provider_protocol_error"
            # Usage reflects both step 1 + failed attempt 1 (20 input) + succeeded attempt 2 (22 input, 8 output)
            u = sess.usage()
            assert u["totals"]["tokens"]["input"]["observed"] == 5 + 20 + 22

            # Turn 2: persistent provider_protocol_error exhausts budget -> failed with transport
            await sess.submit("exhaust")
            await sess.when_idle(timeout_s=5.0)
            t2 = sess.turns("main")[-1]
            assert t2["status"] == "failed" and t2["code"] == "transport" and t2["retryable"] is True
            assert t2["details"]["transport"]["source"] == "sse-error-token"
            assert t2["details"]["upstream"]["type"] == "provider_protocol_error"

            # Turns 3..8: exact exclusion classification & retry counts
            expected = [
                ("prose", "model-error", False),
                ("api_err", "model-error", False),
                ("emb_401", "model-auth", False),
                ("malformed", "invalid-stream", False),
                ("non_sse", "invalid-request", False),
                ("eof", "incomplete-stream", True),
            ]
            for prompt_t, exp_code, exp_retryable in expected:
                await sess.submit(prompt_t)
                await sess.when_idle(timeout_s=5.0)
                t = sess.turns("main")[-1]
                assert t["status"] == "failed" and t["code"] == exp_code, (prompt_t, t)
                assert t["retryable"] is exp_retryable
            assert q_idx == len(queue)
            await ws.aclose()
            await sess.close()
        finally:
            await srv.close()
            await proto.close()
            http_srv.close()
            await http_srv.wait_closed()

    asyncio.run(run())


def test_v1_4_0_layer1a_backoff_cancel_and_retry_disabled(tmp_path: Path) -> None:
    async def run() -> None:
        sse_ppe = ("data: " + json.dumps({"error": {"type": "provider_protocol_error"}}) + "\n\n").encode("utf-8")
        hits = 0

        async def _handler(_h, _b, _r, writer):
            nonlocal hits
            hits += 1
            writer.write(_http_response(200, "OK", sse_ppe, content_type="text/event-stream"))
            await writer.drain()

        http_srv, base_url = await _start_raw_http_server(_handler)
        proto = DefaultProtocol()
        prof = define_profile(
            id="slow_backoff",
            instructions="stop during backoff",
            models={"default": "prov/m"},
            limits={"modelRetry": {"maxAttempts": 3, "initialDelayMs": 5000, "maxDelayMs": 5000}},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "l1a_stop",
            profiles=[prof],
            providers=[_make_provider(base_url)],
            protocol=proto,
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            sess = await srv.create_session(profile_id="slow_backoff")
            ws = sess.watch()
            await ws.__anext__()

            async def _wait_retry() -> dict[str, Any]:
                async for ev in ws:
                    if ev["type"] == "attempt_retry":
                        return ev
                raise AssertionError("no attempt_retry")

            waiter = asyncio.create_task(_wait_retry())
            await sess.submit("cancel in backoff")
            ar = await asyncio.wait_for(waiter, timeout=2.0)
            t0 = time.monotonic()
            await sess.conversations.foreground().cancel()
            await sess.when_idle(timeout_s=2.0)
            assert time.monotonic() - t0 < 1.0
            await ws.aclose()

            assert hits == 1
            rref = ar["requestRef"]
            assert sess._journal.records[f"attempt:{rref}:1"]["status"] == "failed"
            assert f"attempt:{rref}:2" not in sess._journal.records
            assert sess.turns("main")[-1]["status"] == "cancelled"
            await sess.close()
        finally:
            await srv.close()
            await proto.close()
            http_srv.close()
            await http_srv.wait_closed()

    asyncio.run(run())


# ============================================================================
# 3. Layer 1b: UpstreamRawError Full Matrix (Truncation, Headers, Bare SSE, Proxy Scrubbing, 407)
# ============================================================================


def test_v1_4_0_layer1b_upstream_raw_error_full_matrix() -> None:
    # Direct scrubbing unit assertions
    assert scrub_url_credentials("connect http://alice:s3cr3t@proxy.corp:8080/v1 failed") == (
        "connect http://***@proxy.corp:8080/v1 failed"
    )
    assert scrub_url_credentials("https://u:p@h1 and http://u2:p2@h2") == (
        "https://***@h1 and http://***@h2"
    )
    cause_str = format_raw_cause(RuntimeError("Cannot connect to http://bob:topsecret@10.0.0.1:3128"))
    assert cause_str is not None
    assert "bob" not in cause_str and "topsecret" not in cause_str and "http://***@10.0.0.1:3128" in cause_str

    async def run() -> None:
        # > 64 KiB body with multi-byte UTF-8 near boundary
        big_body = ("汉" * 22_000).encode("utf-8")  # 66_000 bytes > 65_536
        assert len(big_body) > MAX_RAW_BODY_BYTES
        responses: list[tuple[str, bytes]] = [
            # 1) Request ID priority: x-request-id wins over request-id/openai/anthropic/cf-ray
            (
                "normal",
                _http_response(
                    400,
                    "Bad Request",
                    json.dumps({"detail": [{"loc": ["body"], "msg": "bad"}]}).encode("utf-8"),
                    extra_headers=[
                        "cf-ray: r-cf",
                        "anthropic-request-id: r-anth",
                        "openai-request-id: r-oai",
                        "request-id: r-req",
                        "x-request-id: r-xreq",
                        "Retry-After: 9",
                    ],
                ),
            ),
            # 2) > 64 KiB non-2xx body truncation at safe UTF-8 codepoint boundary
            ("normal", _http_response(502, "Bad Gateway", big_body, content_type="text/plain")),
            # 3) HTTP 200 non-SSE JSON body with custom vendor fields + Retry-After + anthropic-request-id
            (
                "normal",
                _http_response(
                    200,
                    "OK",
                    json.dumps({"vendor_status": "maintenance", "items": [1, {"k": "v"}]}).encode("utf-8"),
                    content_type="application/json",
                    extra_headers=["anthropic-request-id: anth-200", "Retry-After: 30"],
                ),
            ),
            # 4) SSE bare string error {"error": "bare error text"}
            (
                "normal",
                _http_response(
                    200,
                    "OK",
                    b'data: {"error":"bare error text","vendor_meta":{"x":1}}\n\n',
                    content_type="text/event-stream",
                    extra_headers=["request-id: req-bare"],
                ),
            ),
            # 5) SSE non-object JSON frame [1, 2, 3]
            (
                "normal",
                _http_response(
                    200,
                    "OK",
                    b"data: [1, 2, 3]\n\n",
                    content_type="text/event-stream",
                    extra_headers=["x-request-id: req-arr"],
                ),
            ),
            # 6) Stream read exception (invalid UTF-8 mid-stream)
            (
                "normal",
                _http_response(
                    200,
                    "OK",
                    b"data: \xff\xfe\n\n",
                    content_type="text/event-stream",
                    extra_headers=["x-request-id: req-utf8"],
                ),
            ),
            # 7) HTTP 407 fast-return (zero body read, raw ONLY http_status=407)
            ("hold_407", b""),
        ]
        idx = 0
        read_407_stalled = False

        async def _handler(_h, _b, reader, writer):
            nonlocal idx, read_407_stalled
            mode, payload = responses[idx]
            idx += 1
            if mode == "hold_407":
                writer.write(
                    b"HTTP/1.1 407 Proxy Authentication Required\r\n"
                    b"Content-Type: text/plain\r\n"
                    b"X-Request-Id: should-not-appear\r\n"
                    b"Retry-After: 60\r\n"
                    b"Content-Length: 4096\r\n"
                    b"Connection: close\r\n\r\n"
                )
                await writer.drain()
                try:
                    await asyncio.wait_for(reader.read(1), timeout=0.4)
                except asyncio.TimeoutError:
                    read_407_stalled = True
                return
            writer.write(payload)
            await writer.drain()

        http_srv, base_url = await _start_raw_http_server(_handler)
        proto = ChatCompletions()
        req = {
            "provider": _make_provider(base_url),
            "secret": "sk-secret",
            "payload": {"model": "m", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
        }
        try:
            async def _call(p=proto, r=req) -> ModelError:
                with pytest.raises(ModelError) as exc:
                    async with asyncio.timeout(2.0):
                        async for _ in p.stream(r):
                            pass
                return exc.value

            # 1) Header priority + FastAPI detail array + deep immutability
            e1 = await _call()
            assert e1.raw is not None
            assert e1.raw.http_status == 400
            assert e1.raw.request_id == "r-xreq"
            assert e1.raw.retry_after == "9"
            assert e1.raw.json["detail"][0]["msg"] == "bad"
            assert isinstance(e1.raw.json, MappingProxyType)
            assert isinstance(e1.raw.json["detail"], tuple)
            with pytest.raises(TypeError):
                e1.raw.json["detail"] = []  # type: ignore[index]
            with pytest.raises(FrozenInstanceError):
                e1.raw.http_status = 500  # type: ignore[misc]

            # 2) > 64 KiB body truncated at valid UTF-8 codepoint boundary
            e2 = await _call()
            assert e2.code == "transport" and e2.raw is not None
            assert e2.raw.http_status == 502
            assert e2.raw.truncated is True
            assert e2.raw.json is None
            assert e2.raw.body is not None
            assert len(e2.raw.body.encode("utf-8")) <= MAX_RAW_BODY_BYTES
            assert e2.raw.body == "汉" * (MAX_RAW_BODY_BYTES // 3)

            # 3) 200 non-SSE custom JSON
            e3 = await _call()
            assert e3.code == "invalid-stream" and e3.raw is not None
            assert e3.raw.http_status == 200
            assert e3.raw.request_id == "anth-200"
            assert e3.raw.retry_after == "30"
            assert e3.raw.json["vendor_status"] == "maintenance"
            assert e3.raw.json["items"][1]["k"] == "v"

            # 4) Bare string SSE error frame
            e4 = await _call()
            assert e4.code == "model-error" and e4.raw is not None
            assert e4.raw.http_status == 200
            assert e4.raw.request_id == "req-bare"
            assert e4.raw.json["error"] == "bare error text"
            assert e4.raw.json["vendor_meta"]["x"] == 1

            # 5) Non-object JSON SSE frame
            e5 = await _call()
            assert e5.code == "invalid-stream" and e5.details == {"reason": "non-object-frame"}
            assert e5.raw is not None
            assert e5.raw.http_status == 200
            assert e5.raw.request_id == "req-arr"
            assert e5.raw.body == "[1, 2, 3]"
            assert e5.raw.json == (1, 2, 3)

            # 6) Stream read exception (invalid UTF-8) preserves status/ct/request_id + cause
            e6 = await _call()
            assert e6.code == "transport" and e6.details["transport"]["source"] == "stream-read-exception"
            assert e6.raw is not None
            assert e6.raw.http_status == 200
            assert e6.raw.content_type == "text/event-stream"
            assert e6.raw.request_id == "req-utf8"
            assert e6.raw.cause is not None and len(e6.raw.cause) > 0

            # 7) HTTP 407 fast-return: ZERO body read, details is None, raw ONLY http_status=407
            e7 = await _call()
            assert e7.code == "invalid-request" and e7.details is None
            assert e7.raw == UpstreamRawError(http_status=407)
            assert read_407_stalled is False

            # 8) Dead proxy with Basic auth -> send-exception with zero credential leakage in cause
            dead_srv = await asyncio.start_server(lambda _r, _w: None, "127.0.0.1", 0)
            dead_port = dead_srv.sockets[0].getsockname()[1]
            dead_srv.close()
            await dead_srv.wait_closed()
            proxy_proto = ChatCompletions(
                proxy=ProxyConfig.from_url(f"http://proxyuser:supersecretpw@127.0.0.1:{dead_port}")
            )
            try:
                e8 = await _call(p=proxy_proto)
                assert e8.code == "transport" and e8.details["transport"]["source"] == "send-exception"
                assert e8.raw is not None
                assert e8.raw.cause is not None and len(e8.raw.cause) > 0
                assert "proxyuser" not in e8.raw.cause
                assert "supersecretpw" not in e8.raw.cause
            finally:
                await proxy_proto.close()
        finally:
            await proto.close()
            http_srv.close()
            await http_srv.wait_closed()

    asyncio.run(run())


# ============================================================================
# 4. Layer 2: Startup Validation (Zero Side Effects) & implementationHash v7 Invariance
# ============================================================================


def test_v1_4_0_layer2_startup_validation_zero_side_effects_and_hash_v7_invariance(tmp_path: Path) -> None:
    async def _async_policy(_ctx: ModelErrorContext) -> ModelErrorDecision:
        return ModelErrorDecision.default()

    class _PolicyClass:
        pass

    class _AsyncCallableObj:
        async def __call__(self, _ctx: ModelErrorContext) -> ModelErrorDecision:
            return ModelErrorDecision.default()

    prof = define_profile(id="p", instructions="Startup check", models={"default": "prov/m"})
    prov = _make_provider()

    skills_dir = tmp_path / "skills"
    (skills_dir / "ops").mkdir(parents=True)
    (skills_dir / "ops" / "SKILL.md").write_text("---\nname: ops\ndescription: Ops\n---\nBody\n", encoding="utf-8")
    loader = create_skill_loader(roots=[skills_dir])

    bad_values: list[Any] = [None, "strict", "retry", "", 123, True, {}, [], _PolicyClass, _async_policy, _AsyncCallableObj()]
    for idx_b, bad in enumerate(bad_values):
        nonexistent_dir = tmp_path / f"must_not_exist_{idx_b}"
        with pytest.raises(ServiceError) as exc:
            create_agent_server(
                data_dir=nonexistent_dir,
                profiles=[prof],
                providers=[prov],
                skill_loader=loader,
                model_error_policy=bad,
            )
        assert exc.value.code == "invalid-server-config"
        assert exc.value.status == 400
        assert exc.value.details == {"field": "modelErrorPolicy"}
        assert not nonexistent_dir.exists(), f"disk touched for bad value {bad!r}"

    # Duplicate snake_case + camelCase alias rejected with zero side effects
    dup_dir = tmp_path / "must_not_exist_dup"
    with pytest.raises(ServiceError) as exc_dup:
        create_agent_server(
            data_dir=dup_dir,
            profiles=[prof],
            providers=[prov],
            skill_loader=loader,
            model_error_policy="default",
            modelErrorPolicy="default",
        )
    assert exc_dup.value.code == "invalid-server-config" and exc_dup.value.status == 400
    assert exc_dup.value.details == {"field": "modelErrorPolicy"}
    assert not dup_dir.exists()

    # SkillLoader is STILL unbound and bindable after all rejected calls!
    async def run() -> None:
        data_dir = tmp_path / "hash_v7"
        srv1 = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[prov],
            skill_loader=loader,
            protocol=_ScriptedProto([{"text": "turn-1-ok"}]),
        )
        try:
            assert srv1.model_error_policy == "default"
            s1 = await srv1.create_session(session_id="s-hash", profile_id="p")
            await s1.submit("hello")
            await s1.when_idle(timeout_s=5.0)
            info1 = s1.implementation_info()
            assert info1["compatible"] is True
            hash1 = info1["boundHash"]
            await s1.close()
        finally:
            await srv1.close()
            await loader.close()

        # Verify model_error_policy is NEVER written to journal.jsonl
        journal_text = (data_dir / "sessions" / "s-hash" / "journal.jsonl").read_text(encoding="utf-8")
        assert "modelErrorPolicy" not in journal_text
        assert "model_error_policy" not in journal_text

        # Cold restart with camelCase modelErrorPolicy=custom_fn -> compatible=True & identical hash!
        def _custom_policy(_ctx: ModelErrorContext) -> ModelErrorDecision:
            return ModelErrorDecision.default()

        srv2 = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[prov],
            protocol=_ScriptedProto([{"text": "turn-2-ok"}]),
            modelErrorPolicy=_custom_policy,
        )
        try:
            assert srv2.model_error_policy is _custom_policy
            s2 = await srv2.open_session("s-hash")
            info2 = s2.implementation_info()
            assert info2["compatible"] is True
            assert info2["boundHash"] == hash1
            assert info2["availableHash"] == hash1
            # update_surface does NOT alter model_error_policy
            await srv2.update_surface(workspace_instructions="Updated WS")
            assert srv2.model_error_policy is _custom_policy
            assert s2.model_error_policy is _custom_policy
            await s2.close()
        finally:
            await srv2.close()

    asyncio.run(run())


# ============================================================================
# 5. Layer 2: Unstripped Details + Raw + Message, Read-Only Immutability, Lock-Free & No Jitter Reroll
# ============================================================================


def test_v1_4_0_layer2_snapshot_unstripped_immutability_properties_lock_free_and_delay_reuse(tmp_path: Path) -> None:
    async def run() -> None:
        captured: list[ModelErrorContext] = []
        observed_lock_state: list[frozenset[str]] = []

        class _CustomDetailError(ModelError):
            def __init__(self) -> None:
                super().__init__(
                    "model-error",
                    retryable=False,
                    retry_after_ms=0,
                    details={
                        "upstream": {"type": "gateway_reset", "code": "gw_01", "message": "upstream reset"},
                        "vendorCustom": {"nested": [1, 2, {"deep": "yes"}]},
                    },
                    raw=UpstreamRawError(
                        http_status=502,
                        content_type="application/json",
                        request_id="req-custom-1",
                        body='{"vendor":"custom"}',
                        json={"vendor": "custom", "tags": ["a", "b"]},
                    ),
                )
                self.args = ("custom protocol diagnostic message",)

        proto = _ScriptedProto([
            _CustomDetailError(),
            {"text": "recovered-via-policy"},
        ])

        def _policy(ctx: ModelErrorContext) -> dict[str, Any]:
            # MUST run strictly OUTSIDE _commit_lock!
            observed_lock_state.append(IN_COMMIT_LOCK_SESSIONS.get())
            captured.append(ctx)
            # Verify true read-only immutability on ctx, details, nested dicts/lists, and raw.json
            with pytest.raises(FrozenInstanceError):
                ctx.attempt_number = 99  # type: ignore[misc]
            with pytest.raises(FrozenInstanceError):
                ctx.error.code = "tampered"  # type: ignore[misc]
            assert isinstance(ctx.error.details, MappingProxyType)
            assert isinstance(ctx.error.details["vendorCustom"], MappingProxyType)
            assert isinstance(ctx.error.details["vendorCustom"]["nested"], tuple)
            with pytest.raises(TypeError):
                ctx.error.details["injected"] = True  # type: ignore[index]
            with pytest.raises(TypeError):
                ctx.error.details["vendorCustom"]["x"] = 1  # type: ignore[index]
            assert ctx.error.raw is not None
            with pytest.raises(TypeError):
                ctx.error.raw.json["vendor"] = "mutated"  # type: ignore[index]
            return {"action": "retry", "delay_ms": 0}

        prof = define_profile(
            id="p",
            instructions="Snapshot check",
            models={"default": "prov/m"},
            limits={"modelRetry": {"maxAttempts": 2, "initialDelayMs": 100, "maxDelayMs": 500}},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "snap",
            profiles=[prof],
            providers=[_make_provider()],
            protocol=proto,
            model_error_policy=_policy,
        )
        try:
            sess = await srv.create_session(profile_id="p")
            await sess.submit("go")
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["status"] == "completed"
            assert sess.turns("main")[-1]["output"] == "recovered-via-policy"
            assert observed_lock_state == [frozenset()]
            assert len(captured) == 1
            ctx = captured[0]
            # Unstripped details + raw + custom message arrived intact!
            assert ctx.error.code == "model-error"
            assert ctx.error.message == "custom protocol diagnostic message"
            assert ctx.error.retryable is False
            assert ctx.error.details is not None
            assert ctx.error.details["vendorCustom"]["nested"][2]["deep"] == "yes"
            assert ctx.error.raw is not None and ctx.error.raw.json["tags"] == ("a", "b")
            # All @property helpers
            assert ctx.error.upstream_type == "gateway_reset"
            assert ctx.error.upstream_code == "gw_01"
            assert ctx.error.upstream_message == "upstream reset"
            assert ctx.error.status == 502  # falls back to raw.http_status!
            assert ctx.error.transport_source is None
            assert ctx.error.invalid_stream_reason is None
            # Persisted attempt:1 MUST STILL strip vendorCustom via public_diagnostics!
            att1 = next(v for k, v in sess._journal.records.items() if k.startswith("attempt:") and v["number"] == 1)
            assert att1["error"]["code"] == "model-error"
            assert "vendorCustom" not in att1["error"]["details"]
            assert att1["error"]["details"] == {
                "upstream": {"type": "gateway_reset", "code": "gw_01", "message": "upstream reset"}
            }
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())

    # Direct verification of @property status precedence and no jitter re-roll on default & retry(delay_ms=None)
    snap_direct = ModelErrorSnapshot(
        code="rate-limit",
        message="rate-limit",
        retryable=True,
        retry_after_ms=0,
        details={"status": 429, "transport": {"status": 502, "source": "http-response-5xx"}},
        raw=UpstreamRawError(http_status=503),
    )
    assert snap_direct.status == 429
    assert snap_direct.transport_source == "http-response-5xx"

    snap_transport = ModelErrorSnapshot(
        code="transport",
        message="transport",
        retryable=True,
        retry_after_ms=0,
        details={"transport": {"status": 502, "source": "http-response-5xx"}},
        raw=UpstreamRawError(http_status=503),
    )
    assert snap_transport.status == 502

    snap_invalid_stream = ModelErrorSnapshot(
        code="invalid-stream",
        message="invalid-stream",
        retryable=False,
        retry_after_ms=0,
        details={"reason": "malformed-json"},
        raw=UpstreamRawError(http_status=200),
    )
    assert snap_invalid_stream.invalid_stream_reason == "malformed-json"
    assert snap_invalid_stream.status == 200

    # Verify zero jitter re-roll when callback returns default() or retry(delay_ms=None)
    rng_calls = 0

    def _counting_rng() -> float:
        nonlocal rng_calls
        rng_calls += 1
        return 0.4  # exp_base=1000 -> jittered = int(1000 * 0.7) = 700

    for decision in (ModelErrorDecision.default(), ModelErrorDecision.retry(), {"action": "default"}, {"action": "retry"}):
        rng_calls = 0
        out = evaluate_model_error_policy(
            policy=lambda _ctx, d=decision: d,
            session_id="s",
            conversation_id="main",
            turn_id="t1",
            profile_id="p",
            purpose="turn",
            request_ref="r1",
            model="prov/m",
            provider_id="prov",
            protocol="chat-completions",
            attempt_number=1,
            retry_policy={"maxAttempts": 3, "initialDelayMs": 1000, "maxDelayMs": 5000, "retryOnMidStream": True},
            had_delta=False,
            overflow_compacted=False,
            compaction_configured=False,
            has_model_call_budget=True,
            get_remaining_turn_ms=None,
            error=ModelError("transport", retryable=True),
            rng=_counting_rng,
        )
        assert out.action == "retry" and out.delay_ms == 700
        assert rng_calls == 1, f"jitter was re-rolled for decision {decision!r}"


# ============================================================================
# 6. Layer 2: Decisions (Retry Non-4-Code + Clamp + Honest Diagnostics, Fail Suppression, compact_and_retry)
# ============================================================================


def test_v1_4_0_layer2_retry_non_default_code_clamping_honest_diagnostics_and_fail_suppression(tmp_path: Path) -> None:
    async def run() -> None:
        # Case A: Custom policy retries model-error (gateway_reset) with hadDelta=True, partial usage, delayMs clamping
        observed_delays: list[int] = []

        def _policy_a(ctx: ModelErrorContext) -> ModelErrorDecision | dict[str, Any]:
            if ctx.error.code == "model-error" and ctx.error.upstream_type == "gateway_reset":
                # First test explicit 25ms via dataclass, second turn test over-cap 999_999 via camelCase dict -> clamped to maxDelayMs=40!
                if ctx.attempt_number == 1 and not observed_delays:
                    observed_delays.append(25)
                    return ModelErrorDecision.retry(delay_ms=25)
                return {"action": "retry", "delayMs": 999_999}
            if ctx.error.code == "rate-limit" and ctx.error.upstream_type == "insufficient_quota":
                assert ctx.default_decision.action == "retry"
                return ModelErrorDecision.fail()
            if ctx.error.code == "transport" and ctx.error.upstream_type == "provider_protocol_error":
                assert ctx.default_decision.action == "retry"
                return {"action": "fail"}
            return ModelErrorDecision.default()

        gw_err = ModelError(
            "model-error",
            retryable=False,
            details={"upstream": {"type": "gateway_reset", "message": "gw transient reset"}},
        )
        proto = _ScriptedProto([
            # Turn 1 attempt 1: delta + partial usage + gateway_reset -> retried with delayMs=25 -> attempt 2 succeeds
            [
                {"type": "delta", "kind": "text", "text": "half-draft"},
                {"type": "usage", "usage": {"input": 15}, "finalFields": ["input"]},
                gw_err,
            ],
            {"text": "clean-after-gw-reset", "usage": {"input": 16, "output": 7}, "finalFields": ["input", "output"]},
            # Turn 2: persistent gateway_reset exhausts maxAttempts=2 (tests delayMs=999_999 clamped to 40ms + honest turn_failed)
            gw_err,
            gw_err,
            # Turn 3: 429 insufficient_quota suppressed to fail (only 1 call!)
            ModelError(
                "rate-limit",
                retryable=True,
                details={"status": 429, "upstream": {"type": "insufficient_quota", "message": "quota empty"}},
            ),
            # Turn 4: provider_protocol_error suppressed to fail (only 1 call!)
            ModelError(
                "transport",
                retryable=True,
                details={
                    "transport": {"source": "sse-error-token", "elapsedMs": 5, "bytes": 42},
                    "upstream": {"type": "provider_protocol_error", "message": "broken stream"},
                },
            ),
        ])

        prof = define_profile(
            id="p",
            instructions="Decisions",
            models={"default": "prov/m"},
            limits={"modelRetry": {"maxAttempts": 2, "initialDelayMs": 10, "maxDelayMs": 40, "retryOnMidStream": True}},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "decisions",
            profiles=[prof],
            providers=[_make_provider()],
            protocol=proto,
            model_error_policy=_policy_a,
        )
        try:
            sess = await srv.create_session(profile_id="p")
            ws = sess.watch()
            await ws.__anext__()

            # Turn 1: succeeds on attempt 2, honest attempt_retry with code="model-error"
            await sess.submit("t1")
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["status"] == "completed"
            assert sess.turns("main")[-1]["output"] == "clean-after-gw-reset"
            evs1 = await _drain_watch(ws)
            ar1 = [e for e in evs1 if e["type"] == "attempt_retry"]
            assert len(ar1) == 1
            assert ar1[0]["code"] == "model-error"  # NEVER forged as transport!
            assert ar1[0]["hadDelta"] is True
            assert ar1[0]["delayMs"] == 25
            assert ar1[0]["details"] == {"upstream": {"type": "gateway_reset", "message": "gw transient reset"}}
            assert sess.usage()["totals"]["tokens"]["input"]["observed"] == 31

            # Turn 2: exhausted model-error -> delayMs clamped to maxDelayMs=40, honest turn_failed & turns() retryable=False
            await sess.submit("t2")
            await sess.when_idle(timeout_s=5.0)
            evs2 = await _drain_watch(ws)
            ar2 = [e for e in evs2 if e["type"] == "attempt_retry"]
            assert len(ar2) == 1 and ar2[0]["delayMs"] == 40 and ar2[0]["code"] == "model-error"
            tf2 = next(e for e in evs2 if e["type"] == "turn_failed")
            assert tf2["code"] == "model-error"
            assert tf2["details"]["upstream"]["type"] == "gateway_reset"
            t2 = sess.turns("main")[-1]
            assert t2["status"] == "failed" and t2["code"] == "model-error" and t2["retryable"] is False
            assert t2["details"]["upstream"]["type"] == "gateway_reset"

            # Turn 3: 429 insufficient_quota -> suppressed to fail (1 call, 0 attempt_retry)
            calls_before_t3 = len(proto.calls)
            await sess.submit("t3")
            await sess.when_idle(timeout_s=5.0)
            assert len(proto.calls) == calls_before_t3 + 1
            evs3 = await _drain_watch(ws)
            assert [e for e in evs3 if e["type"] == "attempt_retry"] == []
            t3 = sess.turns("main")[-1]
            assert t3["status"] == "failed" and t3["code"] == "rate-limit" and t3["retryable"] is True
            assert t3["details"]["upstream"]["type"] == "insufficient_quota"

            # Turn 4: provider_protocol_error -> suppressed to fail (1 call, 0 attempt_retry)
            calls_before_t4 = len(proto.calls)
            await sess.submit("t4")
            await sess.when_idle(timeout_s=5.0)
            assert len(proto.calls) == calls_before_t4 + 1
            evs4 = await _drain_watch(ws)
            assert [e for e in evs4 if e["type"] == "attempt_retry"] == []
            t4 = sess.turns("main")[-1]
            assert t4["status"] == "failed" and t4["code"] == "transport"
            assert t4["details"]["upstream"]["type"] == "provider_protocol_error"

            await ws.aclose()
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_v1_4_0_layer2_compact_and_retry_success_and_safe_degradation(tmp_path: Path) -> None:
    async def run() -> None:
        comp_calls = 0
        seen_ctxs: list[ModelErrorContext] = []

        def _compact_policy(ctx: ModelErrorContext) -> ModelErrorDecision:
            seen_ctxs.append(ctx)
            if ctx.error.code == "invalid-request" and ctx.error.upstream_message == "gateway token ceiling reached":
                return ModelErrorDecision.compact_and_retry()
            return ModelErrorDecision.default()

        custom_ovf_err = ModelError(
            "invalid-request",
            retryable=False,
            details={"status": 400, "upstream": {"type": "gateway_error", "message": "gateway token ceiling reached"}},
        )

        # Scripted handler handling compaction dynamically
        state = {"step": 0, "fail_compaction_next": False, "repeat_ovf_after_compact": False}

        def _script(req: dict[str, Any]):
            last_msg = str(req["payload"]["messages"][-1].get("content", ""))
            if "<context_units>" in last_msg:
                nonlocal comp_calls
                comp_calls += 1
                if state["fail_compaction_next"]:
                    return ModelError("model-error", details={"upstream": {"type": "comp_fail"}})
                uids = re.findall(r"^- ([uc]_\d+)\b", last_msg, flags=re.MULTILINE)
                return {
                    "text": json.dumps({
                        "spans": [{
                            "action": "compact",
                            "startUnitId": uids[0],
                            "endUnitId": uids[-1],
                            "summary": "Compacted prior history.",
                            "preservedRefs": None,
                        }]
                    }),
                    "stop": "stop",
                }
            state["step"] += 1
            if state["step"] == 1:
                return {"text": "A" * 1200}
            if state["step"] == 2:
                return custom_ovf_err
            if state["step"] == 3:
                return {"text": "recovered-after-custom-compact"}
            if state["step"] == 4:
                return custom_ovf_err  # Turn 3 attempt 1 -> triggers compact
            if state["step"] == 5:
                return custom_ovf_err  # Turn 3 post-compact -> overflow_compacted=True -> MUST degrade to fail!
            if state["step"] == 6:
                return custom_ovf_err  # Turn 4 -> compaction fails -> MUST surface original invalid-request!
            return custom_ovf_err

        prof_with_comp = define_profile(
            id="with_comp",
            instructions="Has compaction",
            models={"default": "prov/m"},
            context={"compaction": {}},
            limits={"modelRetry": {"maxAttempts": 2, "initialDelayMs": 0, "maxDelayMs": 0}},
        )
        prof_no_comp = define_profile(
            id="no_comp",
            instructions="No compaction",
            models={"default": "prov/m"},
            limits={"modelRetry": {"maxAttempts": 2, "initialDelayMs": 0, "maxDelayMs": 0}},
        )

        srv = create_agent_server(
            data_dir=tmp_path / "compact_retry",
            profiles=[prof_with_comp, prof_no_comp],
            providers=[_make_provider()],
            protocol=_ScriptedProto([_script] * 20),
            model_error_policy=_compact_policy,
        )
        try:
            # Case A: Turn triggers single BlockingCompact and recovers cleanly
            s1 = await srv.create_session(session_id="s-comp-ok", profile_id="with_comp")
            await s1.submit("U" * 1200)
            await s1.when_idle(timeout_s=5.0)
            await s1.submit("trigger custom overflow")
            await s1.when_idle(timeout_s=5.0)
            assert s1.turns("main")[-1]["status"] == "completed"
            assert s1.turns("main")[-1]["output"] == "recovered-after-custom-compact"
            assert comp_calls == 1
            assert seen_ctxs[-1].compaction_available is True and seen_ctxs[-1].overflow_compacted is False

            # Case B1: Second overflow in the SAME step sees overflow_compacted=True -> degrades to fail (NO recursive compaction!)
            await s1.submit("double overflow")
            await s1.when_idle(timeout_s=5.0)
            assert comp_calls == 2  # only 1 compaction for this turn, NOT 2!
            t_double = s1.turns("main")[-1]
            assert t_double["status"] == "failed" and t_double["code"] == "invalid-request"
            assert seen_ctxs[-1].overflow_compacted is True and seen_ctxs[-1].compaction_available is False

            # Case B2: BlockingCompact fails -> surfaces original invalid-request (NOT masked!)
            state["fail_compaction_next"] = True
            await s1.submit("compact fails")
            await s1.when_idle(timeout_s=5.0)
            t_cfail = s1.turns("main")[-1]
            assert t_cfail["status"] == "failed" and t_cfail["code"] == "invalid-request"
            state["fail_compaction_next"] = False

            # Case B3: sideband / probe returning compact_and_retry degrades cleanly to fail (0 compaction calls)
            comp_before_sb = comp_calls
            with pytest.raises(ModelError) as exc_sb:
                await s1.conversations.foreground().sideband(directive_prompt="sideband check")
            assert exc_sb.value.code == "invalid-request"
            with pytest.raises(ModelError) as exc_pr:
                await s1.conversations.foreground().probe(prompt="probe check")
            assert exc_pr.value.code == "invalid-request"
            assert comp_calls == comp_before_sb
            assert seen_ctxs[-1].purpose == "probe" and seen_ctxs[-1].compaction_available is False
            await s1.close()

            # Case B4: Profile WITHOUT compaction degrades cleanly to fail
            s2 = await srv.create_session(session_id="s-no-comp", profile_id="no_comp")
            comp_before_nc = comp_calls
            await s2.submit("no comp profile")
            await s2.when_idle(timeout_s=5.0)
            assert comp_calls == comp_before_nc
            assert s2.turns("main")[-1]["status"] == "failed" and s2.turns("main")[-1]["code"] == "invalid-request"
            assert seen_ctxs[-1].compaction_available is False
            await s2.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ============================================================================
# 7. Layer 2: All 5 Hard Safety Ceilings Cannot Be Bypassed
# ============================================================================


def test_v1_4_0_layer2_hard_safety_ceilings_unbypassable(tmp_path: Path) -> None:
    async def run() -> None:
        always_retry = lambda _ctx: ModelErrorDecision.retry(delay_ms=10)
        err_tr = ModelError("transport", retryable=True, details={"transport": {"source": "send-exception", "elapsedMs": 1}})
        err_me = ModelError("model-error", retryable=False, details={"upstream": {"type": "vendor_err"}})

        # Ceiling 1: maxAttempts=1 hard switch
        p1 = define_profile(
            id="p1",
            instructions="c1",
            models={"default": "prov/m"},
            limits={"modelRetry": {"maxAttempts": 1, "initialDelayMs": 0, "maxDelayMs": 100}},
        )
        proto1 = _ScriptedProto([err_tr, {"text": "must-not-run"}])
        srv1 = create_agent_server(
            data_dir=tmp_path / "c1",
            profiles=[p1],
            providers=[_make_provider()],
            protocol=proto1,
            model_error_policy=always_retry,
        )
        try:
            s1 = await srv1.create_session(profile_id="p1")
            await s1.submit("go")
            await s1.when_idle(timeout_s=5.0)
            assert len(proto1.calls) == 1
            assert s1.turns("main")[-1]["code"] == "transport"
            await s1.close()
        finally:
            await srv1.close()

        # Ceiling 2: retryOnMidStream=False + hadDelta=True
        p2 = define_profile(
            id="p2",
            instructions="c2",
            models={"default": "prov/m"},
            limits={"modelRetry": {"maxAttempts": 4, "initialDelayMs": 0, "maxDelayMs": 100, "retryOnMidStream": False}},
        )
        proto2 = _ScriptedProto([
            [{"type": "delta", "kind": "text", "text": "preview"}, err_tr],
            {"text": "must-not-run"},
        ])
        srv2 = create_agent_server(
            data_dir=tmp_path / "c2",
            profiles=[p2],
            providers=[_make_provider()],
            protocol=proto2,
            model_error_policy=always_retry,
        )
        try:
            s2 = await srv2.create_session(profile_id="p2")
            await s2.submit("go")
            await s2.when_idle(timeout_s=5.0)
            assert len(proto2.calls) == 1
            assert s2.turns("main")[-1]["code"] == "transport"
            await s2.close()
        finally:
            await srv2.close()

        # Ceiling 3: maxTurnModelCalls=1 exhausted -> surfaces original ModelError, NEVER turn-model-limit!
        p3 = define_profile(
            id="p3",
            instructions="c3",
            models={"default": "prov/m"},
            limits={"maxTurnModelCalls": 1, "modelRetry": {"maxAttempts": 4, "initialDelayMs": 0, "maxDelayMs": 100}},
        )
        proto3 = _ScriptedProto([err_me, {"text": "must-not-run"}])
        srv3 = create_agent_server(
            data_dir=tmp_path / "c3",
            profiles=[p3],
            providers=[_make_provider()],
            protocol=proto3,
            model_error_policy=always_retry,
        )
        try:
            s3 = await srv3.create_session(profile_id="p3")
            await s3.submit("go")
            await s3.when_idle(timeout_s=5.0)
            assert len(proto3.calls) == 1
            assert s3.turns("main")[-1]["code"] == "model-error"  # NEVER turn-model-limit!
            await s3.close()
        finally:
            await srv3.close()

        # Ceiling 4a: 0 < remainingMs <= delayMs -> degrades to original ModelError without oversleeping!
        p4a = define_profile(
            id="p4a",
            instructions="c4a",
            models={"default": "prov/m"},
            limits={"turnDurationMs": 120, "modelRetry": {"maxAttempts": 4, "initialDelayMs": 500, "maxDelayMs": 5000}},
        )
        proto4a = _ScriptedProto([err_me, {"text": "must-not-run"}])
        srv4a = create_agent_server(
            data_dir=tmp_path / "c4a",
            profiles=[p4a],
            providers=[_make_provider()],
            protocol=proto4a,
            model_error_policy=lambda _ctx: ModelErrorDecision.retry(delay_ms=500),
        )
        try:
            s4a = await srv4a.create_session(profile_id="p4a")
            t0 = time.monotonic()
            await s4a.submit("go")
            await s4a.when_idle(timeout_s=5.0)
            assert time.monotonic() - t0 < 0.25
            assert len(proto4a.calls) == 1
            assert s4a.turns("main")[-1]["code"] == "model-error"
            await s4a.close()
        finally:
            await srv4a.close()

        # Ceiling 4b: policy reduces delayMs < remainingMs -> ALLOWED to retry and succeed within window!
        p4b = define_profile(
            id="p4b",
            instructions="c4b",
            models={"default": "prov/m"},
            limits={"turnDurationMs": 500, "modelRetry": {"maxAttempts": 3, "initialDelayMs": 5000, "maxDelayMs": 5000}},
        )
        proto4b = _ScriptedProto([
            ModelError("rate-limit", retryable=True, retry_after_ms=4000, details={"status": 429, "retryAfterMs": 4000}),
            {"text": "fit-inside-window"},
        ])
        seen_default_4b: list[DefaultModelErrorDecision] = []

        def _shorten_delay(ctx: ModelErrorContext) -> ModelErrorDecision:
            seen_default_4b.append(ctx.default_decision)
            return ModelErrorDecision.retry(delay_ms=5)

        srv4b = create_agent_server(
            data_dir=tmp_path / "c4b",
            profiles=[p4b],
            providers=[_make_provider()],
            protocol=proto4b,
            model_error_policy=_shorten_delay,
        )
        try:
            s4b = await srv4b.create_session(profile_id="p4b")
            await s4b.submit("go")
            await s4b.when_idle(timeout_s=5.0)
            assert seen_default_4b == [DefaultModelErrorDecision(action="fail")]
            assert len(proto4b.calls) == 2
            assert s4b.turns("main")[-1]["status"] == "completed"
            assert s4b.turns("main")[-1]["output"] == "fit-inside-window"
            await s4b.close()
        finally:
            await srv4b.close()

        # Ceiling 4c: remainingMs <= 0 after callback returns retry -> 408 turn-duration-exceeded!
        p4c = define_profile(
            id="p4c",
            instructions="c4c",
            models={"default": "prov/m"},
            limits={"turnDurationMs": 40, "modelRetry": {"maxAttempts": 3, "initialDelayMs": 0, "maxDelayMs": 100}},
        )
        proto4c = _ScriptedProto([err_tr, {"text": "must-not-run"}])

        def _slow_policy(_ctx: ModelErrorContext) -> ModelErrorDecision:
            time.sleep(0.06)
            return ModelErrorDecision.retry(delay_ms=0)

        srv4c = create_agent_server(
            data_dir=tmp_path / "c4c",
            profiles=[p4c],
            providers=[_make_provider()],
            protocol=proto4c,
            model_error_policy=_slow_policy,
        )
        try:
            s4c = await srv4c.create_session(profile_id="p4c")
            await s4c.submit("go")
            await s4c.when_idle(timeout_s=5.0)
            assert len(proto4c.calls) == 1
            ft4c = s4c.turns("main")[-1]
            assert ft4c["status"] == "failed" and ft4c["code"] == "turn-duration-exceeded"
            assert "retryable" not in ft4c
            await s4c.close()
        finally:
            await srv4c.close()

        # Ceiling 5: Preemption (cancel) prior to / concurrent with failure NEVER calls model_error_policy!
        policy_invoked = 0

        def _track_policy(_ctx: ModelErrorContext) -> ModelErrorDecision:
            nonlocal policy_invoked
            policy_invoked += 1
            return ModelErrorDecision.retry(delay_ms=0)

        started_ev = asyncio.Event()
        release_ev = asyncio.Event()

        class _CancelRaceProto:
            async def stream(self, _req: dict[str, Any]):
                started_ev.set()
                try:
                    await release_ev.wait()
                except asyncio.CancelledError:
                    # Simulate a protocol converting cancellation into ModelError -> cancel guard MUST still win!
                    raise ModelError("transport", retryable=True) from None
                yield  # pragma: no cover

        p5 = define_profile(
            id="p5",
            instructions="c5",
            models={"default": "prov/m"},
            limits={"modelRetry": {"maxAttempts": 3, "initialDelayMs": 0, "maxDelayMs": 100}},
        )
        srv5 = create_agent_server(
            data_dir=tmp_path / "c5",
            profiles=[p5],
            providers=[_make_provider()],
            protocol=_CancelRaceProto(),
            model_error_policy=_track_policy,
        )
        try:
            s5 = await srv5.create_session(profile_id="p5")
            await s5.submit("cancel me")
            await asyncio.wait_for(started_ev.wait(), timeout=2.0)
            await s5.conversations.foreground().cancel()
            await s5.when_idle(timeout_s=5.0)
            assert policy_invoked == 0
            assert s5.turns("main")[-1]["status"] == "cancelled"
            await s5.close()
        finally:
            await srv5.close()

    asyncio.run(run())


# ============================================================================
# 8. Layer 2: All 5 Purposes (with Multi-Protocol Override) & All 3 Fail-Closed Reasons
# ============================================================================


def test_v1_4_0_layer2_all_5_purposes_and_effective_protocol(tmp_path: Path) -> None:
    async def run() -> None:
        seen: list[tuple[str, str, str, str | None]] = []

        def _record_policy(ctx: ModelErrorContext) -> ModelErrorDecision:
            seen.append((ctx.purpose, ctx.provider_id, ctx.protocol, ctx.turn_id))
            if ctx.error.code == "model-error" and ctx.error.upstream_type == "custom_retry":
                return ModelErrorDecision.retry(delay_ms=0)
            return ModelErrorDecision.default()

        custom_err = ModelError("model-error", False, details={"upstream": {"type": "custom_retry"}})
        router_prov = {
            "id": "router",
            "type": "chat-completions",
            "baseUrl": "https://chat.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k-chat"},
            "models": [
                {
                    "id": "claude-override",
                    "type": "anthropic-messages",
                    "baseUrl": "https://anth.example.invalid/v1",
                    "auth": {"scheme": "x-api-key", "credentialRef": "k-anth"},
                    "contextTokens": 64_000,
                    "maxOutputTokens": 4_096,
                }
            ],
        }
        prof = define_profile(
            id="p",
            instructions="All 5 purposes",
            models={"default": "router/claude-override"},
            context={"compaction": {}, "recall": {"synthesis": True}},
            limits={"modelRetry": {"maxAttempts": 2, "initialDelayMs": 0, "maxDelayMs": 0}},
        )

        comp_plan = json.dumps({
            "spans": [
                {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Summarized u1..u2", "preservedRefs": None},
                {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": None, "preservedRefs": None},
            ]
        })

        proto = _ScriptedProto([
            # Turn 1 (purpose="turn"): custom_err -> retried -> big text so recall > INLINE_RECALL_MAX_CHARS
            custom_err,
            {"text": "ARCHIVE_" + ("X" * 13_000)},
            # Turn 2: seed second unit
            {"text": "u2-ok"},
            # sideband (purpose="sideband"): custom_err -> retried -> ok
            custom_err,
            {"text": "sb-ok"},
            # probe (purpose="probe"): custom_err -> retried -> ok
            custom_err,
            {"text": "probe-ok"},
            # compaction (purpose="compaction"): custom_err -> retried -> comp_plan
            custom_err,
            {"text": comp_plan},
            # Turn 3 triggers recall_context (purpose="recall"): custom_err -> retried -> recall answer -> turn done
            {
                "text": "",
                "stop": "tools",
                "toolCalls": [{
                    "id": "rc1",
                    "name": "recall_context",
                    "arguments": json.dumps({"startUnitId": "u_1", "endUnitId": "u_2", "question": "Summarize archive"}),
                }],
            },
            custom_err,
            {"text": "synthesized-recall-answer"},
            {"text": "turn3-complete"},
        ])

        srv = create_agent_server(
            data_dir=tmp_path / "purposes5",
            profiles=[prof],
            providers=[router_prov],
            protocol=proto,
            model_error_policy=_record_policy,
        )
        try:
            sess = await srv.create_session(profile_id="p")
            await sess.submit("t1")
            await sess.when_idle(timeout_s=5.0)
            await sess.submit("t2")
            await sess.when_idle(timeout_s=5.0)

            sb = await sess.conversations.foreground().sideband(directive_prompt="sb")
            assert sb["text"] == "sb-ok"

            pr = await sess.conversations.foreground().probe(prompt="pr")
            assert pr["text"] == "probe-ok"

            cv = await sess.compact("main")
            assert cv is not None

            await sess.submit("recall now")
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["status"] == "completed"
            assert sess.turns("main")[-1]["output"] == "turn3-complete"

            assert [p for p, _, _, _ in seen] == ["turn", "sideband", "probe", "compaction", "recall"]
            for purpose_v, pid_v, proto_v, tid_v in seen:
                assert pid_v == "router"
                assert proto_v == "anthropic-messages"
                if purpose_v == "turn":
                    assert isinstance(tid_v, str) and tid_v
                else:
                    assert tid_v is None
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_v1_4_0_layer2_fail_closed_all_3_reasons_and_graceful_subcall_degradation(tmp_path: Path) -> None:
    async def run() -> None:
        async def _make_coro() -> ModelErrorDecision:
            return ModelErrorDecision.default()

        mode = {"kind": "throw", "bad_val": None}

        def _bad_policy(_ctx: ModelErrorContext) -> Any:
            if mode["kind"] == "throw":
                raise RuntimeError("boom inside policy")
            if mode["kind"] == "async":
                return _make_coro()
            return mode["bad_val"]

        upstream_err = ModelError(
            "transport",
            retryable=True,
            details={"transport": {"source": "http-response-5xx", "elapsedMs": 12, "status": 502}},
        )

        # 1) All 3 fail-closed reasons on turn, sideband, probe — preserving attempt:1 original error & partial usage, zero RuntimeWarning!
        prof = define_profile(
            id="p",
            instructions="Fail closed",
            models={"default": "prov/m"},
            context={"compaction": {}, "recall": {"synthesis": True}},
            limits={"modelRetry": {"maxAttempts": 3, "initialDelayMs": 0, "maxDelayMs": 0}},
        )
        proto = _ScriptedProto([
            # Turn 1 (callback-threw) with partial usage
            [{"type": "usage", "usage": {"input": 41}, "finalFields": ["input"]}, upstream_err],
            # Turn 2 (async-callback)
            [{"type": "usage", "usage": {"input": 42}, "finalFields": ["input"]}, upstream_err],
            # Turn 3 (invalid-decision)
            [{"type": "usage", "usage": {"input": 43}, "finalFields": ["input"]}, upstream_err],
            # sideband (callback-threw)
            [{"type": "usage", "usage": {"input": 44}, "finalFields": ["input"]}, upstream_err],
            # probe (async-callback)
            [{"type": "usage", "usage": {"input": 45}, "finalFields": ["input"]}, upstream_err],
            # probe (invalid-decision)
            [{"type": "usage", "usage": {"input": 46}, "finalFields": ["input"]}, upstream_err],
        ])

        srv = create_agent_server(
            data_dir=tmp_path / "fail_closed",
            profiles=[prof],
            providers=[_make_provider()],
            protocol=proto,
            model_error_policy=_bad_policy,
        )
        try:
            sess = await srv.create_session(profile_id="p")
            ws = sess.watch()
            await ws.__anext__()

            with warnings.catch_warnings(record=True) as caught_warnings:
                warnings.simplefilter("always", RuntimeWarning)

                for expected_reason, cfg in (
                    ("callback-threw", ("throw", None)),
                    ("async-callback", ("async", None)),
                    ("invalid-decision", ("bad", {"action": "retry", "delay_ms": -5})),
                ):
                    mode["kind"], mode["bad_val"] = cfg
                    calls_before = len(proto.calls)
                    await sess.submit(f"trigger-{expected_reason}")
                    await sess.when_idle(timeout_s=5.0)
                    # Zero retries!
                    assert len(proto.calls) == calls_before + 1
                    ft = sess.turns("main")[-1]
                    assert ft["status"] == "failed"
                    assert ft["code"] == "invalid-model-error-policy"
                    assert "retryable" not in ft  # non-model ServiceError MUST omit retryable!
                    assert ft["details"] == {"reason": expected_reason}

                # Sideband & probe raise 400 invalid-model-error-policy directly
                mode["kind"] = "throw"
                with pytest.raises(ServiceError) as exc_sb:
                    await sess.conversations.foreground().sideband(directive_prompt="sb fail")
                assert exc_sb.value.code == "invalid-model-error-policy" and exc_sb.value.status == 400
                assert exc_sb.value.details == {"reason": "callback-threw"}

                mode["kind"] = "async"
                with pytest.raises(ServiceError) as exc_pr1:
                    await sess.conversations.foreground().probe(prompt="pr async")
                assert exc_pr1.value.code == "invalid-model-error-policy" and exc_pr1.value.status == 400
                assert exc_pr1.value.details == {"reason": "async-callback"}

                mode["kind"], mode["bad_val"] = "bad", {"action": "fail", "delay_ms": 0}
                with pytest.raises(ServiceError) as exc_pr2:
                    await sess.conversations.foreground().probe(prompt="pr bad")
                assert exc_pr2.value.code == "invalid-model-error-policy" and exc_pr2.value.status == 400
                assert exc_pr2.value.details == {"reason": "invalid-decision"}

            # ZERO RuntimeWarning for unawaited coroutines!
            coro_warnings = [w for w in caught_warnings if "was never awaited" in str(w.message)]
            assert coro_warnings == [], f"leaked unawaited coroutine warnings: {coro_warnings}"

            # Every persisted attempt:1 kept original upstream transport error & partial usage!
            atts = [v for k, v in sess._journal.records.items() if k.startswith("attempt:")]
            assert len(atts) == 6
            assert all(a["number"] == 1 for a in atts)
            assert all(a["error"]["code"] == "transport" for a in atts)
            assert sorted(a["usage"]["input"] for a in atts) == [41, 42, 43, 44, 45, 46]

            evs = await _drain_watch(ws)
            assert [e for e in evs if e["type"] == "attempt_retry"] == []
            tf_evs = [e for e in evs if e["type"] == "turn_failed"]
            assert [e["details"]["reason"] for e in tf_evs] == [
                "callback-threw",
                "async-callback",
                "invalid-decision",
            ]
            await ws.aclose()
            await sess.close()
        finally:
            await srv.close()

        # 2) Exhaustive invalid-decision shape matrix (both dict & dataclass)
        invalid_returns: list[Any] = [
            None,
            "fail",
            123,
            [],
            DefaultModelErrorDecision("fail"),
            {"action": "unknown"},
            {"action": "default", "extra": 1},
            {"action": "fail", "delay_ms": 0},
            {"action": "fail", "delayMs": 0},
            {"action": "compact_and_retry", "delay_ms": 0},
            {"action": "retry", "delay_ms": 10, "delayMs": 10},
            {"action": "retry", "delay_ms": None},
            {"action": "retry", "delay_ms": True},
            {"action": "retry", "delay_ms": -1},
            {"action": "retry", "delay_ms": 1.5},
            {"action": "retry", "delay_ms": 2**53},
            {"action": "retry", "delay_ms": "10"},
            {"action": "retry", "unknown": 1},
            ModelErrorDecision(action="unknown"),  # type: ignore[arg-type]
            ModelErrorDecision(action="fail", delay_ms=0),
            ModelErrorDecision(action="default", delay_ms=1),
            ModelErrorDecision(action="compact_and_retry", delay_ms=0),
            ModelErrorDecision.retry(delay_ms=-1),
            ModelErrorDecision.retry(delay_ms=True),  # type: ignore[arg-type]
            ModelErrorDecision.retry(delay_ms=1.5),  # type: ignore[arg-type]
            ModelErrorDecision.retry(delay_ms=2**53),
        ]
        for bad_ret in invalid_returns:
            res = evaluate_model_error_policy(
                policy=lambda _ctx, b=bad_ret: b,
                session_id="s",
                conversation_id="main",
                turn_id="t1",
                profile_id="p",
                purpose="turn",
                request_ref="r1",
                model="prov/m",
                provider_id="prov",
                protocol="chat-completions",
                attempt_number=1,
                retry_policy={"maxAttempts": 3, "initialDelayMs": 0, "maxDelayMs": 100, "retryOnMidStream": True},
                had_delta=False,
                overflow_compacted=False,
                compaction_configured=False,
                has_model_call_budget=True,
                get_remaining_turn_ms=None,
                error=upstream_err,
            )
            assert res.action == "policy_error", f"expected invalid-decision for {bad_ret!r}, got {res}"
            assert res.policy_error is not None
            assert res.policy_error.code == "invalid-model-error-policy"
            assert res.policy_error.status == 400
            assert res.policy_error.details == {"reason": "invalid-decision"}

        # 3) Graceful degradation on compaction & recall sub-calls when policy throws!
        def _throw_on_subcalls(ctx: ModelErrorContext) -> ModelErrorDecision:
            if ctx.purpose in ("compaction", "recall"):
                raise RuntimeError(f"boom on {ctx.purpose}")
            return ModelErrorDecision.default()

        comp_plan = json.dumps({
            "spans": [
                {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Summary", "preservedRefs": None},
                {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": None, "preservedRefs": None},
            ]
        })
        sub_proto = _ScriptedProto([
            # Turn 1 & 2 seed archive > 12_000 chars
            {"text": "BIG_" + ("Z" * 13_000)},
            {"text": "u2-done"},
            # Manual compact succeeds first so recall_context is mounted
            {"text": comp_plan},
            # Turn 3 invokes recall_context -> recall synthesis fails + policy throws -> degrades to verbatim + synthesisStatus="unavailable"!
            {
                "text": "",
                "stop": "tools",
                "toolCalls": [{
                    "id": "rc_deg",
                    "name": "recall_context",
                    "arguments": json.dumps({"startUnitId": "u_1", "endUnitId": "u_2", "question": "Summarize?"}),
                }],
            },
            upstream_err,  # recall synthesis fails -> _throw_on_subcalls throws -> degrades cleanly!
            {"text": "turn3-survived-recall-policy-crash"},
            # Turn 4 hits upstream context-overflow -> BlockingCompact fails + policy throws -> compaction_settled(failed), turn surfaces original context-overflow!
            ModelError("context-overflow", False, details={"status": 400, "upstream": {"type": "invalid_request"}}),
            upstream_err,  # compaction call fails -> _throw_on_subcalls throws -> BlockingCompact degrades cleanly!
        ])
        srv_sub = create_agent_server(
            data_dir=tmp_path / "sub_degrade",
            profiles=[prof],
            providers=[_make_provider()],
            protocol=sub_proto,
            model_error_policy=_throw_on_subcalls,
        )
        try:
            ss = await srv_sub.create_session(profile_id="p")
            ws_sub = ss.watch()
            await ws_sub.__anext__()

            await ss.submit("seed 1")
            await ss.when_idle(timeout_s=5.0)
            await ss.submit("seed 2")
            await ss.when_idle(timeout_s=5.0)
            cv = await ss.compact("main")
            assert cv is not None

            # Recall synthesis policy crash degrades gracefully without crashing main turn!
            await ss.submit("do recall")
            await ss.when_idle(timeout_s=5.0)
            t3 = ss.turns("main")[-1]
            assert t3["status"] == "completed" and t3["output"] == "turn3-survived-recall-policy-crash"
            rc_fact = next(f for f in ss.tool_facts("main") if f["name"] == "recall_context")
            assert rc_fact["status"] == "succeeded"
            rc_val = ss.tool_value(rc_fact["callRef"])
            assert rc_val["mode"] == "verbatim" and rc_val["synthesisStatus"] == "unavailable"

            # Compaction policy crash settles compaction_settled(failed) and NEVER masks upstream context-overflow!
            await ss.submit("trigger overflow compact crash")
            await ss.when_idle(timeout_s=5.0)
            t4 = ss.turns("main")[-1]
            assert t4["status"] == "failed" and t4["code"] == "context-overflow"
            evs_sub = await _drain_watch(ws_sub)
            settled = [e for e in evs_sub if e["type"] == "compaction_settled"]
            assert any(e["status"] == "failed" and e["compacted"] is False for e in settled)

            await ws_sub.aclose()
            await ss.close()
        finally:
            await srv_sub.close()

    asyncio.run(run())


# ============================================================================
# 10. Adversarial Review Regression Fixes (P1-1, P1-2, P1-4, P2-1, P2-2)
# ============================================================================


def test_v1_4_0_review_p1_1_scrub_url_credentials_authority_scanner() -> None:
    # Unencoded `@` inside password scrubs up to the LAST `@` in the authority.
    assert scrub_url_credentials("https://user:p@ss@word@proxy.example.com:3128/path") == (
        "https://***@proxy.example.com:3128/path"
    )
    # Pathless URL comma-adjacent to a proxy URL must terminate authority at `,`.
    assert scrub_url_credentials(
        "target=https://api.openai.com,proxy=http://alice:s3cr3t@proxy:8080/v1"
    ) == "target=https://api.openai.com,proxy=http://***@proxy:8080/v1"
    # IPv6 literal host & port preserved intact.
    assert scrub_url_credentials("http://user:p@ss@[::1]:8080/v1") == (
        "http://***@[::1]:8080/v1"
    )
    # Percent-encoded `@` (`%40`) inside userinfo scrubbed cleanly.
    assert scrub_url_credentials("https://user%40corp:p%40ss@proxy.example.com:8443/api") == (
        "https://***@proxy.example.com:8443/api"
    )
    # `@` in query, fragment, and path MUST remain untouched.
    assert scrub_url_credentials("https://api.example.com?user=a@b.com") == (
        "https://api.example.com?user=a@b.com"
    )
    assert scrub_url_credentials("https://api.example.com#section=a@b.com") == (
        "https://api.example.com#section=a@b.com"
    )
    assert scrub_url_credentials("https://api.example.com/users/a@b.com") == (
        "https://api.example.com/users/a@b.com"
    )
    # Other delimiters (`"`, `'`, `;`, `)`, `<`, `>`, next `://`) terminate authority cleanly.
    assert scrub_url_credentials(
        'connect "https://api.openai.com" via <http://u:p@1@proxy:8080>; fallback=(https://u2:p2@b:443)'
    ) == 'connect "https://api.openai.com" via <http://***@proxy:8080>; fallback=(https://***@b:443)'
    assert scrub_url_credentials(
        "https://api.openai.comhttp://alice:secret@proxy:8080/v1"
    ) == "https://api.openai.comhttp://***@proxy:8080/v1"


def test_v1_4_0_review_p1_2_oversized_sse_frames_never_retain_parsed_json() -> None:
    async def run() -> None:
        # 1) 70 KiB valid JSON SSE error frame
        big_err_frame = json.dumps(
            {"error": {"code": "rate_limit_exceeded", "message": "E" * 70_000}},
            separators=(",", ":"),
        ).encode("utf-8")
        assert len(big_err_frame) > MAX_RAW_BODY_BYTES

        # 2) 70 KiB valid JSON array SSE frame (`non-object-frame` via `parse_json_object_frame`)
        big_array_frame = json.dumps(["A" * 70_000], separators=(",", ":")).encode("utf-8")
        assert len(big_array_frame) > MAX_RAW_BODY_BYTES

        responses = [
            _http_response(
                200,
                "OK",
                b"data: " + big_err_frame + b"\n\n",
                content_type="text/event-stream",
                extra_headers=["x-request-id: req-70k-err"],
            ),
            _http_response(
                200,
                "OK",
                b"data: " + big_array_frame + b"\n\n",
                content_type="text/event-stream",
                extra_headers=["x-request-id: req-70k-arr"],
            ),
        ]
        idx = 0

        async def _handler(_head: bytes, _body: bytes, _r, writer) -> None:
            nonlocal idx
            raw_resp = responses[idx]
            idx += 1
            writer.write(raw_resp)
            await writer.drain()

        http_srv, base_url = await _start_raw_http_server(_handler)
        proto = ChatCompletions()
        try:
            prov = _make_provider(base_url, "chat-completions")
            req = {
                "provider": prov,
                "secret": "sk-test",
                "payload": {
                    "model": "m",
                    "messages": [{"role": "user", "content": "hi"}],
                    "maxOutputTokens": 64,
                },
            }

            with pytest.raises(ModelError) as e_err:
                async for _ in proto.stream(req):
                    pass
            assert e_err.value.code == "rate-limit"
            assert e_err.value.raw is not None
            assert e_err.value.raw.truncated is True
            assert e_err.value.raw.body is not None
            assert len(e_err.value.raw.body.encode("utf-8")) <= MAX_RAW_BODY_BYTES
            assert e_err.value.raw.json is None
            assert e_err.value.raw.request_id == "req-70k-err"

            with pytest.raises(ModelError) as e_arr:
                async for _ in proto.stream(req):
                    pass
            assert e_arr.value.code == "invalid-stream"
            assert e_arr.value.details == {"reason": "non-object-frame"}
            assert e_arr.value.raw is not None
            assert e_arr.value.raw.truncated is True
            assert e_arr.value.raw.body is not None
            assert len(e_arr.value.raw.body.encode("utf-8")) <= MAX_RAW_BODY_BYTES
            assert e_arr.value.raw.json is None
            assert e_arr.value.raw.request_id == "req-70k-arr"
        finally:
            await proto.close()
            http_srv.close()
            await http_srv.wait_closed()

    asyncio.run(run())


def test_v1_4_0_review_p1_4_sideband_and_probe_closing_guard_skips_policy(tmp_path: Path) -> None:
    async def run() -> None:
        policy_calls: list[tuple[str, str]] = []

        def _policy(ctx: ModelErrorContext) -> ModelErrorDecision:
            policy_calls.append((ctx.conversation_id, ctx.purpose))
            return ModelErrorDecision.retry(delay_ms=0)

        sb_started = asyncio.Event()
        sb_release = asyncio.Event()
        pr_started = asyncio.Event()
        pr_release = asyncio.Event()
        closing_started = asyncio.Event()
        closing_release = asyncio.Event()

        async def _wait(ev_started: asyncio.Event, ev_release: asyncio.Event) -> None:
            ev_started.set()
            await ev_release.wait()

        err = ModelError(
            "transport",
            retryable=True,
            details={"transport": {"source": "http-response-5xx", "elapsedMs": 5, "status": 502}},
        )

        proto = _ScriptedProto([
            # 1) sideband on initially-open child1 -> child1 closes mid-call -> fails -> NO policy call
            [lambda: _wait(sb_started, sb_release), err],
            # 2) probe on initially-open child2 -> child2 closes mid-call -> fails -> NO policy call
            [lambda: _wait(pr_started, pr_release), err],
            # 3) probe on initially-open child3 -> child3 enters closing mid-call -> fails -> NO policy call
            [lambda: _wait(closing_started, closing_release), err],
            # 4) read-only probe on ALREADY-CLOSED child1 -> policy IS invoked & retries to success
            err,
            {"text": "closed-probe-ok"},
        ])

        prof = define_profile(
            id="p",
            instructions="Sideband close guard",
            models={"default": "prov/m"},
            limits={"modelRetry": {"maxAttempts": 3, "initialDelayMs": 0, "maxDelayMs": 0}},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "sb_close_guard",
            profiles=[prof],
            providers=[_make_provider()],
            protocol=proto,
            model_error_policy=_policy,
        )
        try:
            sess = await srv.create_session(profile_id="p")

            # Case 1: initially-open child1 closes mid-sideband failure
            c1 = await sess.conversations.create(profile_id="p", parent_id="main")
            sb_task = asyncio.create_task(c1.sideband(directive_prompt="sb-mid-close"))
            await sb_started.wait()
            await c1.terminate()
            sb_release.set()
            with pytest.raises(ModelError) as exc1:
                await sb_task
            assert exc1.value.code == "transport"
            assert policy_calls == []

            # Case 2: initially-open child2 closes mid-probe failure
            c2 = await sess.conversations.create(profile_id="p", parent_id="main")
            pr_task = asyncio.create_task(c2.probe(prompt="probe-mid-close"))
            await pr_started.wait()
            await c2.terminate()
            pr_release.set()
            with pytest.raises(ModelError) as exc2:
                await pr_task
            assert exc2.value.code == "transport"
            assert policy_calls == []

            # Case 3: initially-open child3 enters closing (`is_closing(cid)`) mid-probe failure
            c3 = await sess.conversations.create(profile_id="p", parent_id="main")
            pr3_task = asyncio.create_task(c3.probe(prompt="probe-mid-closing"))
            await closing_started.wait()
            sess._closing_conversations[c3.id] = 1
            try:
                closing_release.set()
                with pytest.raises(ModelError) as exc3:
                    await pr3_task
                assert exc3.value.code == "transport"
                assert policy_calls == []
            finally:
                sess._closing_conversations.pop(c3.id, None)

            # Case 4: read-only probe on ALREADY-CLOSED child1 preserves policy evaluation & retry
            res = await c1.probe(prompt="probe-already-closed")
            assert res["text"] == "closed-probe-ok"
            assert policy_calls == [(c1.id, "probe")]

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_v1_4_0_review_p2_1_non_sse_stream_read_exception_preserves_retry_after() -> None:
    async def run() -> None:
        async def _handler(_head: bytes, _body: bytes, _r, writer) -> None:
            head = (
                "HTTP/1.1 200 OK\r\n"
                "Content-Type: application/json\r\n"
                "Retry-After: 42\r\n"
                "X-Request-Id: req-2xx-non-sse-drop\r\n"
                "Content-Length: 500\r\n"
                "Connection: close\r\n\r\n"
                '{"partial":'
            ).encode("ascii")
            writer.write(head)
            await writer.drain()
            # Close prematurely so `_read_non_sse_body` raises a payload error.

        http_srv, base_url = await _start_raw_http_server(_handler)
        proto = ChatCompletions()
        try:
            req = {
                "provider": _make_provider(base_url, "chat-completions"),
                "secret": "sk-test",
                "payload": {
                    "model": "m",
                    "messages": [{"role": "user", "content": "hi"}],
                    "maxOutputTokens": 64,
                },
            }
            with pytest.raises(ModelError) as exc_info:
                async for _ in proto.stream(req):
                    pass
            err = exc_info.value
            assert err.code == "transport"
            assert err.details is not None
            assert err.details["transport"]["source"] == "stream-read-exception"
            assert err.raw is not None
            assert err.raw.http_status == 200
            assert err.raw.content_type == "application/json"
            assert err.raw.retry_after == "42"
            assert err.raw.request_id == "req-2xx-non-sse-drop"
            assert isinstance(err.raw.cause, str) and len(err.raw.cause) > 0
        finally:
            await proto.close()
            http_srv.close()
            await http_srv.wait_closed()

    asyncio.run(run())


def test_v1_4_0_review_p2_2_policy_mapping_asyncgen_hostile_and_cause_chain(tmp_path: Path) -> None:
    # 1) Startup rejection of `async def` generator functions (direct, partial, callable.__call__)
    #    and non-str objects whose `__eq__` returns True for `"default"`.
    async def _async_gen_policy(_ctx: ModelErrorContext):
        yield ModelErrorDecision.default()

    class _AsyncGenCallable:
        async def __call__(self, _ctx: ModelErrorContext):
            yield ModelErrorDecision.default()

    class _FakeDefaultEq:
        def __eq__(self, other: object) -> bool:
            return other == DEFAULT_MODEL_ERROR_POLICY

    prof = define_profile(id="p", instructions="Check", models={"default": "prov/m"})
    for bad_pol in (
        _async_gen_policy,
        functools.partial(_async_gen_policy),
        _AsyncGenCallable(),
        _FakeDefaultEq(),
    ):
        with pytest.raises(ServiceError) as exc_cfg:
            create_agent_server(
                data_dir=tmp_path / "should_not_exist",
                profiles=[prof],
                providers=[_make_provider()],
                model_error_policy=bad_pol,  # type: ignore[arg-type]
            )
        assert exc_cfg.value.code == "invalid-server-config"
        assert exc_cfg.value.status == 400
        assert exc_cfg.value.details == {"field": "modelErrorPolicy"}
    assert not (tmp_path / "should_not_exist").exists()

    upstream_err = ModelError(
        "transport",
        retryable=True,
        details={"transport": {"source": "http-response-5xx", "elapsedMs": 10, "status": 502}},
    )
    retry_policy = {"maxAttempts": 3, "initialDelayMs": 10, "maxDelayMs": 100, "retryOnMidStream": True}

    def _eval(pol: Any):
        return evaluate_model_error_policy(
            policy=pol,
            session_id="s",
            conversation_id="main",
            turn_id="t1",
            profile_id="p",
            purpose="turn",
            request_ref="r1",
            model="prov/m",
            provider_id="prov",
            protocol="chat-completions",
            attempt_number=1,
            retry_policy=retry_policy,
            had_delta=False,
            overflow_compacted=False,
            compaction_configured=False,
            has_model_call_budget=True,
            get_remaining_turn_ms=None,
            error=upstream_err,
        )

    # 2) MappingProxyType decisions accepted cleanly (matches `Mapping[str, Any]` type annotation)
    res_retry = _eval(lambda _ctx: MappingProxyType({"action": "retry", "delay_ms": 25}))
    assert res_retry.action == "retry" and res_retry.delay_ms == 25

    res_retry_camel = _eval(lambda _ctx: MappingProxyType({"action": "retry", "delayMs": 33}))
    assert res_retry_camel.action == "retry" and res_retry_camel.delay_ms == 33

    res_fail = _eval(lambda _ctx: MappingProxyType({"action": "fail"}))
    assert res_fail.action == "fail"

    res_def = _eval(lambda _ctx: MappingProxyType({"action": "default"}))
    assert res_def.action == "retry"

    # Callable whose `__eq__` returns True for `"default"` MUST still be called (not skipped)
    called_eq_callable = []

    class _CallableEqDefault:
        def __eq__(self, other: object) -> bool:
            return other == DEFAULT_MODEL_ERROR_POLICY

        def __call__(self, _ctx: ModelErrorContext) -> ModelErrorDecision:
            called_eq_callable.append(True)
            return ModelErrorDecision.fail()

    res_eq_call = _eval(_CallableEqDefault())
    assert called_eq_callable == [True]
    assert res_eq_call.action == "fail"

    # 3) Hostile Mappings and properties raising post-call fail closed cleanly with `callback-threw`
    class _HostileKeysMapping(Mapping[str, Any]):
        def __getitem__(self, key: str) -> Any:
            return "fail" if key == "action" else None

        def __iter__(self):
            raise RuntimeError("boom in __iter__")

        def __len__(self) -> int:
            return 1

        def keys(self):  # type: ignore[override]
            raise RuntimeError("boom in .keys()")

    class _HostileGetItemMapping(Mapping[str, Any]):
        def __getitem__(self, _key: str) -> Any:
            raise RuntimeError("boom in __getitem__")

        def __iter__(self):
            return iter(("action",))

        def __len__(self) -> int:
            return 1

    class _HostileDecision(ModelErrorDecision):
        def __init__(self) -> None:
            pass

        @property
        def action(self):  # type: ignore[override]
            raise RuntimeError("boom in .action")

    class _HostileDelayDecision(ModelErrorDecision):
        def __init__(self) -> None:
            pass

        @property
        def action(self):  # type: ignore[override]
            return "retry"

        @property
        def delay_ms(self):  # type: ignore[override]
            raise RuntimeError("boom in .delay_ms")

    class _HostileClassProp:
        @property
        def __class__(self):  # type: ignore[override]
            raise RuntimeError("boom in __class__")

    for hostile in (
        _HostileKeysMapping(),
        _HostileGetItemMapping(),
        _HostileDecision(),
        _HostileDelayDecision(),
        _HostileClassProp(),
    ):
        res_h = _eval(lambda _ctx, h=hostile: h)
        assert res_h.action == "policy_error"
        assert res_h.policy_error is not None
        assert res_h.policy_error.code == "invalid-model-error-policy"
        assert res_h.policy_error.status == 400
        assert res_h.policy_error.details == {"reason": "callback-threw"}

    # 4) Chained `__cause__` formatting, credential scrubbing across chain, dedupe, cycle-safety, and 4096 B bound
    inner = OSError("TLS failed via https://alice:p@ss@word@proxy.corp:3128/connect")
    mid = ConnectionError("target=https://api.openai.com,proxy=http://bob:s3cr3t@[::1]:8080/v1")
    mid.__cause__ = inner
    outer = RuntimeError("request send failed")
    outer.__cause__ = mid

    formatted = format_raw_cause(outer)
    assert formatted is not None
    assert "RuntimeError: request send failed" in formatted
    assert "ConnectionError: target=https://api.openai.com,proxy=http://***@[::1]:8080/v1" in formatted
    assert "OSError: TLS failed via https://***@proxy.corp:3128/connect" in formatted
    assert "alice" not in formatted and "p@ss" not in formatted
    assert "bob" not in formatted and "s3cr3t" not in formatted

    # Cycle safety
    c_a = RuntimeError("cycle A")
    c_b = OSError("cycle B")
    c_a.__cause__ = c_b
    c_b.__cause__ = c_a
    cyc_formatted = format_raw_cause(c_a)
    assert cyc_formatted == "RuntimeError: cycle A; caused by: OSError: cycle B"

    # Deep chain bounded & final output <= 4096 UTF-8 bytes with credentials scrubbed before truncation
    head = RuntimeError("http://u0:secret0@proxy0:8080 " + ("X" * 2000))
    cur_exc: BaseException = head
    for i in range(1, 12):
        nxt_exc = OSError(f"link-{i} http://u{i}:secret{i}@proxy{i}:8080 " + ("Y" * 1000))
        cur_exc.__cause__ = nxt_exc
        cur_exc = nxt_exc
    bounded = format_raw_cause(head)
    assert bounded is not None
    assert len(bounded.encode("utf-8")) <= 4096
    assert "secret0" not in bounded and "secret1" not in bounded and "secret2" not in bounded
    assert "http://***@proxy0:8080" in bounded
    assert "link-6" not in bounded

