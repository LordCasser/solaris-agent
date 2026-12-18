"""v1.1.0 Upstream Error Diagnostics (<= 4096 UTF-8 B, zero redaction) & Overflow Parity Tests.

Covers:
1. Package version alignment to ``1.1.0`` (``__version__``, ``pyproject.toml``, ``uv.lock``) and
   ``MAX_UPSTREAM_MESSAGE_BYTES == 4096`` with UTF-8 codepoint-boundary ``truncate_utf8_bytes``.
2. Strict per-code ``public_diagnostics(code, details)`` 9-code allowlist (including
   ``invalid-stream`` mutual exclusion, unknown-key / out-of-range stripping, 512..4096-byte
   intact preservation, >4096-byte CJK/emoji truncation, and zero SDK-side redaction).
3. All 3 wire paths in ``llm/wire.py`` (HTTP non-2xx including 400/401/403/407/413/429/502,
   plain-text vs HTML skipping, 2xx non-SSE error objects, and SSE error frames).
4. End-to-end persistence & observation continuity across ``attempt.error.details``,
   ``turn.error.details``, live ``WatchStream`` (``attempt_retry`` & ``turn_failed``),
   live ``Session.turns()``, cold reopened ``Session.turns()``, and ``SessionInspector.turns()``.
5. ``_GENERIC_OVERFLOW_ERROR_TYPES`` parity (``invalid_request`` + ASCII case-insensitive match
   + numeric JSON ``code`` rejection including ``float``) and real HTTP automatic
   BlockingCompact recovery on HTTP 400 ``invalid_request`` / ``INVALID_REQUEST`` overflow.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import time
import tomllib
from typing import Any

import pytest

import solaris_agent
from solaris_agent import (
    DefaultProtocol,
    ModelError,
    UpstreamRawError,
    __version__,
    create_agent_server,
    define_profile,
)
from solaris_agent.llm import (
    AnthropicMessages,
    ChatCompletions,
    MAX_UPSTREAM_MESSAGE_BYTES,
    OpenAIResponses,
    public_diagnostics,
    truncate_utf8_bytes,
)
from solaris_agent.llm.wire import (
    _GENERIC_OVERFLOW_ERROR_TYPES,
    _from_error_object,
    _non_2xx_error,
    _non_sse_error,
    _stream_error,
)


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


def _make_provider(base_url: str, proto_type: str = "chat-completions") -> dict[str, Any]:
    return {
        "id": "prov",
        "type": proto_type,
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "api-key"},
        "models": [{"id": "m", "contextTokens": 16_000, "maxOutputTokens": 512}],
    }


def _make_request(base_url: str, proto_type: str = "chat-completions") -> dict[str, Any]:
    return {
        "provider": _make_provider(base_url, proto_type),
        "secret": "sk-test-secret",
        "payload": {
            "model": "m",
            "messages": [{"role": "user", "content": "hello"}],
            "maxOutputTokens": 512,
        },
    }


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


def _chat_sse_reply(text: str) -> bytes:
    c1 = json.dumps(
        {"choices": [{"index": 0, "delta": {"content": text}, "finish_reason": None}]},
        separators=(",", ":"),
    )
    c2 = json.dumps(
        {
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 12, "completion_tokens": 5},
        },
        separators=(",", ":"),
    )
    return f"data: {c1}\n\ndata: {c2}\n\ndata: [DONE]\n\n".encode("utf-8")


# ============================================================================
# 1. Version, Constants, and UTF-8 Codepoint-Boundary Truncation (4096 B)
# ============================================================================


def test_v1_1_0_version_constants_and_truncate_utf8_bytes() -> None:
    assert __version__ == "2.0.1"
    assert solaris_agent.__version__ == "2.0.1"
    assert MAX_UPSTREAM_MESSAGE_BYTES == 4096
    assert "invalid_request" in _GENERIC_OVERFLOW_ERROR_TYPES

    py_root = Path(__file__).resolve().parents[1]
    pyproject = tomllib.loads((py_root / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["version"] == "2.0.1"
    assert pyproject["project"]["dependencies"] == []
    uv_lock = (py_root / "uv.lock").read_text(encoding="utf-8")
    assert 'name = "solaris-agent"\nversion = "2.0.1"' in uv_lock

    # Trimming and empty/invalid bounds
    assert truncate_utf8_bytes("", 4096) is None
    assert truncate_utf8_bytes("   \t\r\n  ", 4096) is None
    assert truncate_utf8_bytes("hello", 0) is None
    assert truncate_utf8_bytes("hello", -10) is None
    assert truncate_utf8_bytes("  trimmed text \n", 4096) == "trimmed text"

    # Zero SDK-side redaction: Bearer, sk-, URLs, credentials preserved verbatim
    raw_secret = "  Authorization: Bearer sk-live-secret-999 at https://api.internal.local/v1?key=abc  "
    assert truncate_utf8_bytes(raw_secret, MAX_UPSTREAM_MESSAGE_BYTES) == raw_secret.strip()

    # Messages between 512 and 4096 UTF-8 bytes are preserved intact without truncation
    mid_ascii = "A" * 1024
    assert truncate_utf8_bytes(mid_ascii, MAX_UPSTREAM_MESSAGE_BYTES) == mid_ascii

    mid_multi = ("中文验证🚀" * 200)  # (4*3 + 4)*200 = 3200 UTF-8 bytes (> 512, < 4096)
    assert 512 < len(mid_multi.encode("utf-8")) < 4096
    assert truncate_utf8_bytes(mid_multi, MAX_UPSTREAM_MESSAGE_BYTES) == mid_multi

    exact_4096 = "B" * 4096
    assert truncate_utf8_bytes(exact_4096, MAX_UPSTREAM_MESSAGE_BYTES) == exact_4096

    # > 4096 UTF-8 bytes with multi-byte CJK (3 B) and emoji (4 B): safe codepoint boundary
    # 4094 ASCII bytes + 4-byte emoji = 4098 bytes -> cuts cleanly to 4094 bytes (no split emoji)
    over_emoji = ("x" * 4094) + "🚀tail"
    trunc_emoji = truncate_utf8_bytes(over_emoji, MAX_UPSTREAM_MESSAGE_BYTES)
    assert trunc_emoji == "x" * 4094
    assert len(trunc_emoji.encode("utf-8")) <= MAX_UPSTREAM_MESSAGE_BYTES

    # Pure 3-byte CJK: 1366 * 3 = 4098 bytes -> 1365 chars = 4095 bytes
    over_cjk = "汉" * 1366
    trunc_cjk = truncate_utf8_bytes(over_cjk, MAX_UPSTREAM_MESSAGE_BYTES)
    assert trunc_cjk == "汉" * 1365
    assert len(trunc_cjk.encode("utf-8")) == 4095

    # Pure 4-byte emoji: 1025 * 4 = 4100 bytes -> 1024 chars = 4096 bytes
    over_rocket = "🚀" * 1025
    trunc_rocket = truncate_utf8_bytes(over_rocket, MAX_UPSTREAM_MESSAGE_BYTES)
    assert trunc_rocket == "🚀" * 1024
    assert len(trunc_rocket.encode("utf-8")) == 4096

    # Single multi-byte char exceeding tiny max_bytes returns None
    assert truncate_utf8_bytes("中", 2) is None
    assert truncate_utf8_bytes("🚀", 3) is None

    # Lone surrogate does not raise UnicodeEncodeError
    surr = truncate_utf8_bytes("ok\ud800end", 64)
    assert surr is not None and surr.encode("utf-8")


# ============================================================================
# 2. public_diagnostics(code, details) 9-Code Allowlist & Hygiene
# ============================================================================


def test_v1_1_0_public_diagnostics_allowlist_and_sanitization() -> None:
    mid_msg = "Bearer sk-raw-mid " + ("中" * 300)  # > 512 B, < 4096 B
    assert 512 < len(mid_msg.encode("utf-8")) < 4096
    over_msg = ("e" * 4095) + "🚀overflow"

    # 1. transport: requires valid transport object; optionally attaches upstream
    assert public_diagnostics("transport", {"upstream": {"type": "bad_gateway", "message": "oops"}}) is None
    assert public_diagnostics(
        "transport",
        {
            "transport": {"source": "http-response-5xx", "elapsedMs": 12, "status": 502, "extra": "drop"},
            "upstream": {"type": "bad_gateway", "code": "gw_502", "message": mid_msg, "raw": "drop"},
            "unknown": True,
        },
    ) == {
        "transport": {"source": "http-response-5xx", "elapsedMs": 12, "status": 502},
        "upstream": {"type": "bad_gateway", "code": "gw_502", "message": mid_msg},
    }

    # 2. incomplete-stream & 3. stream-idle-timeout: unchanged, strip upstream/status/unknown
    assert public_diagnostics(
        "incomplete-stream",
        {"elapsedMs": 50, "bytes": 100, "status": 200, "upstream": {"message": "drop"}},
    ) == {"elapsedMs": 50, "bytes": 100}
    assert public_diagnostics(
        "stream-idle-timeout",
        {"limit": 1000, "elapsedMs": 1005, "upstream": {"message": "drop"}},
    ) == {"limit": 1000, "elapsedMs": 1005}

    # 4. rate-limit: {status?: 429, retryAfterMs?, upstream?}
    assert public_diagnostics(
        "rate-limit",
        {"status": 429, "retryAfterMs": 2000, "upstream": {"type": "rate_limit_error", "message": "slow"}, "x": 1},
    ) == {"status": 429, "retryAfterMs": 2000, "upstream": {"type": "rate_limit_error", "message": "slow"}}
    assert public_diagnostics("rate-limit", {"status": 500, "retryAfterMs": -1, "upstream": {"type": "bad space"}}) is None
    assert public_diagnostics("rate-limit", {"status": True, "retryAfterMs": True}) is None

    # 5. model-error: {status?: 200..=599, upstream?}
    assert public_diagnostics(
        "model-error",
        {"status": 200, "upstream": {"type": "api_error", "code": "internal", "message": over_msg}},
    ) == {"status": 200, "upstream": {"type": "api_error", "code": "internal", "message": "e" * 4095}}
    assert public_diagnostics("model-error", {"status": 199}) is None
    assert public_diagnostics("model-error", {"status": 600}) is None

    # 6. invalid-request: {status?: 400..=499, upstream?}
    assert public_diagnostics(
        "invalid-request",
        {
            "status": 400,
            "upstream": {"type": "invalid_request_error", "code": "invalid_schema", "message": "Bad schema"},
            "retryAfterMs": 1000,
            "extra": "drop",
        },
    ) == {
        "status": 400,
        "upstream": {"type": "invalid_request_error", "code": "invalid_schema", "message": "Bad schema"},
    }
    assert public_diagnostics("invalid-request", {"status": 399}) is None
    assert public_diagnostics("invalid-request", {"status": 500}) is None

    # 7. model-auth: {status?: 401 | 403, upstream?}
    assert public_diagnostics("model-auth", {"status": 401, "upstream": {"type": "authentication_error"}}) == {
        "status": 401,
        "upstream": {"type": "authentication_error"},
    }
    assert public_diagnostics("model-auth", {"status": 403, "upstream": {"message": "forbidden"}}) == {
        "status": 403,
        "upstream": {"message": "forbidden"},
    }
    assert public_diagnostics("model-auth", {"status": 402}) is None
    assert public_diagnostics("model-auth", {"status": 400}) is None

    # 8. context-overflow: {status?: 400 | 413, upstream?}
    assert public_diagnostics("context-overflow", {"status": 400, "upstream": {"type": "invalid_request"}}) == {
        "status": 400,
        "upstream": {"type": "invalid_request"},
    }
    assert public_diagnostics("context-overflow", {"status": 413, "upstream": {"message": "Request too large"}}) == {
        "status": 413,
        "upstream": {"message": "Request too large"},
    }
    assert public_diagnostics("context-overflow", {"status": 503, "upstream": {"code": "context_length_exceeded"}}) == {
        "upstream": {"code": "context_length_exceeded"},
    }
    assert public_diagnostics("context-overflow", {"status": 429}) is None

    # 9. invalid-stream: mutually exclusive {status: 200..=299, code?, upstream?} vs {reason}
    assert public_diagnostics(
        "invalid-stream",
        {
            "status": 200,
            "code": "unexpected_json",
            "upstream": {"type": "gateway_err", "message": "not sse"},
            "reason": "invalid-delta",
        },
    ) == {
        "status": 200,
        "code": "unexpected_json",
        "upstream": {"type": "gateway_err", "message": "not sse"},
    }
    assert public_diagnostics(
        "invalid-stream",
        {
            "status": 500,
            "code": "drop_me",
            "upstream": {"message": "drop_me"},
            "reason": "invalid-delta",
        },
    ) == {"reason": "invalid-delta"}
    assert public_diagnostics("invalid-stream", {"upstream": {"message": "no status"}}) is None

    # Other codes remain None
    assert public_diagnostics("invalid-usage", {"status": 200, "upstream": {"message": "x"}}) is None
    assert public_diagnostics("protocol-closed", {"status": 400}) is None


# ============================================================================
# 3. Wire Paths: Non-2xx (incl. 407, Plain-Text, HTML), 2xx Non-SSE, SSE Frames
# ============================================================================


@pytest.mark.parametrize("proto_type", ["chat-completions", "openai-responses", "anthropic-messages"])
def test_v1_1_0_wire_non_2xx_2xx_non_sse_and_sse_error_paths(proto_type: str) -> None:
    async def run() -> None:
        body_407_read_attempted = False
        mid_msg = "Bearer sk-raw-between-512-and-4096 " + ("测" * 400)  # ~1235 B (>512, <4096)
        assert 512 < len(mid_msg.encode("utf-8")) < 4096
        over_msg = ("🚀" * 1020) + "中文尾" + ("z" * 100)  # 4080 + 9 + 100 = 4189 B (> 4096)
        expected_over_trunc = truncate_utf8_bytes(over_msg, MAX_UPSTREAM_MESSAGE_BYTES)
        assert expected_over_trunc is not None
        assert len(expected_over_trunc.encode("utf-8")) == 4096  # 4080 + 9 + 7 'z'

        queue: list[tuple[str, bytes]] = [
            # 1) HTTP 400 invalid-request with type, code, and >512/<4096 unredacted message
            (
                "normal",
                _http_response(
                    400,
                    "Bad Request",
                    json.dumps(
                        {
                            "error": {
                                "type": "invalid_request_error",
                                "code": "invalid_schema",
                                "message": mid_msg,
                            }
                        },
                        ensure_ascii=False,
                    ).encode("utf-8"),
                ),
            ),
            # 2) HTTP 401 model-auth with detail fallback (whitespace message -> detail)
            (
                "normal",
                _http_response(
                    401,
                    "Unauthorized",
                    json.dumps(
                        {
                            "error": {
                                "type": "authentication_error",
                                "message": "   ",
                                "detail": "Invalid API key sk-raw-auth",
                            }
                        }
                    ).encode("utf-8"),
                ),
            ),
            # 3) HTTP 403 model-auth
            (
                "normal",
                _http_response(
                    403,
                    "Forbidden",
                    json.dumps({"error": {"type": "permission_error", "message": "org blocked"}}).encode("utf-8"),
                ),
            ),
            # 4) HTTP 429 rate-limit + Retry-After
            (
                "normal",
                _http_response(
                    429,
                    "Too Many Requests",
                    json.dumps(
                        {"error": {"type": "rate_limit_error", "code": "rpm_exceeded", "message": "slow down"}}
                    ).encode("utf-8"),
                    extra_headers=["Retry-After: 5"],
                ),
            ),
            # 5) HTTP 502 transport + upstream
            (
                "normal",
                _http_response(
                    502,
                    "Bad Gateway",
                    json.dumps({"error": {"type": "bad_gateway", "message": "upstream overloaded"}}).encode("utf-8"),
                ),
            ),
            # 6) HTTP 407 fast-return: headers only, hold body open to prove ZERO body read!
            ("hold_407", b""),
            # 7) HTTP 502 plain-text non-JSON -> upstream.message
            (
                "normal",
                _http_response(
                    502,
                    "Bad Gateway",
                    f"  plain gateway error: {mid_msg}  ".encode("utf-8"),
                    content_type="text/plain; charset=utf-8",
                ),
            ),
            # 8) HTTP 502 raw HTML <!DOCTYPE html> -> skipped (no upstream)
            (
                "normal",
                _http_response(
                    502,
                    "Bad Gateway",
                    b"  <!DOCTYPE html><html><body>502 Bad Gateway</body></html>",
                    content_type="text/html",
                ),
            ),
            # 9) HTTP 400 raw HTML <HTML> -> skipped (no upstream, only status: 400)
            (
                "normal",
                _http_response(
                    400,
                    "Bad Request",
                    b"\n<HTML lang='en'><body>Bad Request</body></HTML>",
                    content_type="text/html",
                ),
            ),
            # 10) HTTP 200 non-SSE error object with > 4096 B multi-byte message
            (
                "normal",
                _http_response(
                    200,
                    "OK",
                    json.dumps(
                        {"error": {"type": "api_error", "code": "backend_fault", "message": over_msg}},
                        ensure_ascii=False,
                    ).encode("utf-8"),
                ),
            ),
            # 11) HTTP 200 non-SSE embedded 403 -> model-auth with status: 403 + upstream
            (
                "normal",
                _http_response(
                    200,
                    "OK",
                    json.dumps({"error": {"code": 403, "message": "embedded forbidden"}}).encode("utf-8"),
                ),
            ),
            # 12) HTTP 200 SSE error frame with > 4096 B multi-byte message
            (
                "normal",
                _http_response(
                    200,
                    "OK",
                    (
                        "data: "
                        + json.dumps(
                            {"error": {"type": "api_error", "message": over_msg}},
                            ensure_ascii=False,
                            separators=(",", ":"),
                        )
                        + "\n\n"
                    ).encode("utf-8"),
                    content_type="text/event-stream; charset=utf-8",
                ),
            ),
            # 13) HTTP 200 SSE error frame with 512..4096 B message preserved intact
            (
                "normal",
                _http_response(
                    200,
                    "OK",
                    (
                        "data: "
                        + json.dumps(
                            {"error": {"type": "server_error", "message": mid_msg}},
                            ensure_ascii=False,
                            separators=(",", ":"),
                        )
                        + "\n\n"
                    ).encode("utf-8"),
                    content_type="text/event-stream; charset=utf-8",
                ),
            ),
        ]
        idx = 0

        async def _handler(_head, _body, reader, writer):
            nonlocal idx, body_407_read_attempted
            mode, payload = queue[idx]
            idx += 1
            if mode == "hold_407":
                # Declare a 1024-byte body that is NEVER sent; if client tries to read it, it stalls!
                writer.write(
                    b"HTTP/1.1 407 Proxy Authentication Required\r\n"
                    b"Content-Type: text/plain\r\n"
                    b"Content-Length: 1024\r\n"
                    b"Connection: close\r\n\r\n"
                )
                await writer.drain()
                try:
                    # Wait briefly for client to drop connection cleanly without reading body
                    await asyncio.wait_for(reader.read(1), timeout=0.5)
                except asyncio.TimeoutError:
                    body_407_read_attempted = True
                return
            writer.write(payload)
            await writer.drain()

        server, base_url = await _start_raw_http_server(_handler)
        proto = (
            ChatCompletions()
            if proto_type == "chat-completions"
            else OpenAIResponses()
            if proto_type == "openai-responses"
            else AnthropicMessages()
        )
        try:
            async def _call() -> ModelError:
                with pytest.raises(ModelError) as exc:
                    async with asyncio.timeout(2.0):
                        async for _ in proto.stream(_make_request(base_url, proto_type)):
                            pass
                return exc.value

            # 1) HTTP 400 invalid-request
            e1 = await _call()
            assert e1.code == "invalid-request" and e1.retryable is False
            assert e1.details == {
                "status": 400,
                "upstream": {
                    "type": "invalid_request_error",
                    "code": "invalid_schema",
                    "message": mid_msg,
                },
            }

            # 2) HTTP 401 model-auth (detail fallback)
            e2 = await _call()
            assert e2.code == "model-auth" and e2.retryable is False
            assert e2.details == {
                "status": 401,
                "upstream": {"type": "authentication_error", "message": "Invalid API key sk-raw-auth"},
            }

            # 3) HTTP 403 model-auth
            e3 = await _call()
            assert e3.code == "model-auth" and e3.retryable is False
            assert e3.details == {
                "status": 403,
                "upstream": {"type": "permission_error", "message": "org blocked"},
            }

            # 4) HTTP 429 rate-limit
            e4 = await _call()
            assert e4.code == "rate-limit" and e4.retryable is True and e4.retry_after_ms == 5000
            assert e4.details == {
                "status": 429,
                "retryAfterMs": 5000,
                "upstream": {"type": "rate_limit_error", "code": "rpm_exceeded", "message": "slow down"},
            }

            # 5) HTTP 502 transport + upstream
            e5 = await _call()
            assert e5.code == "transport" and e5.retryable is True
            assert e5.details is not None
            assert e5.details["transport"]["source"] == "http-response-5xx"
            assert e5.details["transport"]["status"] == 502
            assert e5.details["upstream"] == {"type": "bad_gateway", "message": "upstream overloaded"}

            # 6) HTTP 407 fast-return (zero body read, zero details, raw only carries http_status=407)
            e6 = await _call()
            assert e6.code == "invalid-request" and e6.retryable is False and e6.details is None
            assert e6.raw == UpstreamRawError(http_status=407)
            assert body_407_read_attempted is False

            # 7) Plain-text HTTP 502 -> upstream.message
            e7 = await _call()
            assert e7.code == "transport" and e7.details is not None
            assert e7.details["transport"]["status"] == 502
            assert e7.details["upstream"] == {"message": f"plain gateway error: {mid_msg}"}

            # 8) HTML <!DOCTYPE html> HTTP 502 -> upstream omitted from details, full HTML preserved in raw.body
            e8 = await _call()
            assert e8.code == "transport" and e8.details is not None
            assert e8.details["transport"]["status"] == 502
            assert "upstream" not in e8.details
            assert e8.raw is not None
            assert e8.raw.http_status == 502
            assert e8.raw.content_type == "text/html"
            assert e8.raw.body is not None and "502 Bad Gateway" in e8.raw.body
            assert e8.raw.truncated is False and e8.raw.json is None

            # 9) HTML <HTML> HTTP 400 -> upstream omitted, only status: 400
            e9 = await _call()
            assert e9.code == "invalid-request" and e9.details == {"status": 400}

            # 10) 2xx non-SSE > 4096 B multi-byte truncation
            e10 = await _call()
            assert e10.code == "model-error" and e10.retryable is False
            assert e10.details == {
                "upstream": {
                    "type": "api_error",
                    "code": "backend_fault",
                    "message": expected_over_trunc,
                }
            }
            assert len(e10.details["upstream"]["message"].encode("utf-8")) <= MAX_UPSTREAM_MESSAGE_BYTES

            # 11) 2xx non-SSE embedded 403
            e11 = await _call()
            assert e11.code == "model-auth" and e11.retryable is False
            assert e11.details == {"status": 403, "upstream": {"message": "embedded forbidden"}}

            # 12) SSE error frame > 4096 B multi-byte truncation
            e12 = await _call()
            assert e12.code == "model-error" and e12.retryable is False
            assert e12.details == {"upstream": {"type": "api_error", "message": expected_over_trunc}}

            # 13) SSE transport error frame with 512..4096 B message preserved intact
            e13 = await _call()
            assert e13.code == "transport" and e13.retryable is True and e13.details is not None
            assert e13.details["transport"]["source"] == "sse-error-token"
            assert e13.details["upstream"] == {"type": "server_error", "message": mid_msg}
        finally:
            await proto.close()
            server.close()
            await server.wait_closed()

    asyncio.run(run())

    # Direct unit checks for code deduplication and embedded statuses on 2xx non-SSE / SSE
    started = time.monotonic()
    same_tc = _from_error_object(200, {"type": "custom_tok", "code": "custom_tok", "message": "m"}, started, 32)
    assert same_tc.details == {"upstream": {"type": "custom_tok", "message": "m"}}

    emb_401 = _stream_error({"code": 401, "message": "sse auth fail"}, started, 40)
    assert emb_401.code == "model-auth" and emb_401.details == {
        "status": 401,
        "upstream": {"message": "sse auth fail"},
    }

    emb_503 = _from_error_object(200, {"code": "503", "message": "overloaded"}, started, 40)
    assert emb_503.code == "transport" and emb_503.details is not None
    assert emb_503.details["transport"]["source"] == "non-sse-embedded-status"
    assert emb_503.details["transport"]["status"] == 503
    assert emb_503.details["upstream"] == {"message": "overloaded"}

    # Non-SSE normal JSON still returns invalid-stream {status: 200}
    ns_plain = _non_sse_error(200, b'{"choices":[]}', False, started, 14)
    assert ns_plain.code == "invalid-stream" and ns_plain.details == {"status": 200}


# ============================================================================
# 4. End-to-End Persistence, WatchStream, Cold Reopen, and SessionInspector
# ============================================================================


def test_v1_1_0_end_to_end_persistence_watch_reopen_and_inspector(tmp_path: Path) -> None:
    async def run() -> None:
        raw_unredacted_msg = (
            "Invalid schema for function foo (Bearer sk-unredacted-001 https://gw.local/v1): "
            + ("详情" * 200)  # > 512 B, < 4096 B
        )
        assert 512 < len(raw_unredacted_msg.encode("utf-8")) < 4096

        responses = [
            # Turn 1: HTTP 400 invalid-request (non-retryable)
            _http_response(
                400,
                "Bad Request",
                json.dumps(
                    {
                        "error": {
                            "type": "invalid_request_error",
                            "code": "invalid_schema",
                            "message": raw_unredacted_msg,
                        }
                    },
                    ensure_ascii=False,
                ).encode("utf-8"),
            ),
            # Turn 2, Attempt 1: HTTP 502 transport + upstream -> triggers attempt_retry
            _http_response(
                502,
                "Bad Gateway",
                json.dumps({"error": {"type": "bad_gateway", "message": "upstream overloaded"}}).encode("utf-8"),
            ),
            # Turn 2, Attempt 2: HTTP 200 SSE success
            _http_response(
                200,
                "OK",
                _chat_sse_reply("recovered after 502"),
                content_type="text/event-stream; charset=utf-8",
            ),
        ]
        idx = 0

        async def _handler(_head, _body, _r, writer):
            nonlocal idx
            writer.write(responses[idx])
            idx += 1
            await writer.drain()

        server_http, base_url = await _start_raw_http_server(_handler)
        data_dir = tmp_path / "e2e_diag"
        prof = define_profile(
            id="p",
            instructions="Test diagnostics continuity",
            models={"default": "prov/m"},
            limits={"modelRetry": {"maxAttempts": 2, "initialDelayMs": 0, "maxDelayMs": 0}},
        )
        provider = _make_provider(base_url, "chat-completions")

        def _make_agent_server():
            proto = DefaultProtocol()
            return (
                create_agent_server(
                    data_dir=data_dir,
                    profiles=[prof],
                    providers=[provider],
                    resolve_credential=lambda _ref: "sk-test-secret",
                    protocol=proto,
                ),
                proto,
            )

        expected_400_details = {
            "status": 400,
            "upstream": {
                "type": "invalid_request_error",
                "code": "invalid_schema",
                "message": raw_unredacted_msg,
            },
        }

        srv, proto1 = _make_agent_server()
        try:
            sess = await srv.create_session(session_id="diag-s1", profile_id="p")
            watch = sess.watch()
            collected: list[dict[str, Any]] = []

            async def _drain_watch() -> None:
                async for ev in watch:
                    collected.append(ev)

            watch_task = asyncio.create_task(_drain_watch())

            # Turn 1: fails with HTTP 400 invalid-request
            await sess.submit("trigger 400")
            await sess.when_idle(timeout_s=5.0)

            # Turn 2: fails attempt 1 with HTTP 502, retries, succeeds attempt 2
            await sess.submit("trigger 502 then ok")
            await sess.when_idle(timeout_s=5.0)

            watch.close()
            await watch_task

            # Verify live WatchStream turn_failed carries identical top-level & error.details
            tf_events = [e for e in collected if e["type"] == "turn_failed"]
            assert len(tf_events) == 1
            assert tf_events[0]["code"] == "invalid-request"
            assert tf_events[0]["details"] == expected_400_details
            assert tf_events[0]["error"]["details"] == expected_400_details

            # Verify live WatchStream attempt_retry carries transport + upstream
            ar_events = [e for e in collected if e["type"] == "attempt_retry"]
            assert len(ar_events) == 1
            assert ar_events[0]["code"] == "transport"
            assert ar_events[0]["details"]["transport"]["source"] == "http-response-5xx"
            assert ar_events[0]["details"]["transport"]["status"] == 502
            assert ar_events[0]["details"]["upstream"] == {
                "type": "bad_gateway",
                "message": "upstream overloaded",
            }

            # Verify live Session.turns()
            live_turns = sess.turns("main")
            assert len(live_turns) == 2
            assert live_turns[0]["status"] == "failed"
            assert live_turns[0]["code"] == "invalid-request"
            assert live_turns[0]["retryable"] is False
            assert live_turns[0]["details"] == expected_400_details
            assert live_turns[0]["error"]["details"] == expected_400_details
            assert live_turns[1]["status"] == "completed"

            # Verify persisted journal records (attempt.error.details & turn.error.details, zero retryable on disk)
            journal_path = data_dir / "sessions" / "diag-s1" / "journal.jsonl"
            persisted_records: dict[str, Any] = {}
            for line in journal_path.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                for ch in json.loads(line).get("changes", []):
                    if "value" in ch and "id" in ch:
                        persisted_records[ch["id"]] = ch["value"]

            att_400 = [
                v for k, v in persisted_records.items()
                if k.startswith("attempt:") and v.get("error", {}).get("code") == "invalid-request"
            ]
            assert len(att_400) == 1
            assert att_400[0]["error"]["details"] == expected_400_details

            att_502 = [
                v for k, v in persisted_records.items()
                if k.startswith("attempt:") and v.get("error", {}).get("code") == "transport"
            ]
            assert len(att_502) == 1
            assert att_502[0]["error"]["details"]["transport"]["status"] == 502
            assert att_502[0]["error"]["details"]["upstream"] == {
                "type": "bad_gateway",
                "message": "upstream overloaded",
            }

            turn_400 = [
                v for k, v in persisted_records.items()
                if ":turn:" in k and v.get("status") == "failed"
            ]
            assert len(turn_400) == 1
            assert "retryable" not in turn_400[0]
            assert turn_400[0]["error"]["details"] == expected_400_details

            await sess.close()

            # Verify SessionInspector.turns() matches live turns()
            insp = await srv.inspect_session("diag-s1")
            try:
                insp_turns = insp.turns("main")
                assert insp_turns[0]["retryable"] is False
                assert insp_turns[0]["details"] == expected_400_details
                assert insp_turns[0]["error"]["details"] == expected_400_details
            finally:
                insp.close()
        finally:
            await srv.close()
            await proto1.close()

        # Verify cold reopened Session.turns() matches 100%
        srv2, proto2 = _make_agent_server()
        try:
            sess2 = await srv2.open_session("diag-s1")
            try:
                cold_turns = sess2.turns("main")
                assert cold_turns[0]["retryable"] is False
                assert cold_turns[0]["details"] == expected_400_details
                assert cold_turns[0]["error"]["details"] == expected_400_details
            finally:
                await sess2.close()
        finally:
            await srv2.close()
            await proto2.close()
            server_http.close()
            await server_http.wait_closed()

    asyncio.run(run())


# ============================================================================
# 5. Overflow Classifier Parity (invalid_request, Case-Insensitive, Numeric Code)
#    + End-to-End Automatic BlockingCompact Recovery
# ============================================================================


def test_v1_1_0_overflow_parity_and_automatic_blocking_compaction(tmp_path: Path) -> None:
    started = time.monotonic()

    # 1. Generic error types: invalid_request + ASCII case-insensitive variants
    for err_type in (
        "invalid_request",
        "INVALID_REQUEST",
        "Invalid_Request_Error",
        "BAD_REQUEST",
        "REQUEST_TOO_LARGE",
        "API_ERROR",
    ):
        err = _non_2xx_error(
            400,
            {"type": err_type, "message": "prompt is too long: 150000 tokens > 128000 maximum"},
            None,
            started,
            None,
        )
        assert err.code == "context-overflow" and err.retryable is False
        assert err.details == {
            "status": 400,
            "upstream": {
                "type": err_type,
                "message": "prompt is too long: 150000 tokens > 128000 maximum",
            },
        }

    # 2. Numeric JSON code != 400/413 (including int, float, and numeric strings) REJECTED!
    for bad_code in (404, 422, 500, 0, -1, 404.0, 422.0, 400.5, "404", "422", "9999", "0"):
        err = _non_2xx_error(
            400,
            {"type": "invalid_request", "code": bad_code, "message": "prompt is too long: 150000 tokens > 128000 maximum"},
            None,
            started,
            None,
        )
        assert err.code == "invalid-request", f"expected non-overflow for code={bad_code!r}, got {err.code}"

    # 3. Numeric JSON code in (400, 413) (int, whole float, string) ACCEPTED!
    for ok_code in (400, 413, 400.0, 413.0, "400", "413"):
        err = _non_2xx_error(
            400,
            {"type": "INVALID_REQUEST", "code": ok_code, "message": "prompt is too long"},
            None,
            started,
            None,
        )
        assert err.code == "context-overflow", f"expected context-overflow for code={ok_code!r}, got {err.code}"

    # 4. Exclusion tokens still prevent false positives on invalid_request
    excl_err = _non_2xx_error(
        400,
        {"type": "invalid_request", "message": "prompt is too long: max_tokens=4096"},
        None,
        started,
        None,
    )
    assert excl_err.code == "invalid-request"

    # 5. End-to-end real HTTP server: HTTP 400 with "type": "invalid_request" & "INVALID_REQUEST"
    #    triggers automatic BlockingCompact and succeeds on retry!
    async def run_e2e(wire_type: str, sid: str) -> None:
        import re as _re

        idx = 0

        async def _handler(_head, body: bytes, _r, writer):
            nonlocal idx
            idx += 1
            if idx == 1:
                # Turn 1: establish compactable history unit u_1
                writer.write(
                    _http_response(200, "OK", _chat_sse_reply("A" * 1200), content_type="text/event-stream")
                )
            elif idx == 2:
                # Turn 2, Attempt 1: HTTP 400 with wire_type + overflow message -> triggers BlockingCompact!
                writer.write(
                    _http_response(
                        400,
                        "Bad Request",
                        json.dumps(
                            {
                                "error": {
                                    "type": wire_type,
                                    "message": "prompt is too long: 150000 tokens > 128000 maximum",
                                }
                            }
                        ).encode("utf-8"),
                    )
                )
            elif idx == 3:
                # Compaction model call: parse unit IDs from request and return valid compaction plan JSON
                req_json = json.loads(body.decode("utf-8"))
                last_user = next(
                    (str(m.get("content", "")) for m in reversed(req_json.get("messages", [])) if m.get("role") == "user"),
                    "",
                )
                uids = _re.findall(r"^- ([uc]_\d+)\b", last_user, flags=_re.MULTILINE)
                assert uids, f"expected <context_units> in compaction prompt, got: {last_user[:200]}"
                plan_json = json.dumps(
                    {
                        "spans": [
                            {
                                "action": "compact",
                                "startUnitId": uids[0],
                                "endUnitId": uids[-1],
                                "summary": "Earlier chat summarized.",
                                "preservedRefs": None,
                            }
                        ]
                    }
                )
                writer.write(
                    _http_response(200, "OK", _chat_sse_reply(plan_json), content_type="text/event-stream")
                )
            else:
                # Turn 2, Retry after BlockingCompact: succeeds!
                writer.write(
                    _http_response(200, "OK", _chat_sse_reply("compacted success"), content_type="text/event-stream")
                )
            await writer.drain()

        http_srv, base_url = await _start_raw_http_server(_handler)
        data_dir = tmp_path / f"ovf_{sid}"
        prof = define_profile(
            id="p",
            instructions="Overflow recovery profile",
            models={"default": "prov/m"},
            context={"compaction": {}},
        )
        proto = DefaultProtocol()
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[_make_provider(base_url, "chat-completions")],
            resolve_credential=lambda _ref: "sk-test-secret",
            protocol=proto,
        )
        try:
            sess = await srv.create_session(session_id=sid, profile_id="p")
            await sess.submit("U" * 1200)
            await sess.when_idle(timeout_s=5.0)
            await sess.submit("turn 2 overflow trigger")
            await sess.when_idle(timeout_s=5.0)

            turns = sess.turns("main")
            assert len(turns) == 2
            assert turns[1]["status"] == "completed"
            assert idx == 4, f"expected 4 HTTP exchanges (turn1 + 400 overflow + compact + retry), got {idx}"

            # Confirm the failed overflow attempt persisted status: 400 + upstream
            journal_path = data_dir / "sessions" / sid / "journal.jsonl"
            records: dict[str, Any] = {}
            for line in journal_path.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                for ch in json.loads(line).get("changes", []):
                    if "value" in ch and "id" in ch:
                        records[ch["id"]] = ch["value"]
            ovf_atts = [
                v for k, v in records.items()
                if k.startswith("attempt:") and v.get("error", {}).get("code") == "context-overflow"
            ]
            assert len(ovf_atts) == 1
            assert ovf_atts[0]["error"]["details"] == {
                "status": 400,
                "upstream": {
                    "type": wire_type,
                    "message": "prompt is too long: 150000 tokens > 128000 maximum",
                },
            }
            await sess.close()
        finally:
            await srv.close()
            await proto.close()
            http_srv.close()
            await http_srv.wait_closed()

    asyncio.run(run_e2e("invalid_request", "lower"))
    asyncio.run(run_e2e("INVALID_REQUEST", "upper"))


# ============================================================================
# 6. Layer 1a & Layer 1b Wire Assertions (provider_protocol_error & ModelError.raw)
# ============================================================================


def test_v1_4_0_layer1a_sse_provider_protocol_error_unit_and_precedence() -> None:
    started = time.monotonic()

    # Exact structured matches across type / error_type / string code / flat envelope
    for err_obj, is_flat, expected_type in (
        (
            {
                "type": "provider_protocol_error",
                "message": "Provider returned an invalid or incomplete event stream.",
            },
            False,
            "provider_protocol_error",
        ),
        ({"error_type": "provider_protocol_error"}, False, "provider_protocol_error"),
        ({"code": "provider_protocol_error"}, False, None),
        ({"type": "error", "code": "provider_protocol_error"}, True, "provider_protocol_error"),
        ({"type": "error", "error_type": "provider_protocol_error"}, True, "provider_protocol_error"),
    ):
        err = _stream_error(err_obj, started, 128, is_flat_envelope=is_flat)
        assert err.code == "transport" and err.retryable is True
        assert err.details is not None
        assert err.details["transport"]["source"] == "sse-error-token"
        assert err.details["transport"]["bytes"] == 128
        if expected_type is not None:
            assert err.details["upstream"]["type"] == expected_type
        else:
            assert err.details["upstream"]["code"] == "provider_protocol_error"

    # NEVER match from message / detail prose
    prose_only = _stream_error(
        {"message": "provider_protocol_error happened", "detail": "provider_protocol_error"},
        started,
        64,
    )
    assert prose_only.code == "model-error" and prose_only.retryable is False

    # Case-sensitive exact match only
    upper = _stream_error({"type": "PROVIDER_PROTOCOL_ERROR"}, started, 64)
    assert upper.code == "model-error" and upper.retryable is False

    # NEVER override explicit TOKEN_CLASSES (including api_error)
    api_err = _stream_error(
        {"type": "api_error", "code": "provider_protocol_error", "message": "api fault"},
        started,
        64,
    )
    assert api_err.code == "model-error" and api_err.retryable is False

    # NEVER override embedded HTTP status (e.g. 401 -> model-auth, 502 -> sse-embedded-status)
    emb_401 = _stream_error(
        {"type": "provider_protocol_error", "code": 401, "message": "unauthorized"},
        started,
        64,
    )
    assert emb_401.code == "model-auth" and emb_401.retryable is False
    assert emb_401.details is not None and emb_401.details["status"] == 401

    emb_502 = _stream_error({"type": "provider_protocol_error", "code": 502}, started, 64)
    assert emb_502.code == "transport" and emb_502.details is not None
    assert emb_502.details["transport"]["source"] == "sse-embedded-status"
    assert emb_502.details["transport"]["status"] == 502

    # NEVER affect HTTP 200 non-SSE JSON error object
    non_sse_ppe = _from_error_object(
        200,
        {"type": "provider_protocol_error", "message": "not sse"},
        started,
        64,
    )
    assert non_sse_ppe.code == "invalid-request" and non_sse_ppe.retryable is False


@pytest.mark.parametrize("proto_type", ["chat-completions", "openai-responses", "anthropic-messages"])
def test_v1_4_0_layer1b_wire_raw_passthrough_across_protocols(proto_type: str) -> None:
    async def run() -> None:
        responses = [
            # 1) OpenRouter SSE error frame with nested vendor metadata + x-request-id
            _http_response(
                200,
                "OK",
                (
                    "data: "
                    + json.dumps(
                        {
                            "error": {
                                "type": "gateway_reset",
                                "code": 502,
                                "metadata": {"provider_name": "Bedrock", "raw": "upstream reset"},
                            }
                        },
                        separators=(",", ":"),
                    )
                    + "\n\n"
                ).encode("utf-8"),
                content_type="text/event-stream; charset=utf-8",
                extra_headers=["X-Request-Id: req-or-123"],
            ),
            # 2) HTTP 400 FastAPI detail array + Retry-After on non-429 + openai-request-id
            _http_response(
                400,
                "Bad Request",
                json.dumps({"detail": [{"loc": ["body"], "msg": "bad field"}]}).encode("utf-8"),
                extra_headers=["Retry-After: 17", "openai-request-id: oai-456"],
            ),
            # 3) SSE malformed JSON frame <html>502</html>
            _http_response(
                200,
                "OK",
                b"data: <html>502</html>\n\n",
                content_type="text/event-stream",
                extra_headers=["cf-ray: ray-789"],
            ),
        ]
        idx = 0

        async def _handler(_head, _body, _r, writer):
            nonlocal idx
            writer.write(responses[idx])
            idx += 1
            await writer.drain()

        http_srv, base_url = await _start_raw_http_server(_handler)
        proto = (
            ChatCompletions()
            if proto_type == "chat-completions"
            else OpenAIResponses()
            if proto_type == "openai-responses"
            else AnthropicMessages()
        )
        try:
            async def _call() -> ModelError:
                with pytest.raises(ModelError) as exc:
                    async with asyncio.timeout(2.0):
                        async for _ in proto.stream(_make_request(base_url, proto_type)):
                            pass
                return exc.value

            e1 = await _call()
            assert e1.code == "transport"
            assert e1.raw is not None
            assert e1.raw.http_status == 200
            assert e1.raw.request_id == "req-or-123"
            assert e1.raw.content_type == "text/event-stream; charset=utf-8"
            assert e1.raw.truncated is False
            assert e1.raw.json["error"]["metadata"]["provider_name"] == "Bedrock"
            assert e1.raw.json["error"]["metadata"]["raw"] == "upstream reset"

            e2 = await _call()
            assert e2.code == "invalid-request"
            assert e2.details == {"status": 400}
            assert e2.raw is not None
            assert e2.raw.http_status == 400
            assert e2.raw.retry_after == "17"
            assert e2.raw.request_id == "oai-456"
            assert e2.raw.json["detail"][0]["msg"] == "bad field"

            e3 = await _call()
            assert e3.code == "invalid-stream"
            assert e3.details == {"reason": "malformed-json"}
            assert e3.raw is not None
            assert e3.raw.http_status == 200
            assert e3.raw.request_id == "ray-789"
            assert e3.raw.body == "<html>502</html>"
            assert e3.raw.json is None
        finally:
            await proto.close()
            http_srv.close()
            await http_srv.wait_closed()

    asyncio.run(run())
