"""Comprehensive adversarial verification suite for Solaris Agent v0.13.0 (Python):

Covers all 4 OpenSpec delta specs:
1. conversation-runtime@0.7.0: Profile.limits.modelRetry validation, alias/type strictness,
   effective maxDelayMs >= effective initialDelayMs (even when maxAttempts == 1), canonical
   4-field descriptor normalization, zero implementation_hash v6 409 drift, and update_limits
   rejecting unknown/non-scalar keys (including modelRetry/model_retry) & duplicate aliases.
2. model-catalog@0.5.0: HTTP Retry-After parsing (delta-seconds overflow saturation + strict
   RFC 7231 IMF-fixdate), bounded prose-free ModelError.details across all 3 built-in
   protocols & L2 attempt layer, fix for openai_responses/anthropic_messages non-2xx 5xx
   double-emit (with context-overflow override cleanup), default no-op stderr sink (verified
   via real subprocess), and strict code-keyed public_diagnostics(code, details).
3. async-execution-engine@0.5.0: In-step retry loop across turn sampling, sideband, probe,
   compaction, and recall; closed retryable set; credential re-resolution; retryOnMidStream
   with empty-delta filtering; maxTurnModelCalls post-sleep charging without masking model
   errors; turnDurationMs boundaries (in-flight settlement, pre-sleep budget, sleep expiry);
   0ms cancel/interrupt preemption; sideband sleep-cancel guard; and recovery.py settling
   orphaned pending attempts (number >= 1) on warm, cold, and sec=None paths.
4. session-service@0.13.0: 15-code model_retryable(code) + automated protocol-vs-table parity
   test, read-time retryable & top-level details projection on turns() (never persisted to
   journal.jsonl), 17th WatchStream event attempt_retry (post-commit commitSeq, usage-before-
   attempt_retry, closed-session guard, turnId omitted for non-turn), aligned delta fields
   (requestRef, attempt, fallback blockIndex, 1-based sequence), and turn_failed.details.
"""

from __future__ import annotations

import ast
import asyncio
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import subprocess
import sys
import time
from typing import Any

import pytest

from solaris_agent import (
    DefaultProtocol,
    ModelError,
    ProfileDefinition,
    ProxyConfig,
    SESSION_SCHEMA_VERSION,
    ServiceError,
    SystemClock,
    __version__,
    create_agent_server,
    define_profile,
    define_tool,
    use_clock,
)
from solaris_agent.llm import (
    AnthropicMessages,
    ChatCompletions,
    OpenAIResponses,
    RETRYABLE_MODEL_CODES,
    compute_retry_delay_ms,
    normalize_proxy_config,
    parse_retry_after_ms,
    public_diagnostics,
    resolve_proxy_for_url,
    run_model_attempt,
)
from solaris_agent.llm.proxy import _EnvProxyConfigError
from solaris_agent.llm.chat_completions import (
    _TOKEN_CLASSES,
    _from_error_object,
    _response_error,
    _stream_error,
)
from solaris_agent.llm.transport_diagnostics import (
    TRANSPORT_SOURCES,
    emit_transport_diagnostic,
    install_transport_diagnostics,
)
from solaris_agent.observation.indexed_reads import MODEL_RETRYABLE_MAP, model_retryable
from solaris_agent.records.attempt import attempt_change, request_change
from solaris_agent.storage.journal_index import INDEX_VERSION

DEFAULT_PROVIDER: dict[str, Any] = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://api.example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "k"},
    "models": [{"id": "fast", "contextTokens": 32000, "maxOutputTokens": 4000}],
}


class _FixedClock(SystemClock):
    def __init__(self, instant: datetime) -> None:
        self._instant = instant

    def now(self) -> datetime:
        return self._instant


async def _drain_watch(stream: Any) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    while stream._queue:
        out.append(await stream.__anext__())
    return out


async def _start_raw_http_server(
    handler_fn: Any,
) -> tuple[asyncio.AbstractServer, str]:
    """Start a local asyncio TCP HTTP/1.1 server for testing real aiohttp protocol adapters."""

    async def _handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            clen = 0
            for line in head.split(b"\r\n"):
                if line.lower().startswith(b"content-length:"):
                    clen = int(line.split(b":", 1)[1].strip())
            body = await reader.readexactly(clen) if clen else b""
            await handler_fn(head, body, reader, writer)
        except (asyncio.CancelledError, BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    server = await asyncio.start_server(_handle, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    return server, f"http://127.0.0.1:{port}/v1"


# ============================================================================
# 1. Version, Profile.limits.modelRetry, canonicalization, hash v6, update_limits
# ============================================================================


def test_v0_13_0_version_invariants_and_model_retry_schema(tmp_path: Path) -> None:
    assert __version__ == "1.2.0"
    assert SESSION_SCHEMA_VERSION == 7
    assert INDEX_VERSION == 9

    pyproject = (Path(__file__).resolve().parent.parent / "pyproject.toml").read_text(encoding="utf-8")
    assert 'version = "1.2.0"' in pyproject
    assert "dependencies = []" in pyproject

    # Valid camelCase & snake_case normalization
    p_camel = define_profile(
        id="p1",
        instructions="I",
        models={"default": "prov/fast"},
        limits={"modelRetry": {"maxAttempts": 2, "initialDelayMs": 100, "maxDelayMs": 2000, "retryOnMidStream": False}},
    )
    assert p_camel.limits["modelRetry"] == {
        "maxAttempts": 2,
        "initialDelayMs": 100,
        "maxDelayMs": 2000,
        "retryOnMidStream": False,
    }

    p_snake = define_profile(
        id="p2",
        instructions="I",
        models={"default": "prov/fast"},
        limits={"model_retry": {"max_attempts": 1, "initial_delay_ms": 0, "max_delay_ms": 0, "retry_on_mid_stream": True}},
    )
    assert p_snake.limits["modelRetry"] == {
        "maxAttempts": 1,
        "initialDelayMs": 0,
        "maxDelayMs": 0,
        "retryOnMidStream": True,
    }

    # Boundary maxima
    p_max = define_profile(
        id="p3",
        instructions="I",
        models={"default": "prov/fast"},
        limits={"modelRetry": {"maxAttempts": 10, "initialDelayMs": 60_000, "maxDelayMs": 300_000}},
    )
    assert p_max.limits["modelRetry"] == {
        "maxAttempts": 10,
        "initialDelayMs": 60_000,
        "maxDelayMs": 300_000,
        "retryOnMidStream": True,
    }

    # Invalid shapes, types, ranges, aliases, and effective delay ordering (even when maxAttempts == 1)
    bad_limits_cases: list[dict[str, Any]] = [
        {"modelRetry": "bad"},
        {"modelRetry": 123},
        {"modelRetry": []},
        {"modelRetry": True},
        {"modelRetry": {"unknownKey": 1}},
        {"modelRetry": {}, "model_retry": {}},
        {"modelRetry": {"maxAttempts": 2, "max_attempts": 2}},
        {"modelRetry": {"initialDelayMs": 100, "initial_delay_ms": 100}},
        {"modelRetry": {"maxDelayMs": 1000, "max_delay_ms": 1000}},
        {"modelRetry": {"retryOnMidStream": True, "retry_on_mid_stream": True}},
        # bool rejected for int, int rejected for bool
        {"modelRetry": {"maxAttempts": True}},
        {"modelRetry": {"initialDelayMs": False}},
        {"modelRetry": {"maxDelayMs": True}},
        {"modelRetry": {"retryOnMidStream": 1}},
        {"modelRetry": {"retryOnMidStream": 0}},
        {"modelRetry": {"retryOnMidStream": "true"}},
        # floats and out of bounds
        {"modelRetry": {"maxAttempts": 0}},
        {"modelRetry": {"maxAttempts": 11}},
        {"modelRetry": {"maxAttempts": 2.5}},
        {"modelRetry": {"initialDelayMs": -1}},
        {"modelRetry": {"initialDelayMs": 60_001}},
        {"modelRetry": {"maxDelayMs": -1}},
        {"modelRetry": {"maxDelayMs": 300_001}},
        # Effective delay order enforced against defaults AND when maxAttempts == 1!
        {"modelRetry": {"initialDelayMs": 40_000}},  # > default maxDelayMs (30_000)
        {"modelRetry": {"maxDelayMs": 100}},  # < default initialDelayMs (500)
        {"modelRetry": {"maxAttempts": 1, "initialDelayMs": 40_000}},
        {"modelRetry": {"maxAttempts": 1, "maxDelayMs": 100}},
        {"modelRetry": {"maxAttempts": 1, "initialDelayMs": 200, "maxDelayMs": 100}},
    ]
    for bad in bad_limits_cases:
        with pytest.raises(ServiceError) as ei:
            define_profile(id="bad", instructions="I", models={"default": "prov/fast"}, limits=bad)
        assert ei.value.code == "invalid-profile" and ei.value.status == 400, f"failed on {bad}"

    # Direct ProfileDefinition bypassing define_profile MUST still be rejected by create_agent_server!
    raw_bad_prof = ProfileDefinition(
        id="rawbad",
        instructions="I",
        models={"default": "prov/fast"},
        tools=(),
        completion={"mode": "open"},
        retention="persistent",
        limits={"modelRetry": {"maxAttempts": 0}},
    )
    with pytest.raises(ServiceError) as ei_srv:
        create_agent_server(
            data_dir=tmp_path / "raw_bad",
            profiles=[raw_bad_prof],
            providers=[DEFAULT_PROVIDER],
        )
    assert ei_srv.value.code == "invalid-profile" and ei_srv.value.status == 400


def test_canonical_update_surface_zero_hash_drift_and_update_limits_strictness(tmp_path: Path) -> None:
    async def run() -> None:
        class SimpleProto:
            async def stream(self, _req: dict[str, Any]):
                yield {"type": "result", "text": "ok", "blocks": [{"type": "text", "text": "ok"}], "stop": "stop"}

        p_omitted = define_profile(id="main", instructions="I", models={"default": "prov/fast"})
        p_empty = define_profile(id="main", instructions="I", models={"default": "prov/fast"}, limits={"modelRetry": {}})
        p_explicit = define_profile(
            id="main",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"modelRetry": {"maxAttempts": 4, "initialDelayMs": 500, "maxDelayMs": 30_000, "retryOnMidStream": True}},
        )
        p_snake_default = define_profile(
            id="main",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"model_retry": {"max_attempts": 4, "initial_delay_ms": 500, "max_delay_ms": 30_000, "retry_on_mid_stream": True}},
        )
        p_tuned = define_profile(
            id="main",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"modelRetry": {"maxAttempts": 2, "initialDelayMs": 100}},
        )

        data_dir = tmp_path / "vol"
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[p_omitted],
            providers=[DEFAULT_PROVIDER],
            protocol=SimpleProto(),
        )
        try:
            sess = await srv.create_session(session_id="s1", profile_id="main")
            await sess.submit("hello")
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns()[-1]["status"] == "completed"

            # Canonical equality: omitted == {} == explicit full defaults == snake_case full defaults -> changed=False
            for equiv in (p_empty, p_explicit, p_snake_default):
                res_eq = await srv.update_surface(profiles=[equiv])
                assert res_eq["changed"] is False

            # Real modelRetry change -> changed=True
            res_diff = await srv.update_surface(profiles=[p_tuned])
            assert res_diff["changed"] is True

            # update_limits rejects modelRetry, model_retry, unknown keys, duplicate aliases, bools -> 400 invalid-limits
            for bad_upd in (
                {"modelRetry": {"maxAttempts": 1}},
                {"model_retry": {"max_attempts": 1}},
                {"unknownLimit": 10},
                {"maxTurnSteps": 5, "max_turn_steps": 5},
                {"maxTurnSteps": True},
                {"maxTurnSteps": 0},
            ):
                with pytest.raises(ServiceError) as ei_lim:
                    await sess.update_limits(bad_upd)
                assert ei_lim.value.code == "invalid-limits" and ei_lim.value.status == 400

            # Valid scalar update_limits still works
            applied = await sess.update_limits({"maxTurnSteps": 12, "max_session_tokens": 50_000})
            assert applied["maxTurnSteps"] == 12 and applied["maxSessionTokens"] == 50_000

            await sess.close()
        finally:
            await srv.close()

        # Reopen existing v6 session with completely different modelRetry -> ZERO 409 implementation-incompatible!
        srv2 = create_agent_server(
            data_dir=data_dir,
            profiles=[p_tuned],
            providers=[DEFAULT_PROVIDER],
            protocol=SimpleProto(),
        )
        try:
            reopened = await srv2.open_session("s1")
            info = reopened.implementation_info()
            assert info["compatible"] is True
            await reopened.submit("second turn")
            await reopened.when_idle(timeout_s=5.0)
            assert len(reopened.turns()) == 2
            await reopened.close()
        finally:
            await srv2.close()

    asyncio.run(run())


# ============================================================================
# 2. Retry-After parsing, backoff formula, and public_diagnostics allowlist
# ============================================================================


def test_retry_after_strict_imf_fixdate_and_backoff_formula() -> None:
    # Delta-seconds (with OWS, leading zeros, saturation, huge digit strings)
    assert parse_retry_after_ms(None) is None
    assert parse_retry_after_ms("") is None
    assert parse_retry_after_ms("   \t  ") is None
    assert parse_retry_after_ms("0") == 0
    assert parse_retry_after_ms("000") == 0
    assert parse_retry_after_ms("  \t 2 \t ") == 2000
    assert parse_retry_after_ms("005") == 5000
    assert parse_retry_after_ms("300") == 300_000
    assert parse_retry_after_ms("301") == 300_000
    assert parse_retry_after_ms("99999999999999999999999999999") == 300_000
    assert parse_retry_after_ms("9" * 5000) == 300_000

    # Invalid delta-seconds
    for bad in ("-1", "+1", "1.5", "1s", "10 20", "10\n", "10\r\n", "٢", "abc"):
        assert parse_retry_after_ms(bad) is None, f"expected None for {bad!r}"

    # Strict RFC 7231 IMF-fixdate
    base_dt = datetime(2026, 6, 15, 12, 0, 0, tzinfo=timezone.utc)
    base_ms = int((base_dt - datetime(1970, 1, 1, tzinfo=timezone.utc)).total_seconds() * 1000)

    assert parse_retry_after_ms("Mon, 15 Jun 2026 12:00:04 GMT", now_ms=base_ms) == 4000
    assert parse_retry_after_ms("  Mon, 15 Jun 2026 12:10:00 GMT\t", now_ms=base_ms) == 300_000
    assert parse_retry_after_ms("Mon, 15 Jun 2026 12:00:00 GMT", now_ms=base_ms) == 0
    # Valid past dates -> 0 (NOT None!)
    assert parse_retry_after_ms("Mon, 15 Jun 2026 11:59:59 GMT", now_ms=base_ms) == 0
    assert parse_retry_after_ms("Thu, 01 Jan 1970 00:00:00 GMT", now_ms=base_ms) == 0
    # Valid leap year (2024 & 2000)
    assert parse_retry_after_ms("Thu, 29 Feb 2024 12:00:00 GMT", now_ms=base_ms) == 0
    assert parse_retry_after_ms("Tue, 29 Feb 2000 00:00:00 GMT", now_ms=base_ms) == 0

    # Uses injectable clock() when now_ms is None
    prev_clk = SystemClock()
    use_clock(_FixedClock(base_dt))
    try:
        assert parse_retry_after_ms("Mon, 15 Jun 2026 12:00:07 GMT") == 7000
    finally:
        use_clock(prev_clk)

    # Rejected non-IMF / invalid calendar / non-GMT dates
    for bad_date in (
        "Sunday, 06-Nov-94 08:49:37 GMT",  # RFC 850
        "Sun Nov  6 08:49:37 1994",  # asctime
        "Mon, 15 Jun 2026 12:00:04 UTC",  # non-GMT
        "Mon, 15 Jun 2026 12:00:04 +0000",  # numeric tz
        "mon, 15 Jun 2026 12:00:04 GMT",  # lowercase weekday
        "Mon, 15 jun 2026 12:00:04 GMT",  # lowercase month
        "Mon, 5 Jun 2026 12:00:04 GMT",  # 1-digit day
        "Sat, 29 Feb 2025 12:00:00 GMT",  # non-leap year Feb 29
        "Thu, 29 Feb 1900 12:00:00 GMT",  # century non-leap year
        "Wed, 31 Feb 2026 00:00:00 GMT",  # Feb 31
        "Thu, 31 Apr 2026 00:00:00 GMT",  # Apr 31
        "Mon, 15 Jun 2026 24:00:00 GMT",  # HH > 23
        "Mon, 15 Jun 2026 12:60:00 GMT",  # MM > 59
        "Mon, 15 Jun 2026 12:00:60 GMT",  # SS > 59 (leap second rejected)
    ):
        assert parse_retry_after_ms(bad_date, now_ms=base_ms) is None, f"expected None for {bad_date!r}"

    # Backoff formula verification
    pol_zero = {"maxAttempts": 4, "initialDelayMs": 0, "maxDelayMs": 30_000, "retryOnMidStream": True}
    assert compute_retry_delay_ms(pol_zero, 1, 0) == 0
    assert compute_retry_delay_ms(pol_zero, 1, 2500) == 2500
    assert compute_retry_delay_ms(pol_zero, 1, 50_000) == 30_000

    pol_cap0 = {"maxAttempts": 4, "initialDelayMs": 0, "maxDelayMs": 0, "retryOnMidStream": True}
    assert compute_retry_delay_ms(pol_cap0, 1, 5000) == 0

    pol_std = {"maxAttempts": 5, "initialDelayMs": 500, "maxDelayMs": 2000, "retryOnMidStream": True}
    assert compute_retry_delay_ms(pol_std, 1, 0, rng=lambda: 0.0) == 250
    assert compute_retry_delay_ms(pol_std, 1, 0, rng=lambda: 1.0) == 500
    assert compute_retry_delay_ms(pol_std, 2, 0, rng=lambda: 0.5) == 750
    assert compute_retry_delay_ms(pol_std, 3, 0, rng=lambda: 1.0) == 2000
    assert compute_retry_delay_ms(pol_std, 4, 0, rng=lambda: 1.0) == 2000  # capped
    assert compute_retry_delay_ms(pol_std, 1, 1500, rng=lambda: 0.0) == 1500  # Retry-After > jittered
    assert compute_retry_delay_ms(pol_std, 1, 9000, rng=lambda: 0.0) == 2000  # capped at maxDelayMs


def test_public_diagnostics_strict_per_code_allowlist() -> None:
    # 1. transport: 7 closed sources, status ONLY for 3 status sources, strips extra/prose
    assert public_diagnostics(
        "transport",
        {
            "transport": {
                "source": "http-response-5xx",
                "elapsedMs": 120,
                "status": 503,
                "bytes": 64,
                "secret": "sk-NO",
            },
            "extra": "drop-me",
        },
    ) == {"transport": {"source": "http-response-5xx", "elapsedMs": 120, "bytes": 64, "status": 503}}

    # status stripped on non-status source (stream-read-exception)
    assert public_diagnostics(
        "transport",
        {"transport": {"source": "stream-read-exception", "elapsedMs": 42, "bytes": 512, "status": 502}},
    ) == {"transport": {"source": "stream-read-exception", "elapsedMs": 42, "bytes": 512}}

    # invalid source or bool elapsedMs rejected
    assert public_diagnostics("transport", {"transport": {"source": "unknown", "elapsedMs": 1}}) is None
    assert public_diagnostics("transport", {"transport": {"source": "send-exception", "elapsedMs": True}}) is None

    # 2. incomplete-stream
    assert public_diagnostics("incomplete-stream", {"elapsedMs": 33, "bytes": 99, "body": "secret"}) == {
        "elapsedMs": 33,
        "bytes": 99,
    }
    assert public_diagnostics("incomplete-stream", {"elapsedMs": 0}) == {"elapsedMs": 0}
    assert public_diagnostics("incomplete-stream", {"bytes": 10}) is None

    # 3. stream-idle-timeout
    assert public_diagnostics("stream-idle-timeout", {"limit": 5000, "elapsedMs": 5012, "extra": 1}) == {
        "limit": 5000,
        "elapsedMs": 5012,
    }
    assert public_diagnostics("stream-idle-timeout", {"limit": 0, "elapsedMs": 10}) is None
    assert public_diagnostics("stream-idle-timeout", {"limit": 100}) is None

    # 4. rate-limit
    assert public_diagnostics("rate-limit", {"status": 429, "retryAfterMs": 0, "msg": "prose"}) == {
        "status": 429,
        "retryAfterMs": 0,
    }
    assert public_diagnostics("rate-limit", {"status": 429}) == {"status": 429}
    assert public_diagnostics("rate-limit", {"retryAfterMs": 1500}) == {"retryAfterMs": 1500}
    assert public_diagnostics("rate-limit", {"status": 200}) is None
    assert public_diagnostics("rate-limit", {}) is None

    # 5. model-error: preserves bounded upstream.{type, code, message} (zero SDK redaction), strips unknown keys
    assert public_diagnostics(
        "model-error",
        {"upstream": {"type": "api_error/v2:over", "message": "sk-LEAK-PROSE-SECRET", "raw": "drop"}, "extra": 1},
    ) == {"upstream": {"type": "api_error/v2:over", "message": "sk-LEAK-PROSE-SECRET"}}
    assert public_diagnostics("model-error", {"upstream": {"type": "has space", "message": "x"}}) == {
        "upstream": {"message": "x"},
    }
    assert public_diagnostics("model-error", {"upstream": {"type": "has space", "message": "   "}}) is None
    assert public_diagnostics("model-error", {"upstream": {"message": "only message"}}) == {
        "upstream": {"message": "only message"},
    }

    # 6. invalid-stream (disjoint: 2xx non-SSE {status, code?} OR closed-16-enum {reason})
    assert public_diagnostics("invalid-stream", {"status": 200, "code": "rate_limit_exceeded", "body": "x"}) == {
        "status": 200,
        "code": "rate_limit_exceeded",
    }
    assert public_diagnostics("invalid-stream", {"status": 200, "code": "bad prose code"}) == {"status": 200}
    assert public_diagnostics("invalid-stream", {"status": 500}) is None
    assert public_diagnostics("invalid-stream", {"reason": "invalid-delta", "body": "sk-LEAK"}) == {
        "reason": "invalid-delta",
    }
    assert public_diagnostics("invalid-stream", {"reason": "arbitrary prose secret"}) is None
    assert public_diagnostics("invalid-stream", {"status": 200, "reason": "invalid-delta"}) == {"status": 200}
    assert public_diagnostics("invalid-stream", {"status": 500, "reason": "invalid-delta"}) == {
        "reason": "invalid-delta",
    }

    # 7. Cross-code mismatch & other codes stripped
    assert public_diagnostics("model-auth", {"transport": {"source": "send-exception", "elapsedMs": 1}}) is None
    assert public_diagnostics("context-overflow", {"status": 429, "retryAfterMs": 1000}) is None
    assert public_diagnostics("unsupported-capability", {"capability": "chat-completions"}) is None


# ============================================================================
# 3. Real HTTP protocol Retry-After, bounded details, no double-emit, zero stderr
# ============================================================================


@pytest.mark.parametrize("proto_kind", ["chat-completions", "openai-responses", "anthropic-messages"])
def test_three_protocols_http_retry_after_diagnostics_and_no_5xx_double_emit(proto_kind: str) -> None:
    def _make_proto():
        if proto_kind == "chat-completions":
            return ChatCompletions()
        if proto_kind == "openai-responses":
            return OpenAIResponses()
        return AnthropicMessages()

    def _make_req(base_url: str) -> dict[str, Any]:
        return {
            "provider": {
                "id": "p",
                "type": proto_kind,
                "baseUrl": base_url,
                "auth": {"scheme": "bearer", "credentialRef": "k"},
                "models": [{"id": "m", "contextTokens": 16000, "maxOutputTokens": 256}],
            },
            "secret": "sk-secret",
            "payload": {
                "model": "m",
                "messages": [{"role": "user", "content": "hi"}],
                "maxOutputTokens": 256,
            },
        }

    async def _invoke_http(raw_response: bytes) -> tuple[ModelError, list[dict[str, Any]]]:
        seen_diags: list[dict[str, Any]] = []
        install_transport_diagnostics(seen_diags.append)
        try:
            async def _handler(_head: bytes, _body: bytes, _r: Any, writer: asyncio.StreamWriter) -> None:
                writer.write(raw_response)
                await writer.drain()

            server, url = await _start_raw_http_server(_handler)
            proto = _make_proto()
            caught: ModelError | None = None
            try:
                async for _ in proto.stream(_make_req(url)):
                    pass
            except ModelError as exc:
                caught = exc
            finally:
                await proto.close()
                server.close()
                await server.wait_closed()
            assert caught is not None
            return caught, seen_diags
        finally:
            install_transport_diagnostics(None)

    async def run() -> None:
        # 1. HTTP 429 with Retry-After: 2 (duplicate header -> first value wins!)
        body_429 = json.dumps({"error": {"type": "rate_limit_error", "message": "sk-LEAK-429"}}).encode()
        raw_429 = (
            f"HTTP/1.1 429 Too Many Requests\r\n"
            f"Content-Type: application/json\r\n"
            f"Retry-After: 2\r\n"
            f"Retry-After: 99\r\n"
            f"Content-Length: {len(body_429)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode() + body_429
        err, diags = await _invoke_http(raw_429)
        assert err.code == "rate-limit" and err.retryable is True
        assert err.retry_after_ms == 2000
        assert err.details == {
            "status": 429,
            "retryAfterMs": 2000,
            "upstream": {"type": "rate_limit_error", "message": "sk-LEAK-429"},
        }
        assert diags == []

        # 2. HTTP 429 with Retry-After: 0 -> retryAfterMs: 0 explicitly present
        raw_429_zero = (
            f"HTTP/1.1 429 Too Many Requests\r\n"
            f"Content-Type: application/json\r\n"
            f"Retry-After: 0\r\n"
            f"Content-Length: {len(body_429)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode() + body_429
        err0, _ = await _invoke_http(raw_429_zero)
        assert err0.code == "rate-limit" and err0.retry_after_ms == 0
        assert err0.details == {
            "status": 429,
            "retryAfterMs": 0,
            "upstream": {"type": "rate_limit_error", "message": "sk-LEAK-429"},
        }

        # 3. HTTP 429 with invalid Retry-After -> retry_after_ms == 0 AND omit details.retryAfterMs
        raw_429_bad = (
            f"HTTP/1.1 429 Too Many Requests\r\n"
            f"Content-Type: application/json\r\n"
            f"Retry-After: invalid-garbage\r\n"
            f"Content-Length: {len(body_429)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode() + body_429
        err_bad, _ = await _invoke_http(raw_429_bad)
        assert err_bad.code == "rate-limit" and err_bad.retry_after_ms == 0
        assert err_bad.details == {
            "status": 429,
            "upstream": {"type": "rate_limit_error", "message": "sk-LEAK-429"},
        }

        # 4. HTTP 503 with Retry-After: 3 + server_error body -> SINGLE http-response-5xx emit + bounded upstream!
        body_503 = json.dumps({"error": {"type": "server_error", "message": "sk-LEAK-503"}}).encode()
        raw_503 = (
            f"HTTP/1.1 503 Service Unavailable\r\n"
            f"Content-Type: application/json\r\n"
            f"Retry-After: 3\r\n"
            f"Content-Length: {len(body_503)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode() + body_503
        err503, diags503 = await _invoke_http(raw_503)
        assert err503.code == "transport" and err503.retryable is True
        assert err503.retry_after_ms == 3000
        assert len(diags503) == 1, f"expected single diagnostic on 503, got {diags503}"
        assert diags503[0]["source"] == "http-response-5xx"
        assert diags503[0]["status"] == 503
        assert err503.details is not None
        assert err503.details["transport"]["source"] == "http-response-5xx"
        assert err503.details["transport"]["status"] == 503
        assert isinstance(err503.details["transport"]["elapsedMs"], int)
        assert err503.details["upstream"] == {"type": "server_error", "message": "sk-LEAK-503"}

        # 5. HTTP 503 with Retry-After: 3 + context_length_exceeded -> context-overflow, NO retryAfterMs, NO transport!
        body_ovf = json.dumps({"error": {"code": "context_length_exceeded", "message": "too big"}}).encode()
        raw_503_ovf = (
            f"HTTP/1.1 503 Service Unavailable\r\n"
            f"Content-Type: application/json\r\n"
            f"Retry-After: 3\r\n"
            f"Content-Length: {len(body_ovf)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode() + body_ovf
        err_ovf, diags_ovf = await _invoke_http(raw_503_ovf)
        assert err_ovf.code == "context-overflow" and err_ovf.retryable is False
        assert err_ovf.retry_after_ms == 0
        assert err_ovf.details == {"upstream": {"code": "context_length_exceeded", "message": "too big"}}
        assert diags_ovf == []

        # 6. HTTP 200 SSE embedded 429 -> rate-limit WITH embedded status: 429 & upstream.message
        sse_429 = b'data: {"error":{"code":429,"message":"slow down"}}\n\n'
        raw_sse_429 = (
            f"HTTP/1.1 200 OK\r\n"
            f"Content-Type: text/event-stream; charset=utf-8\r\n"
            f"Content-Length: {len(sse_429)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode() + sse_429
        err_emb_429, _ = await _invoke_http(raw_sse_429)
        assert err_emb_429.code == "rate-limit" and err_emb_429.retryable is True
        assert err_emb_429.details == {"status": 429, "upstream": {"message": "slow down"}}

        # 7. HTTP 200 SSE truncated stream -> incomplete-stream with elapsedMs & bytes
        sse_trunc = b": keepalive\n\n"
        raw_trunc = (
            f"HTTP/1.1 200 OK\r\n"
            f"Content-Type: text/event-stream\r\n"
            f"Content-Length: {len(sse_trunc)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode() + sse_trunc
        err_inc, _ = await _invoke_http(raw_trunc)
        assert err_inc.code == "incomplete-stream" and err_inc.retryable is True
        assert err_inc.details is not None
        assert isinstance(err_inc.details["elapsedMs"], int)
        assert err_inc.details["bytes"] == len(sse_trunc)

        # 8. HTTP 200 SSE invalid UTF-8 -> transport stream-read-exception with bytes
        bad_utf8 = b"\xff\xfe\xfd"
        raw_utf8 = (
            f"HTTP/1.1 200 OK\r\n"
            f"Content-Type: text/event-stream\r\n"
            f"Content-Length: {len(bad_utf8)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode() + bad_utf8
        err_utf8, diags_utf8 = await _invoke_http(raw_utf8)
        assert err_utf8.code == "transport" and err_utf8.retryable is True
        assert len(diags_utf8) == 1 and diags_utf8[0]["source"] == "stream-read-exception"
        assert err_utf8.details == {"transport": diags_utf8[0]}
        assert err_utf8.details["transport"]["bytes"] == 3

        # 9. HTTP 200 SSE api_error -> model-error with bounded upstream.type & unredacted upstream.message
        sse_api = b'data: {"error":{"type":"api_error","message":"sk-LEAK-SSE-API"}}\n\n'
        raw_api = (
            f"HTTP/1.1 200 OK\r\n"
            f"Content-Type: text/event-stream\r\n"
            f"Content-Length: {len(sse_api)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode() + sse_api
        err_api, _ = await _invoke_http(raw_api)
        assert err_api.code == "model-error" and err_api.retryable is False
        assert err_api.details == {"upstream": {"type": "api_error", "message": "sk-LEAK-SSE-API"}}

    asyncio.run(run())


def test_default_transport_diagnostics_emits_zero_bytes_to_stderr_subprocess() -> None:
    """Real subprocess proof that default transport diagnostics NEVER write to stderr / fd 2."""
    script = """
import asyncio, time
from solaris_agent.errors import ModelError
from solaris_agent.llm import ChatCompletions
from solaris_agent.llm.transport_diagnostics import emit_transport_diagnostic

async def main():
    diag = emit_transport_diagnostic("http-response-5xx", time.monotonic(), {"status": 503})
    assert diag is not None and diag["source"] == "http-response-5xx" and diag["status"] == 503

    proto = ChatCompletions()
    req = {
        "provider": {
            "id": "p",
            "type": "chat-completions",
            "baseUrl": "http://127.0.0.1:1/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "m", "contextTokens": 8192, "maxOutputTokens": 128}],
        },
        "secret": "k",
        "payload": {"model": "m", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 128},
    }
    try:
        async for _ in proto.stream(req):
            pass
    except ModelError as exc:
        assert exc.code == "transport"
        assert exc.details["transport"]["source"] == "send-exception"
    finally:
        await proto.close()

asyncio.run(main())
print("ZERO_STDERR_OK")
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, f"subprocess failed: {proc.stderr}"
    assert "ZERO_STDERR_OK" in proc.stdout
    assert proc.stderr == "", f"expected 0 bytes on stderr, got: {proc.stderr!r}"


# ============================================================================
# 4. In-step retry loop, credential rotation, partial usage, delta & attempt_retry
# ============================================================================


def test_in_step_retry_recovery_credential_rotation_partial_usage_and_watch_ordering(tmp_path: Path) -> None:
    async def run() -> None:
        seen_secrets: list[str] = []
        cred_calls = 0

        async def _resolve_cred(_ref: str) -> str:
            nonlocal cred_calls
            cred_calls += 1
            return f"secret-v{cred_calls}"

        class MidStreamRetryProto:
            def __init__(self) -> None:
                self.calls = 0

            async def stream(self, req: dict[str, Any]):
                self.calls += 1
                seen_secrets.append(req["secret"])
                if self.calls == 1:
                    # Empty delta MUST be ignored (no sequence increment, no watch event)
                    yield {"type": "delta", "kind": "text", "text": ""}
                    # Omitted blockIndex -> fallback blockIndex=0 (text), then blockIndex=1 (reasoning)
                    yield {"type": "delta", "kind": "text", "text": "draft-1"}
                    yield {"type": "delta", "kind": "reasoning", "text": "think-1"}
                    yield {"type": "usage", "usage": {"input": 40}, "finalFields": ["input"]}
                    raise ModelError(
                        "transport",
                        retryable=True,
                        details={
                            "transport": {
                                "source": "stream-read-exception",
                                "elapsedMs": 88,
                                "bytes": 256,
                                "status": 502,  # MUST be stripped by public_diagnostics!
                            },
                            "proseLeak": "sk-MUST-STRIP",
                        },
                    )
                yield {"type": "delta", "kind": "text", "text": "final-answer"}
                yield {
                    "type": "result",
                    "text": "final-answer",
                    "blocks": [{"type": "text", "text": "final-answer"}],
                    "stop": "stop",
                    "usage": {"input": 50, "output": 12},
                    "finalFields": ["input", "output"],
                }

        proto = MidStreamRetryProto()
        prof = define_profile(
            id="main",
            instructions="I",
            models={"default": "prov/fast"},
            limits={
                "maxTurnSteps": 1,  # Proves retry does NOT double-charge maxTurnSteps!
                "maxTurnModelCalls": 2,
                "modelRetry": {"maxAttempts": 4, "initialDelayMs": 0, "maxDelayMs": 0, "retryOnMidStream": True},
            },
        )
        srv = create_agent_server(
            data_dir=tmp_path / "retry_ok",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=proto,
            resolve_credential=_resolve_cred,
        )
        try:
            sess = await srv.create_session(profile_id="main")
            watch = sess.watch()
            await watch.__anext__()  # snapshot

            await sess.submit("recover mid-stream")
            await sess.when_idle(timeout_s=5.0)

            assert proto.calls == 2
            assert seen_secrets == ["secret-v1", "secret-v2"]
            turns = sess.turns()
            assert len(turns) == 1
            assert turns[0]["status"] == "completed"
            assert turns[0]["output"] == "final-answer"

            # Usage aggregates BOTH attempts!
            u = sess.usage()
            assert u["totals"]["attempts"] == 2
            assert u["totals"]["tokens"]["input"]["observed"] == 90
            assert u["totals"]["tokens"]["output"]["observed"] == 12

            # Journal has ONE request:<ref> and TWO attempts :1 (failed with sanitized details) & :2 (succeeded)
            req_keys = [k for k in sess._journal.records if k.startswith("request:")]
            assert len(req_keys) == 1
            req_ref = req_keys[0][len("request:"):]
            att1 = sess._journal.records.get(f"attempt:{req_ref}:1")
            att2 = sess._journal.records.get(f"attempt:{req_ref}:2")
            assert att1["status"] == "failed" and att1["number"] == 1
            assert att1["usage"] == {"input": 40}
            assert att1["error"] == {
                "code": "transport",
                "details": {"transport": {"source": "stream-read-exception", "elapsedMs": 88, "bytes": 256}},
            }
            assert att2["status"] == "succeeded" and att2["number"] == 2

            # Verify exact Watch event sequence & fields!
            evs = await _drain_watch(watch)
            await watch.aclose()
            d_evs = [e for e in evs if e["type"] == "delta"]
            assert len(d_evs) == 3  # empty delta ignored!
            assert d_evs[0] == {
                "type": "delta",
                "conversationId": "main",
                "turnId": turns[0]["turnId"],
                "requestRef": req_ref,
                "attempt": 1,
                "kind": "text",
                "blockIndex": 0,
                "text": "draft-1",
                "sequence": 1,
            }
            assert d_evs[1]["attempt"] == 1 and d_evs[1]["kind"] == "reasoning" and d_evs[1]["blockIndex"] == 1 and d_evs[1]["sequence"] == 2
            assert d_evs[2]["attempt"] == 2 and d_evs[2]["kind"] == "text" and d_evs[2]["blockIndex"] == 0 and d_evs[2]["sequence"] == 1

            idx_u1 = next(i for i, e in enumerate(evs) if e["type"] == "usage" and e["attempt"] == 1)
            idx_ar = next(i for i, e in enumerate(evs) if e["type"] == "attempt_retry")
            idx_d2 = next(i for i, e in enumerate(evs) if e["type"] == "delta" and e["attempt"] == 2)
            idx_u2 = next(i for i, e in enumerate(evs) if e["type"] == "usage" and e["attempt"] == 2)
            idx_tc = next(i for i, e in enumerate(evs) if e["type"] == "turn_completed")
            assert idx_u1 < idx_ar < idx_d2 < idx_u2 < idx_tc

            ar = evs[idx_ar]
            assert ar["commitSeq"] == evs[idx_u1]["commitSeq"]
            assert ar["conversationId"] == "main"
            assert ar["turnId"] == turns[0]["turnId"]
            assert ar["requestRef"] == req_ref
            assert ar["purpose"] == "turn"
            assert ar["model"] == "prov/fast"
            assert ar["failedAttempt"] == 1
            assert ar["nextAttempt"] == 2
            assert ar["maxAttempts"] == 4
            assert ar["delayMs"] == 0
            assert ar["code"] == "transport"
            assert ar["hadDelta"] is True
            assert ar["details"] == {"transport": {"source": "stream-read-exception", "elapsedMs": 88, "bytes": 256}}
            assert "sk-MUST-STRIP" not in json.dumps(ar)

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ============================================================================
# 5. Eligibility boundaries: retryOnMidStream, closed set, quotas, turnDurationMs
# ============================================================================


def test_retry_eligibility_mid_stream_closed_set_and_quota_boundaries(tmp_path: Path) -> None:
    async def run() -> None:
        # 5a. retryOnMidStream=False: empty delta does NOT count as hadDelta; non-empty delta blocks retry!
        class EmptyDeltaThenFailProto:
            def __init__(self) -> None:
                self.n = 0

            async def stream(self, _req: dict[str, Any]):
                self.n += 1
                if self.n == 1:
                    yield {"type": "delta", "kind": "text", "text": ""}
                    raise ModelError("transport", retryable=True)
                yield {"type": "result", "text": "recovered-empty-delta", "blocks": [{"type": "text", "text": "recovered-empty-delta"}], "stop": "stop"}

        p_no_mid = define_profile(
            id="nomid",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"modelRetry": {"maxAttempts": 3, "initialDelayMs": 0, "maxDelayMs": 0, "retryOnMidStream": False}},
        )
        srv1 = create_agent_server(
            data_dir=tmp_path / "nomid1",
            profiles=[p_no_mid],
            providers=[DEFAULT_PROVIDER],
            protocol=EmptyDeltaThenFailProto(),
        )
        try:
            s1 = await srv1.create_session(profile_id="nomid")
            await s1.submit("go")
            await s1.when_idle(timeout_s=5.0)
            assert s1.turns()[-1]["status"] == "completed" and s1.turns()[-1]["output"] == "recovered-empty-delta"
            await s1.close()
        finally:
            await srv1.close()

        class RealDeltaThenFailProto:
            def __init__(self) -> None:
                self.n = 0

            async def stream(self, _req: dict[str, Any]):
                self.n += 1
                yield {"type": "delta", "kind": "text", "text": "real-chunk"}
                raise ModelError("transport", retryable=True)

        p2_proto = RealDeltaThenFailProto()
        srv2 = create_agent_server(
            data_dir=tmp_path / "nomid2",
            profiles=[p_no_mid],
            providers=[DEFAULT_PROVIDER],
            protocol=p2_proto,
        )
        try:
            s2 = await srv2.create_session(profile_id="nomid")
            await s2.submit("go")
            await s2.when_idle(timeout_s=5.0)
            assert p2_proto.n == 1  # MUST NOT retry after real mid-stream delta!
            assert s2.turns()[-1]["status"] == "failed" and s2.turns()[-1]["code"] == "transport"
            await s2.close()
        finally:
            await srv2.close()

        # 5b. Closed retryable set: rogue ModelError("model-error", retryable=True) & context-overflow MUST NOT retry!
        for rogue_err in (
            ModelError("model-error", retryable=True, details={"upstream": {"type": "api_error", "message": "sk-NO"}}),
            ModelError("context-overflow", retryable=True),
        ):
            calls_box = [0]

            class RogueProto:
                async def stream(self, _req: dict[str, Any], _err=rogue_err, _box=calls_box):
                    _box[0] += 1
                    raise _err
                    yield  # pragma: no cover

            p_fast = define_profile(
                id="fast",
                instructions="I",
                models={"default": "prov/fast"},
                limits={"modelRetry": {"maxAttempts": 4, "initialDelayMs": 0, "maxDelayMs": 0}},
            )
            srv_r = create_agent_server(
                data_dir=tmp_path / f"rogue_{rogue_err.code}",
                profiles=[p_fast],
                providers=[DEFAULT_PROVIDER],
                protocol=RogueProto(),
            )
            try:
                sr = await srv_r.create_session(profile_id="fast")
                await sr.submit("go")
                await sr.when_idle(timeout_s=5.0)
                assert calls_box[0] == 1
                ft = sr.turns()[-1]
                assert ft["status"] == "failed" and ft["code"] == rogue_err.code
                assert ft["retryable"] is False
                if rogue_err.code == "model-error":
                    assert ft["details"] == {"upstream": {"type": "api_error", "message": "sk-NO"}}
                await sr.close()
            finally:
                await srv_r.close()

        # 5c. L2 empty stream (no result yielded) -> retryable incomplete-stream with elapsedMs -> succeeds on attempt 2!
        class EmptyStreamOnceProto:
            def __init__(self) -> None:
                self.n = 0

            async def stream(self, _req: dict[str, Any]):
                self.n += 1
                if self.n == 1:
                    if False:
                        yield {}
                    return
                yield {"type": "result", "text": "after-empty", "blocks": [{"type": "text", "text": "after-empty"}], "stop": "stop"}

        p_empty_ok = define_profile(
            id="emp",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"modelRetry": {"maxAttempts": 2, "initialDelayMs": 0, "maxDelayMs": 0}},
        )
        srv_e = create_agent_server(
            data_dir=tmp_path / "empty_stream",
            profiles=[p_empty_ok],
            providers=[DEFAULT_PROVIDER],
            protocol=EmptyStreamOnceProto(),
        )
        try:
            se = await srv_e.create_session(profile_id="emp")
            await se.submit("go")
            await se.when_idle(timeout_s=5.0)
            assert se.turns()[-1]["status"] == "completed" and se.turns()[-1]["output"] == "after-empty"
            req_k = next(k for k in se._journal.records if k.startswith("request:"))
            a1 = se._journal.records.get(f"attempt:{req_k[len('request:'):]}:1")
            assert a1["status"] == "failed" and a1["error"]["code"] == "incomplete-stream"
            assert isinstance(a1["error"]["details"]["elapsedMs"], int)
            await se.close()
        finally:
            await srv_e.close()

        # 5d. maxTurnModelCalls exhausted -> STOP retrying & surface real model error (NOT turn-model-limit!)
        class AlwaysTransportProto:
            def __init__(self) -> None:
                self.n = 0

            async def stream(self, _req: dict[str, Any]):
                self.n += 1
                raise ModelError("transport", retryable=True, details={"transport": {"source": "send-exception", "elapsedMs": 5}})
                yield  # pragma: no cover

        proto_lim = AlwaysTransportProto()
        p_lim = define_profile(
            id="lim",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"maxTurnModelCalls": 2, "modelRetry": {"maxAttempts": 4, "initialDelayMs": 0, "maxDelayMs": 0}},
        )
        srv_l = create_agent_server(
            data_dir=tmp_path / "model_call_lim",
            profiles=[p_lim],
            providers=[DEFAULT_PROVIDER],
            protocol=proto_lim,
        )
        try:
            sl = await srv_l.create_session(profile_id="lim")
            await sl.submit("go")
            await sl.when_idle(timeout_s=5.0)
            assert proto_lim.n == 2
            ft = sl.turns()[-1]
            assert ft["status"] == "failed" and ft["code"] == "transport"
            assert ft["retryable"] is True
            assert ft["details"] == {"transport": {"source": "send-exception", "elapsedMs": 5}}
            await sl.close()
        finally:
            await srv_l.close()

        # 5e. streamIdleTimeoutMs retries & carries { limit, elapsedMs } in details
        class StallOnceProto:
            def __init__(self) -> None:
                self.n = 0

            async def stream(self, _req: dict[str, Any]):
                self.n += 1
                if self.n == 1:
                    await asyncio.sleep(5.0)
                yield {"type": "result", "text": "unstalled", "blocks": [{"type": "text", "text": "unstalled"}], "stop": "stop"}

        p_idle = define_profile(
            id="idle",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"streamIdleTimeoutMs": 60, "modelRetry": {"maxAttempts": 2, "initialDelayMs": 0, "maxDelayMs": 0}},
        )
        srv_i = create_agent_server(
            data_dir=tmp_path / "idle_retry",
            profiles=[p_idle],
            providers=[DEFAULT_PROVIDER],
            protocol=StallOnceProto(),
        )
        try:
            si = await srv_i.create_session(profile_id="idle")
            await si.submit("go")
            await si.when_idle(timeout_s=5.0)
            assert si.turns()[-1]["status"] == "completed" and si.turns()[-1]["output"] == "unstalled"
            req_k = next(k for k in si._journal.records if k.startswith("request:"))
            a1 = si._journal.records.get(f"attempt:{req_k[len('request:'):]}:1")
            assert a1["error"]["code"] == "stream-idle-timeout"
            assert a1["error"]["details"]["limit"] == 60
            assert isinstance(a1["error"]["details"]["elapsedMs"], int)
            await si.close()
        finally:
            await srv_i.close()

    asyncio.run(run())


def test_turn_duration_exceeded_settles_attempt_and_bounds_retry_delay(tmp_path: Path) -> None:
    async def run() -> None:
        # 1. In-flight turn-duration-exceeded settles attempt:<ref>:1 as failed + preserves partial usage!
        class SlowUsageProto:
            async def stream(self, _req: dict[str, Any]):
                yield {"type": "usage", "usage": {"input": 33}, "finalFields": ["input"]}
                await asyncio.sleep(5.0)
                yield {"type": "result", "text": "late", "blocks": [], "stop": "stop"}

        p_dur = define_profile(
            id="dur",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"turnDurationMs": 80, "modelRetry": {"maxAttempts": 3, "initialDelayMs": 0, "maxDelayMs": 0}},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "dur_inflight",
            profiles=[p_dur],
            providers=[DEFAULT_PROVIDER],
            protocol=SlowUsageProto(),
        )
        try:
            sess = await srv.create_session(profile_id="dur")
            await sess.submit("hang")
            await sess.when_idle(timeout_s=5.0)
            ft = sess.turns()[-1]
            assert ft["status"] == "failed" and ft["code"] == "turn-duration-exceeded"
            assert "retryable" not in ft  # non-model failure -> omit retryable!
            req_k = next(k for k in sess._journal.records if k.startswith("request:"))
            a1 = sess._journal.records.get(f"attempt:{req_k[len('request:'):]}:1")
            assert a1["status"] == "failed" and a1["error"]["code"] == "turn-duration-exceeded"
            assert a1["usage"] == {"input": 33} and a1["finalFields"] == ["input"]
            assert sess.usage()["totals"]["tokens"]["input"]["observed"] == 33
            await sess.close()
        finally:
            await srv.close()

        # 2. 0 < remainingMs <= delayMs -> STOP retrying without burning remaining clock, surface original model error!
        class FailWithRetryAfterProto:
            def __init__(self) -> None:
                self.n = 0

            async def stream(self, _req: dict[str, Any]):
                self.n += 1
                raise ModelError("rate-limit", retryable=True, retry_after_ms=5000, details={"status": 429, "retryAfterMs": 5000})
                yield  # pragma: no cover

        proto_ra = FailWithRetryAfterProto()
        p_budget = define_profile(
            id="bud",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"turnDurationMs": 400, "modelRetry": {"maxAttempts": 4, "initialDelayMs": 100, "maxDelayMs": 10_000}},
        )
        srv2 = create_agent_server(
            data_dir=tmp_path / "dur_budget",
            profiles=[p_budget],
            providers=[DEFAULT_PROVIDER],
            protocol=proto_ra,
        )
        try:
            s2 = await srv2.create_session(profile_id="bud")
            t0 = time.monotonic()
            await s2.submit("go")
            await s2.when_idle(timeout_s=5.0)
            elapsed = time.monotonic() - t0
            assert elapsed < 0.35  # Did not sleep 400ms or 5000ms!
            assert proto_ra.n == 1
            ft2 = s2.turns()[-1]
            assert ft2["status"] == "failed" and ft2["code"] == "rate-limit"
            assert ft2["retryable"] is True
            assert ft2["details"] == {"status": 429, "retryAfterMs": 5000}
            await s2.close()
        finally:
            await srv2.close()

        # 3. Deadline expiring during backoff sleep -> fail with turn-duration-exceeded, NO phantom :2!
        class FailOnceSleepExpireProto:
            def __init__(self) -> None:
                self.n = 0

            async def stream(self, _req: dict[str, Any]):
                self.n += 1
                raise ModelError("transport", retryable=True, details={"transport": {"source": "send-exception", "elapsedMs": 3}})
                yield  # pragma: no cover

        proto_exp = FailOnceSleepExpireProto()
        p_exp = define_profile(
            id="exp",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"modelRetry": {"maxAttempts": 3, "initialDelayMs": 80, "maxDelayMs": 80}},
        )
        srv3 = create_agent_server(
            data_dir=tmp_path / "dur_sleep_expire",
            profiles=[p_exp],
            providers=[DEFAULT_PROVIDER],
            protocol=proto_exp,
        )
        try:
            s3 = await srv3.create_session(profile_id="exp")
            w3 = s3.watch()
            await w3.__anext__()

            async def _wait_ar3() -> dict[str, Any]:
                async for ev in w3:
                    if ev.get("type") == "attempt_retry":
                        return ev
                raise AssertionError("missing attempt_retry")

            waiter3 = asyncio.create_task(_wait_ar3())
            await s3.submit("expire during sleep")
            ar3 = await asyncio.wait_for(waiter3, timeout=2.0)
            # Tighten turnDurationMs while backoff sleep is active so deadline expires on wake!
            await s3.update_limits({"turnDurationMs": 1})
            await s3.when_idle(timeout_s=5.0)
            await w3.aclose()

            assert proto_exp.n == 1
            ft3 = s3.turns()[-1]
            assert ft3["status"] == "failed" and ft3["code"] == "turn-duration-exceeded"
            assert "retryable" not in ft3
            rref3 = ar3["requestRef"]
            assert s3._journal.records.get(f"attempt:{rref3}:1")["status"] == "failed"
            assert s3._journal.records.get(f"attempt:{rref3}:2") is None
            await s3.close()
        finally:
            await srv3.close()

    asyncio.run(run())


# ============================================================================
# 6. 0ms Preemption (interrupt & cancel) during backoff sleep
# ============================================================================


def test_backoff_sleep_zero_ms_preemption_on_interrupt_and_cancel(tmp_path: Path) -> None:
    async def run() -> None:
        # 6a. Interrupt during 5000ms backoff sleep -> 0ms wake, NO phantom :2, NO leaked maxTurnModelCalls!
        entered_sleep = asyncio.Event()

        class SlowBackoffProto:
            def __init__(self) -> None:
                self.n = 0

            async def stream(self, _req: dict[str, Any]):
                self.n += 1
                if self.n == 1:
                    raise ModelError("transport", retryable=True)
                yield {"type": "result", "text": "pivoted-ok", "blocks": [{"type": "text", "text": "pivoted-ok"}], "stop": "stop"}

        proto_int = SlowBackoffProto()
        p_long = define_profile(
            id="long",
            instructions="I",
            models={"default": "prov/fast"},
            limits={
                "maxTurnModelCalls": 2,  # 1 used by attempt 1; sleep preempted -> slot 2 MUST remain for pivoted step!
                "modelRetry": {"maxAttempts": 4, "initialDelayMs": 5000, "maxDelayMs": 5000},
            },
        )
        srv = create_agent_server(
            data_dir=tmp_path / "preempt_int",
            profiles=[p_long],
            providers=[DEFAULT_PROVIDER],
            protocol=proto_int,
        )
        try:
            sess = await srv.create_session(profile_id="long")
            watch = sess.watch()
            await watch.__anext__()

            async def _wait_retry_ev() -> dict[str, Any]:
                async for ev in watch:
                    if ev.get("type") == "attempt_retry":
                        entered_sleep.set()
                        return ev
                raise AssertionError("watch closed before attempt_retry")

            waiter = asyncio.create_task(_wait_retry_ev())
            await sess.submit("start")
            ar_ev = await asyncio.wait_for(waiter, timeout=2.0)
            assert ar_ev["delayMs"] >= 2500

            t0 = time.monotonic()
            await sess.conversations.foreground().interrupt([{"type": "message", "content": "pivot now"}])
            await sess.when_idle(timeout_s=5.0)
            elapsed = time.monotonic() - t0
            assert elapsed < 1.0, f"interrupt did not preempt backoff sleep immediately ({elapsed:.2f}s)"
            await watch.aclose()

            assert proto_int.n == 2
            assert sess.turns()[-1]["status"] == "completed" and sess.turns()[-1]["output"] == "pivoted-ok"
            # Original request has ONLY attempt:1 (NO phantom attempt:2!)
            orig_ref = ar_ev["requestRef"]
            assert sess._journal.records.get(f"attempt:{orig_ref}:1")["status"] == "failed"
            assert sess._journal.records.get(f"attempt:{orig_ref}:2") is None
            await sess.close()
        finally:
            await srv.close()

        # 6b. Cancel during 5000ms backoff sleep -> 0ms wake, NO phantom :2!
        proto_can = SlowBackoffProto()
        srv2 = create_agent_server(
            data_dir=tmp_path / "preempt_cancel",
            profiles=[p_long],
            providers=[DEFAULT_PROVIDER],
            protocol=proto_can,
        )
        try:
            s2 = await srv2.create_session(profile_id="long")
            w2 = s2.watch()
            await w2.__anext__()

            async def _wait_retry2() -> dict[str, Any]:
                async for ev in w2:
                    if ev.get("type") == "attempt_retry":
                        return ev
                raise AssertionError("no attempt_retry")

            waiter2 = asyncio.create_task(_wait_retry2())
            await s2.submit("start")
            ar2 = await asyncio.wait_for(waiter2, timeout=2.0)

            t0 = time.monotonic()
            await s2.conversations.foreground().cancel()
            await s2.when_idle(timeout_s=5.0)
            elapsed2 = time.monotonic() - t0
            assert elapsed2 < 1.0
            await w2.aclose()

            assert proto_can.n == 1
            assert s2._journal.records.get(f"attempt:{ar2['requestRef']}:1")["status"] == "failed"
            assert s2._journal.records.get(f"attempt:{ar2['requestRef']}:2") is None
            await s2.close()
        finally:
            await srv2.close()

    asyncio.run(run())


# ============================================================================
# 7. Sideband, Probe, Compaction, Recall retries & sleep-cancel guard
# ============================================================================


def test_sideband_probe_compaction_recall_retry_and_sleep_cancel_guard(tmp_path: Path) -> None:
    async def run() -> None:
        cred_n = 0
        seen_sb_secrets: list[str] = []

        def _cred(_ref: str) -> str:
            nonlocal cred_n
            cred_n += 1
            return f"sb-secret-{cred_n}"

        class ScriptedRetryProto:
            def __init__(self, script: list[Any]) -> None:
                self._script = list(script)
                self.i = 0

            async def stream(self, req: dict[str, Any]):
                seen_sb_secrets.append(req["secret"])
                item = self._script[self.i]
                self.i += 1
                if isinstance(item, Exception):
                    yield {"type": "usage", "usage": {"input": 7}, "finalFields": ["input"]}
                    raise item
                yield {
                    "type": "result",
                    "text": item["text"],
                    "blocks": [{"type": "text", "text": item["text"]}],
                    "stop": item.get("stop", "stop"),
                    **({"toolCalls": item["toolCalls"]} if item.get("toolCalls") else {}),
                    "usage": {"input": 10, "output": 5},
                    "finalFields": ["input", "output"],
                }

        comp_plan = json.dumps({
            "spans": [
                {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Condensed user turn", "preservedRefs": None},
                {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": None, "preservedRefs": None},
            ],
        })
        big_user_text = "A" * 13_000
        prof = define_profile(
            id="main",
            instructions="I",
            models={"default": "prov/fast"},
            context={"compaction": {}, "recall": {"synthesis": True}},
            limits={"modelRetry": {"maxAttempts": 3, "initialDelayMs": 0, "maxDelayMs": 0}},
        )

        # Clean exact scripted test for sideband, probe, compaction, and recall!
        proto2 = ScriptedRetryProto([
            {"text": "u0-reply"},
            {"text": "u1-reply"},
            # sideband retry
            ModelError("transport", retryable=True, details={"transport": {"source": "http-response-5xx", "elapsedMs": 11, "status": 502}}),
            {"text": "sb-ok"},
            # probe retry
            ModelError("rate-limit", retryable=True, details={"status": 429}),
            {"text": "probe-ok"},
            # compaction retry
            ModelError("incomplete-stream", retryable=True, details={"elapsedMs": 9}),
            {"text": comp_plan},
            # Turn 3 triggers recall_context synthesis retry
            {"text": "", "stop": "tools", "toolCalls": [{"id": "rc1", "name": "recall_context", "arguments": json.dumps({"startUnitId": "u_1", "endUnitId": "u_2", "question": "what was in u_1?"})}]},
            ModelError("transport", retryable=True, details={"transport": {"source": "send-exception", "elapsedMs": 4}}),
            {"text": "recalled-answer"},
            {"text": "turn3-done"},
        ])
        srv2 = create_agent_server(
            data_dir=tmp_path / "sb_retry_exact",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=proto2,
            resolve_credential=_cred,
        )
        try:
            s = await srv2.create_session(profile_id="main")
            w = s.watch()
            await w.__anext__()

            await s.submit(big_user_text)
            await s.when_idle(timeout_s=5.0)
            await s.submit("second unit")
            await s.when_idle(timeout_s=5.0)

            sb_res = await s.conversations.foreground().sideband(directive_prompt="check")
            assert sb_res["text"] == "sb-ok"

            pr_res = await s.conversations.foreground().probe(prompt="inspect")
            assert pr_res["text"] == "probe-ok"

            cv = await s.compact()
            assert cv is not None

            await s.submit("recall u_0")
            await s.when_idle(timeout_s=5.0)
            assert s.turns()[-1]["status"] == "completed" and s.turns()[-1]["output"] == "turn3-done"

            evs = await _drain_watch(w)
            await w.aclose()
            ar_evs = [e for e in evs if e.get("type") == "attempt_retry"]
            purposes = [e["purpose"] for e in ar_evs]
            assert purposes == ["sideband", "probe", "compaction", "recall"]
            for ev in ar_evs:
                # Non-turn purposes MUST omit turnId (never None!) and have hadDelta == False
                assert "turnId" not in ev
                assert ev["hadDelta"] is False
                assert ev["failedAttempt"] == 1 and ev["nextAttempt"] == 2
            # Every retry re-resolved credentials
            assert len(set(seen_sb_secrets)) == len(seen_sb_secrets)
            await s.close()
        finally:
            await srv2.close()

        # 7b. Sideband sleep-cancel guard: cancelling during backoff sleep NEVER overwrites :1 or writes phantom :2!
        class FailOnceSlowSleepProto:
            async def stream(self, _req: dict[str, Any]):
                raise ModelError("transport", retryable=True, details={"transport": {"source": "send-exception", "elapsedMs": 2}})
                yield  # pragma: no cover

        p_sb_sleep = define_profile(
            id="sbsleep",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"modelRetry": {"maxAttempts": 3, "initialDelayMs": 5000, "maxDelayMs": 5000}},
        )
        srv3 = create_agent_server(
            data_dir=tmp_path / "sb_sleep_cancel",
            profiles=[p_sb_sleep],
            providers=[DEFAULT_PROVIDER],
            protocol=FailOnceSlowSleepProto(),
        )
        try:
            s3 = await srv3.create_session(profile_id="sbsleep")
            w3 = s3.watch()
            await w3.__anext__()

            async def _wait_sb_retry() -> dict[str, Any]:
                async for ev in w3:
                    if ev.get("type") == "attempt_retry":
                        return ev
                raise AssertionError("no attempt_retry")

            waiter3 = asyncio.create_task(_wait_sb_retry())
            sb_task = asyncio.create_task(s3.conversations.foreground().sideband(directive_prompt="wait"))
            ar3 = await asyncio.wait_for(waiter3, timeout=2.0)

            t0 = time.monotonic()
            sb_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await sb_task
            assert (time.monotonic() - t0) < 1.0
            await w3.aclose()

            rref = ar3["requestRef"]
            att1 = s3._journal.records.get(f"attempt:{rref}:1")
            att2 = s3._journal.records.get(f"attempt:{rref}:2")
            assert att1 is not None and att1["status"] == "failed"  # NOT overwritten as cancelled!
            assert att2 is None  # NO phantom :2!
            await s3.close()
        finally:
            await srv3.close()

    asyncio.run(run())


# ============================================================================
# 8. Recovery settling orphaned pending attempts (number=1 & number=2, warm & cold)
# ============================================================================


def test_recovery_settles_orphaned_pending_attempts_warm_cold_and_sec_none(tmp_path: Path) -> None:
    async def run() -> None:
        prof = define_profile(id="main", instructions="I", models={"default": "prov/fast"})
        data_dir = tmp_path / "rec_att"
        srv = create_agent_server(data_dir=data_dir, profiles=[prof], providers=[DEFAULT_PROVIDER])
        try:
            sess = await srv.create_session(session_id="s-rec", profile_id="main")
            # Inject orphaned pending attempt:req1:1 (turn) AND attempt:req2:2 (sideband, after :1 failed)
            def _inject() -> None:
                sess.commit_accounting_changes([
                    request_change({
                        "requestRef": "req1",
                        "purpose": "turn",
                        "owner": {"conversationId": "main", "turnId": "t1"},
                        "model": "prov/fast",
                        "providerId": "prov",
                        "messages": [],
                        "createdAt": "2026-01-01T00:00:01+00:00",
                    }),
                    attempt_change({
                        "requestRef": "req1",
                        "number": 1,
                        "status": "pending",
                        "conversationId": "main",
                        "turnId": "t1",
                        "purpose": "turn",
                        "model": "prov/fast",
                        "createdAt": "2026-01-01T00:00:01+00:00",
                    }),
                    request_change({
                        "requestRef": "req2",
                        "purpose": "sideband",
                        "owner": {"conversationId": "main"},
                        "model": "prov/fast",
                        "providerId": "prov",
                        "messages": [],
                        "createdAt": "2026-01-01T00:00:02+00:00",
                    }),
                    attempt_change({
                        "requestRef": "req2",
                        "number": 1,
                        "status": "failed",
                        "conversationId": "main",
                        "purpose": "sideband",
                        "model": "prov/fast",
                        "error": {"code": "transport"},
                        "createdAt": "2026-01-01T00:00:02+00:00",
                        "finishedAt": "2026-01-01T00:00:03+00:00",
                    }),
                    attempt_change({
                        "requestRef": "req2",
                        "number": 2,
                        "status": "pending",
                        "conversationId": "main",
                        "purpose": "sideband",
                        "model": "prov/fast",
                        "createdAt": "2026-01-01T00:00:04+00:00",
                    }),
                ])

            await sess.run_with_commit_lock(_inject)
            await sess.close()
        finally:
            await srv.close()

        # Warm open (with index/ present) -> recover settles BOTH pending attempts preserving full record fields!
        srv_warm = create_agent_server(data_dir=data_dir, profiles=[prof], providers=[DEFAULT_PROVIDER])
        try:
            sw = await srv_warm.open_session("s-rec")
            assert (data_dir / "sessions" / "s-rec" / "index" / "manifest.json").is_file()
            await sw.recover()
            a1 = sw._journal.records.get("attempt:req1:1")
            a2_1 = sw._journal.records.get("attempt:req2:1")
            a2_2 = sw._journal.records.get("attempt:req2:2")
            assert a1["status"] == "failed" and a1["number"] == 1
            assert a1["error"] == {"code": "interrupted-by-crash"}
            assert a1["createdAt"] == "2026-01-01T00:00:01+00:00" and a1["turnId"] == "t1"
            assert isinstance(a1.get("finishedAt"), str)
            assert a2_1["status"] == "failed"  # untouched!
            assert a2_2["status"] == "failed" and a2_2["number"] == 2
            assert a2_2["error"] == {"code": "interrupted-by-crash"}
            assert a2_2["createdAt"] == "2026-01-01T00:00:04+00:00" and a2_2["purpose"] == "sideband"
            await sw.close()
        finally:
            await srv_warm.close()

        # Cold open (delete index/) with another pending attempt + sec=None fallback check!
        import shutil
        srv_cold = create_agent_server(data_dir=data_dir, profiles=[prof], providers=[DEFAULT_PROVIDER])
        try:
            sc0 = await srv_cold.open_session("s-rec")
            await sc0.run_with_commit_lock(lambda: sc0.commit_accounting_changes([
                attempt_change({
                    "requestRef": "req3",
                    "number": 3,
                    "status": "pending",
                    "conversationId": "main",
                    "purpose": "compaction",
                    "model": "prov/fast",
                    "createdAt": "2026-01-01T00:00:09+00:00",
                }),
            ]))
            await sc0.close()
            shutil.rmtree(data_dir / "sessions" / "s-rec" / "index", ignore_errors=True)

            sc = await srv_cold.open_session("s-rec")
            # Exercise recovery.py's `sec is None` fallback branch (while leaving
            # Journal._secondary intact for Journal's own helper methods).
            from unittest.mock import PropertyMock, patch
            with patch.object(type(sc._journal), "secondary_meta", new_callable=PropertyMock, return_value=None):
                assert getattr(sc._journal, "secondary_meta") is None
                await sc.recover()
            a3 = sc._journal.records.get("attempt:req3:3")
            assert a3["status"] == "failed" and a3["number"] == 3
            assert a3["error"] == {"code": "interrupted-by-crash"}
            assert a3["createdAt"] == "2026-01-01T00:00:09+00:00"
            await sc.close()
        finally:
            await srv_cold.close()

    asyncio.run(run())


# ============================================================================
# 9. 15-code model_retryable parity, read-time projection, & turn_failed.details
# ============================================================================


def test_model_retryable_15_code_table_and_protocol_parity() -> None:
    expected_true = {"transport", "rate-limit", "incomplete-stream", "stream-idle-timeout"}
    expected_false = {
        "context-overflow",
        "context-budget",
        "model-auth",
        "invalid-request",
        "invalid-stream",
        "invalid-usage",
        "unsupported-finish-reason",
        "protocol-closed",
        "model-error",
        "model-output-too-large",
        "model-stream-too-large",
    }
    assert set(MODEL_RETRYABLE_MAP.keys()) == expected_true | expected_false
    assert len(MODEL_RETRYABLE_MAP) == 15
    assert set(RETRYABLE_MODEL_CODES) == expected_true
    for code in expected_true:
        assert model_retryable(code) is True
    for code in expected_false:
        assert model_retryable(code) is False
    for non_model in (
        "turn-duration-exceeded",
        "turn-step-limit",
        "turn-model-limit",
        "turn-tool-limit",
        "interrupted-by-crash",
        "tool-error",
        "internal-error",
        "cancelled",
        None,
        123,
    ):
        assert model_retryable(non_model) is None

    # Automated parity check against _response_error, _TOKEN_CLASSES, _stream_error, _from_error_object
    for status, code_arg in (
        (400, "context_length_exceeded"),
        (401, None),
        (403, None),
        (429, None),
        (500, None),
        (503, None),
        (400, None),
    ):
        err = _response_error(status, code_arg)
        assert model_retryable(err.code) is err.retryable

    for tokens, code, retryable in _TOKEN_CLASSES:
        assert model_retryable(code) is retryable
        sample_tok = next(iter(tokens))
        se = _stream_error({"code": sample_tok}, time.monotonic(), 10)
        assert model_retryable(se.code) is se.retryable
        fe = _from_error_object(200, {"code": sample_tok}, time.monotonic(), 10)
        assert model_retryable(fe.code) is fe.retryable

    # AST scan of ALL ModelError(...) calls in src/solaris_agent/llm/*.py
    llm_dir = Path(__file__).resolve().parent.parent / "src" / "solaris_agent" / "llm"
    discovered: dict[str, set[bool]] = {}
    for py_file in sorted(llm_dir.glob("*.py")):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "ModelError"
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str)
            ):
                code = node.args[0].value
                if code == "unsupported-capability":
                    continue  # optional-extra capability code in ERROR_STATUS, not a wire model code
                retryable = False
                if len(node.args) >= 2 and isinstance(node.args[1], ast.Constant) and isinstance(node.args[1].value, bool):
                    retryable = node.args[1].value
                for kw in node.keywords:
                    if kw.arg == "retryable" and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, bool):
                        retryable = kw.value.value
                discovered.setdefault(code, set()).add(retryable)

    assert len(discovered) >= 10
    for code, rset in discovered.items():
        assert len(rset) == 1, f"inconsistent retryable values for {code}: {rset}"
        assert model_retryable(code) is next(iter(rset)), f"table mismatch for {code}"


def test_read_time_retryable_not_persisted_and_turn_failed_details_projection(tmp_path: Path) -> None:
    async def run() -> None:
        class FailProto:
            async def stream(self, _req: dict[str, Any]):
                raise ModelError(
                    "transport",
                    retryable=True,
                    details={
                        "transport": {"source": "http-response-5xx", "elapsedMs": 19, "status": 503},
                        "secretBody": "sk-MUST-NOT-PERSIST",
                    },
                )
                yield  # pragma: no cover

        prof = define_profile(
            id="main",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"modelRetry": {"maxAttempts": 1}},
        )
        data_dir = tmp_path / "proj"
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=FailProto(),
        )
        try:
            sess = await srv.create_session(session_id="s-proj", profile_id="main")
            watch = sess.watch()
            await watch.__anext__()

            await sess.submit("fail cleanly")
            await sess.when_idle(timeout_s=5.0)
            evs = await _drain_watch(watch)
            await watch.aclose()

            # Watch turn_failed carries BOTH top-level sanitized details AND error.details!
            tf_ev = next(e for e in evs if e["type"] == "turn_failed")
            expected_details = {"transport": {"source": "http-response-5xx", "elapsedMs": 19, "status": 503}}
            assert tf_ev["code"] == "transport"
            assert tf_ev["details"] == expected_details
            assert tf_ev["error"]["details"] == expected_details
            assert "sk-MUST-NOT-PERSIST" not in json.dumps(tf_ev)

            # Session.turns(), ConversationHandle.turns(), and SessionInspector.turns() all project retryable + details!
            t_sess = sess.turns()[-1]
            t_conv = sess.conversations.foreground().turns()[-1]
            assert t_sess == t_conv
            assert t_sess["retryable"] is True
            assert t_sess["details"] == expected_details
            assert t_sess["error"]["details"] == expected_details

            insp = await srv.inspect_session("s-proj")
            try:
                t_insp = insp.turns()[-1]
                assert t_insp == t_sess
            finally:
                insp.close()

            # Raw journal.jsonl MUST NOT persist "retryable" on the turn record or leak secretBody!
            journal_text = (data_dir / "sessions" / "s-proj" / "journal.jsonl").read_text(encoding="utf-8")
            assert "sk-MUST-NOT-PERSIST" not in journal_text
            for line in journal_text.splitlines():
                row = json.loads(line)
                for ch in row.get("changes", ()):
                    if isinstance(ch, dict) and ":turn:" in str(ch.get("id", "")) and isinstance(ch.get("value"), dict):
                        assert "retryable" not in ch["value"]

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ============================================================================
# 10. Pillar 5 — Optional DefaultProtocol Proxy Configuration
# ============================================================================


def test_proxy_config_validation_redaction_and_no_proxy_matcher() -> None:
    # Constructors & normalization
    assert normalize_proxy_config(None) == ProxyConfig.none()
    assert normalize_proxy_config("none") == ProxyConfig.none()
    assert normalize_proxy_config({"mode": "none"}) == ProxyConfig.none()
    assert normalize_proxy_config("env") == ProxyConfig.env()
    assert normalize_proxy_config({"mode": "env"}) == ProxyConfig.env()

    pc_url = ProxyConfig.from_url("http://alice:p%C3%A4ss@proxy.corp:8080/", no_proxy=["localhost", ".internal.test"])
    assert pc_url.mode == "custom"
    assert pc_url.no_proxy == ("localhost", ".internal.test")
    assert normalize_proxy_config({"url": "http://alice:p%C3%A4ss@proxy.corp:8080", "noProxy": ["localhost", ".internal.test"]}) == pc_url
    assert normalize_proxy_config({"mode": "custom", "url": "http://alice:p%C3%A4ss@proxy.corp:8080", "no_proxy": ["localhost", ".internal.test"]}) == pc_url

    # Username-only & IPv6 proxy URLs
    pc_user_only = ProxyConfig.from_url("https://bob@[::1]:8443")
    assert resolve_proxy_for_url(pc_user_only, "https://api.example.com/v1") == ("https://[::1]:8443", ("bob", ""))

    # Credential redaction across ProxyConfig and all protocol reprs
    for obj in (
        pc_url,
        pc_user_only,
        DefaultProtocol(proxy=pc_url),
        ChatCompletions(proxy=pc_url),
        OpenAIResponses(proxy=pc_url),
        AnthropicMessages(proxy=pc_url),
    ):
        r = repr(obj)
        assert "alice" not in r and "päss" not in r and "p%C3%A4ss" not in r and "bob" not in r
        assert "***@" in r

    # Fail-fast 400 invalid-proxy validation cases
    invalid_inputs: list[Any] = [
        123,
        True,
        [],
        "",
        "   ",
        "socks5://127.0.0.1:1080",
        "ftp://proxy.corp:21",
        "http:proxy.corp:8080",
        "http://",
        "http:///",
        "http://:8080",
        "http://@proxy.corp:8080",
        "http://a@b@proxy.corp:8080",
        "http://user:%ZZ@proxy.corp:8080",
        "http://user:%2@proxy.corp:8080",
        "http://user:%FF@proxy.corp:8080",
        "http://proxy.corp:8080/path",
        "http://proxy.corp:8080//",
        "http://proxy.corp:8080?x=1",
        "http://proxy.corp:8080?",
        "http://proxy.corp:8080#frag",
        "http://proxy.corp:8080#",
        " http://proxy.corp:8080",
        "http://proxy.corp:8080 ",
        "http://proxy.corp:8080\n",
        "http://proxy.corp:0",
        "http://proxy.corp:65536",
        "http://proxy.corp:abc",
        "http://[::1]:0",
        "http://::1:8080",
        {},
        {"mode": "bad"},
        {"mode": "none", "url": "http://proxy.corp:8080"},
        {"mode": "env", "no_proxy": ["localhost"]},
        {"url": "http://proxy.corp:8080", "http": "http://proxy.corp:8080"},
        {"url": "http://proxy.corp:8080", "https": "http://proxy.corp:8080"},
        {"url": "http://proxy.corp:8080", "unknownKey": True},
        {"url": "http://proxy.corp:8080", "noProxy": ["localhost"], "no_proxy": ["localhost"]},
        {"url": "http://proxy.corp:8080", "no_proxy": "localhost"},  # bare str rejected!
        {"url": "http://proxy.corp:8080", "noProxy": None},
        {"url": "http://proxy.corp:8080", "no_proxy": [""]},
        {"url": "http://proxy.corp:8080", "no_proxy": ["a,b"]},
        {"url": "http://proxy.corp:8080", "no_proxy": ["a b"]},
        {"url": "http://proxy.corp:8080", "no_proxy": ["*.example.com"]},
        {"url": "http://proxy.corp:8080", "no_proxy": ["10.0.0.0/99"]},
        {"url": "http://proxy.corp:8080", "no_proxy": ["::1/200"]},
        {"url": "http://proxy.corp:8080", "no_proxy": ["host:0"]},
        {"url": "http://proxy.corp:8080", "no_proxy": ["host:99999"]},
        {"url": "http://proxy.corp:8080", "no_proxy": ["host:abc"]},
        {"url": "http://proxy.corp:8080", "no_proxy": ["."]},
        {"url": "http://proxy.corp:8080", "no_proxy": ["..example.com"]},
        {"url": "http://proxy.corp:8080", "no_proxy": [".127.0.0.1"]},
        {"url": "http://proxy.corp:8080", "no_proxy": [".127.0.0.1:8080"]},
        {"url": "http://proxy.corp:8080", "no_proxy": ["localhost\n"]},
    ]
    for bad in invalid_inputs:
        with pytest.raises(ServiceError) as ei:
            normalize_proxy_config(bad)
        assert ei.value.code == "invalid-proxy" and ei.value.status == 400, f"failed on {bad!r}"

    # Direct bare str to ProxyConfig.from_url / custom
    with pytest.raises(ServiceError) as ei_bare:
        ProxyConfig.from_url("http://proxy.corp:8080", no_proxy="localhost")
    assert ei_bare.value.code == "invalid-proxy" and ei_bare.value.status == 400

    # Unified no_proxy matching rules
    # 1. Exact '*' matches hostnames, IPv4, and IPv6 literals
    pc_star = ProxyConfig.from_url("http://p:8080", no_proxy=["*"])
    assert resolve_proxy_for_url(pc_star, "https://api.openai.com/v1") == (None, None)
    assert resolve_proxy_for_url(pc_star, "http://127.0.0.1:8080/v1") == (None, None)
    assert resolve_proxy_for_url(pc_star, "http://[::1]:8080/v1") == (None, None)

    # 2. Domain suffixes, case-insensitive, never matching partial labels or IP targets
    pc_dom = ProxyConfig.from_url("http://p:8080", no_proxy=[".example.com", "corp.local"])
    assert resolve_proxy_for_url(pc_dom, "https://EXAMPLE.COM/v1") == (None, None)
    assert resolve_proxy_for_url(pc_dom, "https://api.example.com/v1") == (None, None)
    assert resolve_proxy_for_url(pc_dom, "https://a.b.corp.local/v1") == (None, None)
    assert resolve_proxy_for_url(pc_dom, "https://notexample.com/v1") == ("http://p:8080", None)
    pc_dom_ip = ProxyConfig.from_url("http://p:8080", no_proxy=["1", ".0.1"])
    assert resolve_proxy_for_url(pc_dom_ip, "http://127.0.0.1:8080/v1") == ("http://p:8080", None)

    # 3. Optional :port (including default 80/443 and IPv6 [::1]:port vs unbracketed ::1)
    pc_port = ProxyConfig.from_url(
        "http://p:8080",
        no_proxy=["api.example.com:443", "localhost:8080", "::1", "[fd00::1]:9443"],
    )
    assert resolve_proxy_for_url(pc_port, "https://api.example.com/v1") == (None, None)
    assert resolve_proxy_for_url(pc_port, "http://api.example.com/v1") == ("http://p:8080", None)
    assert resolve_proxy_for_url(pc_port, "http://localhost:8080/v1") == (None, None)
    assert resolve_proxy_for_url(pc_port, "http://localhost:9090/v1") == ("http://p:8080", None)
    assert resolve_proxy_for_url(pc_port, "http://[::1]:1234/v1") == (None, None)
    assert resolve_proxy_for_url(pc_port, "https://[fd00::1]:9443/v1") == (None, None)
    assert resolve_proxy_for_url(pc_port, "https://[fd00::1]:443/v1") == ("http://p:8080", None)

    # 4. IPv4 & IPv6 CIDR matching
    pc_cidr = ProxyConfig.from_url("http://p:8080", no_proxy=["10.0.0.0/8", "fd00::/8"])
    assert resolve_proxy_for_url(pc_cidr, "http://10.25.0.1:8000/v1") == (None, None)
    assert resolve_proxy_for_url(pc_cidr, "http://192.168.1.1:8000/v1") == ("http://p:8080", None)
    assert resolve_proxy_for_url(pc_cidr, "http://[fd12::1]:8000/v1") == (None, None)
    assert resolve_proxy_for_url(pc_cidr, "http://[2001:db8::1]:8000/v1") == ("http://p:8080", None)

    # 5. Per-scheme custom http/https
    pc_split = ProxyConfig.custom(http="http://http-p:8080", https="http://https-p:8443")
    assert resolve_proxy_for_url(pc_split, "http://api.test/v1") == ("http://http-p:8080", None)
    assert resolve_proxy_for_url(pc_split, "https://api.test/v1") == ("http://https-p:8443", None)
    pc_https_only = ProxyConfig.custom(https="http://https-p:8443")
    assert resolve_proxy_for_url(pc_https_only, "http://api.test/v1") == (None, None)
    assert resolve_proxy_for_url(pc_https_only, "https://api.test/v1") == ("http://https-p:8443", None)

    # 6. Per-request env resolution rules (lowercase > uppercase, whitespace=unset, schemeless, fail-closed)
    pc_env = ProxyConfig.env()
    assert resolve_proxy_for_url(
        pc_env,
        "http://api.test/v1",
        environ={"http_proxy": "   ", "HTTP_PROXY": "proxy.local:3128"},
    ) == ("http://proxy.local:3128", None)
    assert resolve_proxy_for_url(
        pc_env,
        "http://api.test/v1",
        environ={"http_proxy": "http://lower:8080", "HTTP_PROXY": "http://upper:9090"},
    ) == ("http://lower:8080", None)
    assert resolve_proxy_for_url(
        pc_env,
        "https://api.test/v1",
        environ={"HTTPS_PROXY": "http://ok-https:8443", "ALL_PROXY": "socks5://bad:1080"},
    ) == ("http://ok-https:8443", None)
    assert resolve_proxy_for_url(
        pc_env,
        "http://api.test/v1",
        environ={"no_proxy": " , *.bad , api.test ", "HTTP_PROXY": "socks5://bad:1080"},
    ) == (None, None)
    with pytest.raises(_EnvProxyConfigError) as ei_env:
        resolve_proxy_for_url(
            pc_env,
            "https://api.test/v1",
            environ={"ALL_PROXY": "socks5://alice:sk-ENV-SECRET@127.0.0.1:1080"},
        )
    assert "sk-ENV-SECRET" not in str(ei_env.value) and "socks5" not in str(ei_env.value)


def test_default_protocol_proxy_live_http_basic_auth_bypass_env_407_and_no_redirect(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import base64

    sse_ok = (
        b'data: {"choices":[{"index":0,"delta":{"content":"via-proxy"},"finish_reason":null}]}\n\n'
        b'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'
        b"data: [DONE]\n\n"
    )
    ok_resp = (
        b"HTTP/1.1 200 OK\r\n"
        b"Content-Type: text/event-stream\r\n"
        + f"Content-Length: {len(sse_ok)}\r\n".encode()
        + b"Connection: close\r\n\r\n"
        + sse_ok
    )

    def _req_for(base_url: str, proto_type: str = "chat-completions") -> dict[str, Any]:
        return {
            "provider": {
                "id": "p",
                "type": proto_type,
                "baseUrl": base_url,
                "auth": {"scheme": "bearer", "credentialRef": "k"},
                "models": [{"id": "m", "contextTokens": 16000, "maxOutputTokens": 256}],
            },
            "secret": "sk-upstream",
            "payload": {
                "model": "m",
                "messages": [{"role": "user", "content": "hi"}],
                "maxOutputTokens": 256,
            },
        }

    async def run() -> None:
        # 1. Default DefaultProtocol() ignores HTTP_PROXY env var and connects directly!
        direct_hits = 0

        async def _direct_handler(_head: bytes, _body: bytes, _r: Any, writer: asyncio.StreamWriter) -> None:
            nonlocal direct_hits
            direct_hits += 1
            writer.write(ok_resp)
            await writer.drain()

        direct_srv, direct_url = await _start_raw_http_server(_direct_handler)
        monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
        monkeypatch.setenv("http_proxy", "http://127.0.0.1:1")
        try:
            async with DefaultProtocol() as proto_def:
                assert proto_def.proxy_config == ProxyConfig.none()
                evs = [ev async for ev in proto_def.stream(_req_for(direct_url))]
                assert evs[-1]["text"] == "via-proxy"
                assert direct_hits == 1
        finally:
            direct_srv.close()
            await direct_srv.wait_closed()

        # 2. Live HTTP proxy: UTF-8 Basic auth + username-only auth + env mode + no_proxy bypass + 302 no-redirect
        seen_proxy_requests: list[tuple[str, str | None, str | None]] = []

        async def _proxy_handler(head: bytes, _body: bytes, _r: Any, writer: asyncio.StreamWriter) -> None:
            lines = head.decode("latin-1").split("\r\n")
            req_line = lines[0]
            pauth = None
            uauth = None
            for ln in lines[1:]:
                low = ln.lower()
                if low.startswith("proxy-authorization:"):
                    pauth = ln.split(":", 1)[1].strip()
                elif low.startswith("authorization:"):
                    uauth = ln.split(":", 1)[1].strip()
            seen_proxy_requests.append((req_line, pauth, uauth))
            if "/redirect" in req_line:
                writer.write(
                    b"HTTP/1.1 302 Found\r\n"
                    b"Location: http://127.0.0.1:1/never-follow\r\n"
                    b"Content-Length: 0\r\nConnection: close\r\n\r\n"
                )
            elif "/407" in req_line or req_line.startswith("CONNECT "):
                body407 = json.dumps({"error": {"code": "context_length_exceeded", "message": "sk-407-SECRET"}}).encode()
                writer.write(
                    b"HTTP/1.1 407 Proxy Authentication Required\r\n"
                    b"Content-Type: application/json\r\n"
                    + f"Content-Length: {len(body407)}\r\n".encode()
                    + b"Connection: close\r\n\r\n"
                    + body407
                )
            else:
                writer.write(ok_resp)
            await writer.drain()

        proxy_srv, proxy_base = await _start_raw_http_server(_proxy_handler)
        proxy_origin = proxy_base.removesuffix("/v1")  # http://127.0.0.1:<port>
        proxy_hostport = proxy_origin.removeprefix("http://")
        try:
            # 2a. UTF-8 password Basic auth
            utf8_proxy_url = f"http://alice:p%C3%A4ssw%C3%B6rd@{proxy_hostport}"
            async with DefaultProtocol(proxy=utf8_proxy_url) as proto_utf8:
                evs = [ev async for ev in proto_utf8.stream(_req_for("http://upstream.invalid/v1"))]
                assert evs[-1]["text"] == "via-proxy"
            expected_utf8 = "Basic " + base64.b64encode("alice:pässwörd".encode("utf-8")).decode("ascii")
            assert seen_proxy_requests[-1][0].startswith("POST http://upstream.invalid/v1/chat/completions ")
            assert seen_proxy_requests[-1][1] == expected_utf8

            # 2b. Username-only Basic auth (`bob@`)
            user_only_url = f"http://bob@{proxy_hostport}"
            async with DefaultProtocol(proxy=user_only_url) as proto_uo:
                evs = [ev async for ev in proto_uo.stream(_req_for("http://upstream.invalid/v1"))]
                assert evs[-1]["text"] == "via-proxy"
            expected_bob = "Basic " + base64.b64encode(b"bob:").decode("ascii")
            assert seen_proxy_requests[-1][1] == expected_bob

            # 2b-ii. HTTPS CONNECT tunnel sends UTF-8 Proxy-Authorization ONLY on CONNECT;
            # non-200 CONNECT response maps to retryable transport/send-exception without leaking credentials.
            async with DefaultProtocol(proxy=utf8_proxy_url) as proto_https:
                with pytest.raises(ModelError) as ei_conn:
                    async for _ in proto_https.stream(_req_for("https://upstream.invalid/407")):
                        pass
                assert ei_conn.value.code == "transport" and ei_conn.value.retryable is True
                assert ei_conn.value.details is not None
                assert ei_conn.value.details["transport"]["source"] == "send-exception"
                assert "pässwörd" not in repr(ei_conn.value.__dict__)
                assert "alice" not in repr(ei_conn.value.__dict__)
            assert seen_proxy_requests[-1][0].startswith("CONNECT upstream.invalid:443 ")
            assert seen_proxy_requests[-1][1] == expected_utf8
            assert seen_proxy_requests[-1][2] is None  # NEVER send upstream Authorization on CONNECT!

            # 2c. 302 redirect under proxy is NEVER followed (allow_redirects=False)
            async with DefaultProtocol(proxy=proxy_origin) as proto_redir:
                with pytest.raises(ModelError) as ei_302:
                    async for _ in proto_redir.stream(_req_for("http://upstream.invalid/redirect")):
                        pass
                assert ei_302.value.code == "invalid-request" and ei_302.value.retryable is False

            # 2d. HTTP 407 maps to non-retryable invalid-request with details=None across ALL 3 protocols!
            for ptype in ("chat-completions", "openai-responses", "anthropic-messages"):
                async with DefaultProtocol(proxy=proxy_origin) as proto_407:
                    with pytest.raises(ModelError) as ei_407:
                        async for _ in proto_407.stream(_req_for("http://upstream.invalid/407", proto_type=ptype)):
                            pass
                    assert ei_407.value.code == "invalid-request"
                    assert ei_407.value.retryable is False
                    assert ei_407.value.details is None
                    assert "sk-407-SECRET" not in repr(ei_407.value.__dict__)

            # 2e. env mode routes through live proxy, then fails closed on socks5:// with zero leak!
            monkeypatch.setenv("http_proxy", proxy_origin)
            monkeypatch.delenv("no_proxy", raising=False)
            monkeypatch.delenv("NO_PROXY", raising=False)
            async with DefaultProtocol(proxy="env") as proto_env:
                evs_env = [ev async for ev in proto_env.stream(_req_for("http://upstream.invalid/v1"))]
                assert evs_env[-1]["text"] == "via-proxy"

                monkeypatch.setenv("http_proxy", "socks5://alice:sk-SOCKS-LEAK@127.0.0.1:1080")
                with pytest.raises(ModelError) as ei_socks:
                    async for _ in proto_env.stream(_req_for("http://upstream.invalid/v1")):
                        pass
                assert ei_socks.value.code == "transport" and ei_socks.value.retryable is True
                assert ei_socks.value.details is not None
                assert ei_socks.value.details["transport"]["source"] == "send-exception"
                assert "sk-SOCKS-LEAK" not in repr(ei_socks.value.__dict__)
                assert "socks5" not in repr(ei_socks.value.__dict__)

            # 2f. End-to-end AgentServer + Session: dead proxy with secret credentials leaks ZERO bytes to journal/watch/turns!
            dead_secret_proxy = "http://alice:sk-PROXY-TOP-SECRET@127.0.0.1:1"
            prov_http = {
                "id": "p",
                "type": "chat-completions",
                "baseUrl": "http://upstream.invalid/v1",
                "auth": {"scheme": "bearer", "credentialRef": "k"},
                "models": [{"id": "m", "contextTokens": 16000, "maxOutputTokens": 256}],
            }
            prof_p = define_profile(
                id="main",
                instructions="I",
                models={"default": "p/m"},
                limits={"modelRetry": {"maxAttempts": 1}},
            )
            data_dir = tmp_path / "proxy_err_vol"
            async with DefaultProtocol(proxy=dead_secret_proxy) as dead_proto:
                srv = create_agent_server(
                    data_dir=data_dir,
                    profiles=[prof_p],
                    providers=[prov_http],
                    protocol=dead_proto,
                )
                try:
                    sess = await srv.create_session(session_id="s-px", profile_id="main")
                    w = sess.watch()
                    await w.__anext__()
                    await sess.submit("fail via dead proxy")
                    await sess.when_idle(timeout_s=5.0)
                    evs_w = await _drain_watch(w)
                    await w.aclose()
                    ft = sess.turns()[-1]
                    assert ft["status"] == "failed" and ft["code"] == "transport"
                    assert ft["retryable"] is True
                    assert ft["details"]["transport"]["source"] == "send-exception"
                    journal_raw = (data_dir / "sessions" / "s-px" / "journal.jsonl").read_text(encoding="utf-8")
                    for blob in (json.dumps(ft), json.dumps(evs_w), journal_raw, repr(dead_proto)):
                        assert "sk-PROXY-TOP-SECRET" not in blob
                        assert "alice" not in blob
                    await sess.close()
                finally:
                    await srv.close()
        finally:
            proxy_srv.close()
            await proxy_srv.wait_closed()

        # 3. no_proxy bypasses dead proxy and reaches live local server directly!
        bypass_srv, bypass_url = await _start_raw_http_server(_direct_handler)
        try:
            cfg_bypass = ProxyConfig.from_url("http://127.0.0.1:1", no_proxy=["127.0.0.0/8"])
            async with DefaultProtocol(proxy=cfg_bypass) as proto_byp:
                evs_b = [ev async for ev in proto_byp.stream(_req_for(bypass_url))]
                assert evs_b[-1]["text"] == "via-proxy"
        finally:
            bypass_srv.close()
            await bypass_srv.wait_closed()

        # 4. Nit: env-mode fail-closed never allocates an unused aiohttp.ClientSession across all 3 adapters.
        monkeypatch.setenv("http_proxy", "socks5://127.0.0.1:1080")
        monkeypatch.delenv("no_proxy", raising=False)
        monkeypatch.delenv("NO_PROXY", raising=False)
        for cls, ptype in (
            (ChatCompletions, "chat-completions"),
            (OpenAIResponses, "openai-responses"),
            (AnthropicMessages, "anthropic-messages"),
        ):
            async with cls(proxy="env") as fresh_proto:
                with pytest.raises(ModelError) as ei_nf:
                    async for _ in fresh_proto.stream(_req_for("http://upstream.invalid/v1", proto_type=ptype)):
                        pass
                assert ei_nf.value.code == "transport"
                assert ei_nf.value.details["transport"]["source"] == "send-exception"
                assert fresh_proto._session is None

    asyncio.run(run())


# ============================================================================
# 11. Architect Review Regression Suite (P1, P2-1, P2-2, P2-3)
# ============================================================================


def test_p1_cancel_and_interrupt_during_record_attempt_terminal_on_model_error(tmp_path: Path) -> None:
    """[P1] cancel()/interrupt() arriving while record_attempt_terminal awaits _commit_lock MUST NOT fall through to fail_turn."""
    async def run() -> None:
        # Part A: cancel() arrives while record_attempt_terminal awaits _commit_lock -> ZERO turn_failed!
        class FailOnceProto:
            async def stream(self, _req: dict[str, Any]):
                raise ModelError("transport", retryable=True, details={"transport": {"source": "send-exception", "elapsedMs": 5}})
                yield  # pragma: no cover

        prof = define_profile(
            id="p1",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"modelRetry": {"maxAttempts": 3, "initialDelayMs": 0, "maxDelayMs": 0}},
        )
        srv_c = create_agent_server(
            data_dir=tmp_path / "p1_cancel",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=FailOnceProto(),
        )
        try:
            sc = await srv_c.create_session(profile_id="p1")
            w = sc.watch()
            await w.__anext__()

            orig_lock = sc.run_with_commit_lock
            cancel_tasks: list[asyncio.Task[Any]] = []
            triggered = False

            async def _hook_cancel(fn: Any) -> Any:
                nonlocal triggered
                if not triggered and getattr(fn, "__name__", "") == "_write":
                    triggered = True
                    # Start cancel() while record_attempt_terminal is awaiting _commit_lock;
                    # abort_for_cancel() sets _cancel_event and waits for driver._task to finish.
                    cancel_tasks.append(asyncio.create_task(sc.conversations.foreground().cancel()))
                    await asyncio.sleep(0)
                    await asyncio.sleep(0)
                return await orig_lock(fn)

            sc.run_with_commit_lock = _hook_cancel  # type: ignore[method-assign]
            await sc.submit("fail then cancel")
            await sc.when_idle(timeout_s=5.0)
            if cancel_tasks:
                await asyncio.gather(*cancel_tasks)

            assert triggered is True
            evs = await _drain_watch(w)
            await w.aclose()
            assert not any(e.get("type") == "turn_failed" for e in evs), f"unexpected turn_failed: {evs}"
            assert any(e.get("type") == "turn_cancelled" for e in evs)
            assert sc.turns()[-1]["status"] == "cancelled"
            await sc.close()
        finally:
            await srv_c.close()

        # Part B: interrupt() arrives while record_attempt_terminal awaits _commit_lock -> re-enters BoundaryCommit cleanly!
        class FailThenPivotProto:
            def __init__(self) -> None:
                self.calls = 0
                self.seen_msgs: list[str] = []

            async def stream(self, req: dict[str, Any]):
                self.calls += 1
                self.seen_msgs.append(req["payload"]["messages"][-1]["content"])
                if self.calls == 1:
                    raise ModelError("transport", retryable=True, details={"transport": {"source": "send-exception", "elapsedMs": 5}})
                yield {
                    "type": "result",
                    "text": "pivoted-after-fail",
                    "blocks": [{"type": "text", "text": "pivoted-after-fail"}],
                    "stop": "stop",
                }

        proto_i = FailThenPivotProto()
        srv_i = create_agent_server(
            data_dir=tmp_path / "p1_interrupt",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=proto_i,
        )
        try:
            si = await srv_i.create_session(profile_id="p1")
            wi = si.watch()
            await wi.__anext__()

            orig_lock_i = si.run_with_commit_lock
            triggered_i = False

            async def _hook_interrupt(fn: Any) -> Any:
                nonlocal triggered_i
                if not triggered_i and getattr(fn, "__name__", "") == "_write":
                    triggered_i = True
                    # Commit interrupt directive & set _interrupt_event BEFORE _write completes!
                    await si.conversations.foreground().interrupt([{"type": "message", "content": "pivot-now"}])
                return await orig_lock_i(fn)

            si.run_with_commit_lock = _hook_interrupt  # type: ignore[method-assign]
            await si.submit("original")
            await si.when_idle(timeout_s=5.0)

            assert triggered_i is True
            evs_i = await _drain_watch(wi)
            await wi.aclose()
            assert not any(e.get("type") == "turn_failed" for e in evs_i)
            assert proto_i.calls == 2
            assert proto_i.seen_msgs[-1] == "pivot-now"
            assert si.turns()[-1]["status"] == "completed"
            assert si.turns()[-1]["output"] == "pivoted-after-fail"
            await si.close()
        finally:
            await srv_i.close()

    asyncio.run(run())


def test_p2_1_interrupt_and_cancel_during_commit_req_pending_skips_outbound_attempt(tmp_path: Path) -> None:
    """[P2-1] interrupt()/cancel() arriving during _commit_req_pending settles pending attempt and skips run_model_attempt."""
    async def run() -> None:
        class CaptureProto:
            def __init__(self) -> None:
                self.calls = 0
                self.prompts: list[str] = []

            async def stream(self, req: dict[str, Any]):
                self.calls += 1
                self.prompts.append(req["payload"]["messages"][-1]["content"])
                yield {
                    "type": "result",
                    "text": f"reply:{self.prompts[-1]}",
                    "blocks": [{"type": "text", "text": f"reply:{self.prompts[-1]}"}],
                    "stop": "stop",
                }

        prof = define_profile(id="p21", instructions="I", models={"default": "prov/fast"})

        # Part A: interrupt during first _commit_req_pending -> original prompt NEVER reaches protocol!
        proto_int = CaptureProto()
        srv_int = create_agent_server(
            data_dir=tmp_path / "p21_int",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=proto_int,
        )
        try:
            s = await srv_int.create_session(profile_id="p21")
            orig_lock = s.run_with_commit_lock
            triggered = False

            async def _hook_pending_int(fn: Any) -> Any:
                nonlocal triggered
                if not triggered and getattr(fn, "__name__", "") == "_commit_req_pending":
                    triggered = True
                    await s.conversations.foreground().interrupt([{"type": "message", "content": "pivoted-before-stream"}])
                return await orig_lock(fn)

            s.run_with_commit_lock = _hook_pending_int  # type: ignore[method-assign]
            await s.submit("should-never-stream")
            await s.when_idle(timeout_s=5.0)

            assert triggered is True
            assert proto_int.calls == 1
            assert proto_int.prompts == ["pivoted-before-stream"]
            assert s.turns()[-1]["status"] == "completed"
            assert s.turns()[-1]["output"] == "reply:pivoted-before-stream"
            # First request's attempt:1 was cleanly settled as cancelled (no orphan pending!)
            att_recs = [v for k, v in s._journal.records.items() if k.startswith("attempt:") and isinstance(v, dict)]
            assert any(a["status"] == "cancelled" for a in att_recs)
            assert not any(a["status"] == "pending" for a in att_recs)
            await s.close()
        finally:
            await srv_int.close()

        # Part B: cancel during _commit_req_pending -> protocol called 0 times, turn cancelled!
        proto_can = CaptureProto()
        srv_can = create_agent_server(
            data_dir=tmp_path / "p21_can",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=proto_can,
        )
        try:
            sc = await srv_can.create_session(profile_id="p21")
            orig_lock_c = sc.run_with_commit_lock
            triggered_c = False
            cancel_tasks: list[asyncio.Task[Any]] = []

            async def _hook_pending_can(fn: Any) -> Any:
                nonlocal triggered_c
                if not triggered_c and getattr(fn, "__name__", "") == "_commit_req_pending":
                    triggered_c = True
                    cancel_tasks.append(asyncio.create_task(sc.conversations.foreground().cancel()))
                    await asyncio.sleep(0)
                    await asyncio.sleep(0)
                return await orig_lock_c(fn)

            sc.run_with_commit_lock = _hook_pending_can  # type: ignore[method-assign]
            await sc.submit("never-call-model")
            await sc.when_idle(timeout_s=5.0)
            if cancel_tasks:
                await asyncio.gather(*cancel_tasks)

            assert triggered_c is True
            assert proto_can.calls == 0
            assert sc.turns()[-1]["status"] == "cancelled"
            att_recs_c = [v for k, v in sc._journal.records.items() if k.startswith("attempt:") and isinstance(v, dict)]
            assert len(att_recs_c) == 1 and att_recs_c[0]["status"] == "cancelled"
            await sc.close()
        finally:
            await srv_can.close()

    asyncio.run(run())


def test_p2_2_run_model_attempt_propagates_custom_protocol_timeout_error() -> None:
    """[P2-2] Custom protocol TimeoutError MUST NOT be fabricated into stream-idle-timeout when watchdog did not expire."""
    async def run() -> None:
        class CustomTimeoutProto:
            async def stream(self, _req: dict[str, Any]):
                raise TimeoutError("custom-upstream-timeout")
                yield  # pragma: no cover

        class RealStallProto:
            async def stream(self, _req: dict[str, Any]):
                await asyncio.sleep(5.0)
                yield {"type": "result", "text": "never", "stop": "stop"}

        entry = DEFAULT_PROVIDER["models"][0]
        payload = {"model": "fast", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64}

        # 1. stream_idle_timeout_ms=None -> custom TimeoutError propagates untouched
        with pytest.raises(TimeoutError, match="custom-upstream-timeout"):
            await run_model_attempt(
                protocol=CustomTimeoutProto(),
                provider=DEFAULT_PROVIDER,
                model_entry=entry,
                payload=payload,
                secret="k",
                stream_idle_timeout_ms=None,
            )

        # 2. stream_idle_timeout_ms=5000 but custom protocol immediately raises TimeoutError -> propagates untouched
        with pytest.raises(TimeoutError, match="custom-upstream-timeout"):
            await run_model_attempt(
                protocol=CustomTimeoutProto(),
                provider=DEFAULT_PROVIDER,
                model_entry=entry,
                payload=payload,
                secret="k",
                stream_idle_timeout_ms=5000,
            )

        # 3. Genuine idle stall exceeding stream_idle_timeout_ms=40 -> ModelError('stream-idle-timeout', {limit: 40, elapsedMs})
        with pytest.raises(ModelError) as ei:
            await run_model_attempt(
                protocol=RealStallProto(),
                provider=DEFAULT_PROVIDER,
                model_entry=entry,
                payload=payload,
                secret="k",
                stream_idle_timeout_ms=40,
            )
        assert ei.value.code == "stream-idle-timeout" and ei.value.retryable is True
        assert ei.value.details is not None
        assert ei.value.details["limit"] == 40
        assert isinstance(ei.value.details["elapsedMs"], int)

    asyncio.run(run())


def test_p2_3_sideband_record_pending_failure_and_sleep_close_write_no_phantom_attempt(tmp_path: Path) -> None:
    """[P2-3] Failing before in_flight_pending becomes True (commit-lock error or session close) NEVER writes phantom :2."""
    async def run() -> None:
        class FailOnceTransportProto:
            async def stream(self, _req: dict[str, Any]):
                raise ModelError("transport", retryable=True, details={"transport": {"source": "send-exception", "elapsedMs": 2}})
                yield  # pragma: no cover

        # Part A: Transient failure in _record_pending on attempt 2 -> NO phantom attempt:<ref>:2!
        prof_a = define_profile(
            id="p23a",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"modelRetry": {"maxAttempts": 3, "initialDelayMs": 0, "maxDelayMs": 0}},
        )
        srv_a = create_agent_server(
            data_dir=tmp_path / "p23_lock_fail",
            profiles=[prof_a],
            providers=[DEFAULT_PROVIDER],
            protocol=FailOnceTransportProto(),
        )
        try:
            sa = await srv_a.create_session(profile_id="p23a")
            orig_lock = sa.run_with_commit_lock
            pending_calls = 0

            async def _fail_second_pending(fn: Any) -> Any:
                nonlocal pending_calls
                if getattr(fn, "__name__", "") == "_record_pending":
                    pending_calls += 1
                    if pending_calls == 2:
                        raise RuntimeError("transient-commit-lock-failure")
                return await orig_lock(fn)

            sa.run_with_commit_lock = _fail_second_pending  # type: ignore[method-assign]
            with pytest.raises(RuntimeError, match="transient-commit-lock-failure"):
                await sa.conversations.foreground().sideband(directive_prompt="check")

            assert pending_calls == 2
            req_k = next(k for k in sa._journal.records if k.startswith("request:"))
            rref = req_k[len("request:"):]
            assert sa._journal.records.get(f"attempt:{rref}:1")["status"] == "failed"
            assert sa._journal.records.get(f"attempt:{rref}:2") is None
            await sa.close()
        finally:
            await srv_a.close()

        # Part B: Session closes during sideband backoff sleep -> NO phantom attempt:<ref>:2 on disk!
        prof_b = define_profile(
            id="p23b",
            instructions="I",
            models={"default": "prov/fast"},
            limits={"modelRetry": {"maxAttempts": 3, "initialDelayMs": 80, "maxDelayMs": 80}},
        )
        data_dir_b = tmp_path / "p23_close_sleep"
        srv_b = create_agent_server(
            data_dir=data_dir_b,
            profiles=[prof_b],
            providers=[DEFAULT_PROVIDER],
            protocol=FailOnceTransportProto(),
        )
        try:
            sb = await srv_b.create_session(session_id="s-p23b", profile_id="p23b")
            wb = sb.watch()
            await wb.__anext__()

            async def _wait_ar() -> dict[str, Any]:
                async for ev in wb:
                    if ev.get("type") == "attempt_retry":
                        return ev
                raise AssertionError("missing attempt_retry")

            waiter = asyncio.create_task(_wait_ar())
            sb_task = asyncio.create_task(sb.conversations.foreground().sideband(directive_prompt="sleep-close"))
            ar = await asyncio.wait_for(waiter, timeout=2.0)
            await wb.aclose()

            await sb.close()
            with pytest.raises((ServiceError, asyncio.CancelledError)):
                await sb_task

            rref_b = ar["requestRef"]
            jtxt = (data_dir_b / "sessions" / "s-p23b" / "journal.jsonl").read_text(encoding="utf-8")
            assert f"attempt:{rref_b}:1" in jtxt
            assert f"attempt:{rref_b}:2" not in jtxt
        finally:
            await srv_b.close()

    asyncio.run(run())


